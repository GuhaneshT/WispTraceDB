package engine

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func pendingTotal(wt *WispTrace) int {
	wt.walPendingMu.Lock()
	defer wt.walPendingMu.Unlock()
	n := 0
	for _, c := range wt.walPending {
		n += c
	}
	return n
}

// Close must wait for an admitted insert (here parked between its WAL record and
// its acknowledgement) to reach a terminal state, and must then include it.
func TestCloseWaitsForAdmittedInsertsAndKeepsThem(t *testing.T) {
	cfg := orderingConfig(t)
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := wt.beginInsert(testSpan("t-close", "s1", 100))
	if err != nil {
		t.Fatal(err)
	}

	closed := make(chan error, 1)
	go func() { closed <- wt.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close() returned (%v) while an insert was still unacknowledged", err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := wt.finishInsert(entry, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not complete after the insert was acknowledged")
	}

	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer wt2.Close()
	if _, found, err := wt2.GetSpan("t-close", "s1"); err != nil || !found {
		t.Fatalf("GetSpan after reopen found=%v err=%v, want the acknowledged span", found, err)
	}
}

func TestInsertAfterCloseIsRejected(t *testing.T) {
	wt, err := CreateWispTraceWithConfig(orderingConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := wt.Close(); err != nil {
		t.Fatal(err)
	}
	if err := wt.InsertSpan(testSpan("t-late", "s1", 100)); err == nil {
		t.Fatal("InsertSpan() after Close error = nil, want a rejection")
	}
	if n := len(wt.ingestSlots); n != 0 {
		t.Fatalf("ingest slots held after a rejected insert = %d, want 0", n)
	}
}

// Every insert that returned nil must survive; every one that returned an error
// must be accounted for. No insert may hang across Close.
func TestInsertsRacingCloseLoseNothingAcknowledged(t *testing.T) {
	cfg := orderingConfig(t)
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const workers, per = 8, 60
	var mu sync.Mutex
	var acked []string
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				id := fmt.Sprintf("s-%d-%d", g, i)
				if err := wt.InsertSpan(testSpan("t-race", id, int64(100+i))); err == nil {
					mu.Lock()
					acked = append(acked, id)
					mu.Unlock()
				}
			}
		}(g)
	}
	time.Sleep(5 * time.Millisecond)
	if err := wt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("an insert hung across Close")
	}

	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer wt2.Close()
	for _, id := range acked {
		if _, found, err := wt2.GetSpan("t-race", id); err != nil || !found {
			t.Fatalf("acknowledged span %s lost: found=%v err=%v", id, found, err)
		}
	}
	t.Logf("acknowledged before/through Close: %d of %d", len(acked), workers*per)
}

// After the WAL breaks mid-run, every insert reaches a terminal state: callers
// return, slots and wait-group counts are released, and the ordered queue empties.
func TestBrokenWALLeavesNoInsertStuckInTheOrderedQueue(t *testing.T) {
	wt, err := CreateWispTraceWithConfig(orderingConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer wt.CloseWithoutFlush()

	var wg sync.WaitGroup
	var okN, failN int64
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				err := wt.InsertSpan(testSpan("t-brk2", fmt.Sprintf("s-%d-%d", g, i), 100))
				if err != nil {
					atomic.AddInt64(&failN, 1)
				} else {
					atomic.AddInt64(&okN, 1)
				}
				if g == 0 && i == 10 {
					wt.wal.InjectFailure(errors.New("injected"))
				}
			}
		}(g)
	}
	wg.Wait()

	waited := make(chan struct{})
	go func() { wt.WaitForIngest(); close(waited) }()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("WaitForIngest() hung: an entry never reached a terminal state")
	}
	if n := len(wt.ingestSlots); n != 0 {
		t.Fatalf("ingest slots still held = %d, want 0", n)
	}
	wt.orderMu.Lock()
	q := len(wt.orderQ)
	wt.orderMu.Unlock()
	if q != 0 {
		t.Fatalf("ordered queue length = %d, want 0", q)
	}
	if failN == 0 {
		t.Fatal("no insert failed after InjectFailure; the test did not exercise the failure path")
	}
	t.Logf("acked=%d failed=%d", okN, failN)
}

// A failed flush must not drop its spans: they return to the buffer (a buffered
// tombstone keeps hiding the stale indexed record) and their WAL ownership is
// not released.
func TestFailedFlushRestoresBatchAndKeepsWALOwnership(t *testing.T) {
	wt, err := CreateWispTraceWithConfig(orderingConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer wt.CloseWithoutFlush()

	if err := wt.InsertSpan(testSpan("t-ff", "s1", 100)); err != nil {
		t.Fatal(err)
	}
	if err := wt.Flush(); err != nil {
		t.Fatalf("first Flush() error = %v", err)
	}
	if err := wt.DeleteSpan("t-ff", "s1"); err != nil {
		t.Fatal(err)
	}
	if err := wt.InsertSpan(testSpan("t-ff", "s2", 101)); err != nil {
		t.Fatal(err)
	}
	wt.WaitForIngest()
	pendingBefore := pendingTotal(wt)
	if pendingBefore != 2 {
		t.Fatalf("pending before the failed flush = %d, want 2", pendingBefore)
	}

	// Closing the WAL makes Rotate fail with something other than ErrWALBroken, so
	// the batch fails before it is persisted or released.
	if err := wt.wal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := wt.Flush(); err == nil {
		t.Fatal("Flush() error = nil, want the rotate failure")
	}

	if got := pendingTotal(wt); got != pendingBefore {
		t.Fatalf("pending after the failed flush = %d, want %d (ownership must not be released)", got, pendingBefore)
	}
	if _, found, err := wt.GetSpan("t-ff", "s1"); err != nil || found {
		t.Fatalf("GetSpan(s1) found=%v err=%v: the buffered tombstone must keep hiding the stale indexed record", found, err)
	}
	if _, found, err := wt.GetSpan("t-ff", "s2"); err != nil || !found {
		t.Fatalf("GetSpan(s2) found=%v err=%v, want the restored live span", found, err)
	}
	wt.sessionMu.Lock()
	n := wt.sessionSpanCount
	wt.sessionMu.Unlock()
	if n != 2 {
		t.Fatalf("sessionSpanCount = %d, want 2", n)
	}
}

// Concurrent inserts and deletes of the same few keys, with flushes in between.
// The state observed live must equal the state recovered from the WAL after a
// crash: that is the same-key ordering release gate.
func TestConcurrentSameKeyStressLiveStateEqualsRecoveredState(t *testing.T) {
	cfg := testConfig(t)
	cfg.SegmentFlushThreshold = 7
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}

	keys := []string{"k0", "k1", "k2", "k3"}
	var ctr int32
	stop := make(chan struct{})
	var flusher sync.WaitGroup
	flusher.Add(1)
	go func() {
		defer flusher.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = wt.Flush()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g) + 1))
			for i := 0; i < 100; i++ {
				k := keys[r.Intn(len(keys))]
				var err error
				if r.Intn(4) == 0 {
					err = wt.DeleteSpan("t-stress", k)
				} else {
					s := testSpan("t-stress", k, 100)
					s.TokensIn = atomic.AddInt32(&ctr, 1)
					err = wt.InsertSpan(s)
				}
				if err != nil {
					t.Errorf("op failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	flusher.Wait()
	wt.WaitForIngest()

	type view struct {
		found bool
		tok   int32
	}
	snap := func(w *WispTrace) map[string]view {
		m := map[string]view{}
		for _, k := range keys {
			s, found, err := w.GetSpan("t-stress", k)
			if err != nil {
				t.Fatalf("GetSpan(%s): %v", k, err)
			}
			m[k] = view{found, s.TokensIn}
		}
		return m
	}
	live := snap(wt)
	if err := wt.CloseWithoutFlush(); err != nil {
		t.Fatal(err)
	}
	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()
	rec := snap(wt2)
	for _, k := range keys {
		if live[k] != rec[k] {
			t.Errorf("key %s: live=%+v recovered=%+v; live and recovered state diverged", k, live[k], rec[k])
		}
	}
}
