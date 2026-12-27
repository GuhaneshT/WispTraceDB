package engine

import (
	"errors"
	"testing"
	"time"
)

func orderingConfig(t *testing.T) WispTraceConfig {
	cfg := testConfig(t)
	cfg.SegmentFlushThreshold = 100 // nothing flushes unless a test says so
	return cfg
}

// Two overlapping writes to one key are logged v1 then v2. Their callers can be
// acknowledged in either order; the ingest pipeline must still apply them in WAL
// order, or the live state would end on v1 while recovery (which replays the WAL
// in order) ends on v2.
func TestIngestFollowsWALOrderEvenWhenAcksResolveOutOfOrder(t *testing.T) {
	cfg := orderingConfig(t)
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}

	v1 := testSpan("t-ord", "s1", 100)
	v1.TokensIn = 1
	v2 := testSpan("t-ord", "s1", 100)
	v2.TokensIn = 2

	e1, err := wt.beginInsert(v1) // logged first
	if err != nil {
		t.Fatalf("beginInsert(v1) error = %v", err)
	}
	e2, err := wt.beginInsert(v2) // logged second
	if err != nil {
		t.Fatalf("beginInsert(v2) error = %v", err)
	}

	// v2's caller is acknowledged first. v1 is still unresolved at the head of
	// the queue, so nothing may be ingested past it.
	if err := wt.finishInsert(e2, nil); err != nil {
		t.Fatalf("finishInsert(v2) error = %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, found, resolved := wt.bufferedSpan("t-ord", "s1"); found || resolved {
		t.Fatal("v2 was ingested ahead of the unresolved v1: ingest order must equal WAL order")
	}

	if err := wt.finishInsert(e1, nil); err != nil {
		t.Fatalf("finishInsert(v1) error = %v", err)
	}
	wt.WaitForIngest()

	live, found, err := wt.GetSpan("t-ord", "s1")
	if err != nil || !found || live.TokensIn != 2 {
		t.Fatalf("live GetSpan() = %+v found=%v err=%v, want the WAL-last version (TokensIn 2)", live, found, err)
	}

	// Crash and recover: the WAL replays v1 then v2, so the recovered state must
	// equal the live state observed above.
	if err := wt.CloseWithoutFlush(); err != nil {
		t.Fatalf("CloseWithoutFlush() error = %v", err)
	}
	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()
	rec, found, err := wt2.GetSpan("t-ord", "s1")
	if err != nil || !found || rec.TokensIn != live.TokensIn {
		t.Fatalf("recovered GetSpan() = %+v found=%v err=%v, want TokensIn %d (live == recovered)", rec, found, err, live.TokensIn)
	}
}

// A record whose fsync failed after it was queued is discarded; it must not
// block the entries behind it.
func TestFailedHeadDoesNotBlockLaterEntries(t *testing.T) {
	wt, err := CreateWispTraceWithConfig(orderingConfig(t))
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}
	defer wt.Close()

	e1, err := wt.beginInsert(testSpan("t-fail", "s1", 100))
	if err != nil {
		t.Fatalf("beginInsert(s1) error = %v", err)
	}
	e2, err := wt.beginInsert(testSpan("t-fail", "s2", 101))
	if err != nil {
		t.Fatalf("beginInsert(s2) error = %v", err)
	}
	if err := wt.finishInsert(e2, nil); err != nil {
		t.Fatalf("finishInsert(s2) error = %v", err)
	}
	if err := wt.finishInsert(e1, errors.New("fsync failed")); err == nil {
		t.Fatal("finishInsert(s1) error = nil, want the failure reported to the caller")
	}
	wt.WaitForIngest()

	if _, found, _ := wt.bufferedSpan("t-fail", "s2"); !found {
		t.Fatal("s2 was never ingested: a failed head blocked the queue")
	}
	if _, found, _ := wt.bufferedSpan("t-fail", "s1"); found {
		t.Fatal("s1 (an unacknowledged, failed append) was ingested")
	}
}

// Batches must commit in snapshot order. That needs the flush lock to be held
// across the snapshot, not only across the commit, or two concurrent flushes can
// snapshot in one order and commit in the other, leaving the index on a stale
// version of a key.
func TestFlushTakesItsSnapshotOnlyAfterAcquiringTheFlushLock(t *testing.T) {
	wt, err := CreateWispTraceWithConfig(orderingConfig(t))
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}
	defer wt.Close()
	for _, id := range []string{"s1", "s2"} {
		if err := wt.InsertSpan(testSpan("t-snap", id, 100)); err != nil {
			t.Fatalf("InsertSpan() error = %v", err)
		}
	}
	wt.WaitForIngest()

	wt.flushMu.Lock() // an earlier flush is mid-commit
	done := make(chan error, 1)
	go func() { done <- wt.flushAllSessions() }()
	time.Sleep(50 * time.Millisecond)

	wt.sessionMu.Lock()
	buffered := wt.sessionSpanCount
	wt.sessionMu.Unlock()
	if buffered != 2 {
		wt.flushMu.Unlock()
		t.Fatalf("session buffer holds %d spans while the flush lock is held elsewhere, want 2: the snapshot was taken before the lock", buffered)
	}
	wt.flushMu.Unlock()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("flushAllSessions() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("flushAllSessions() did not finish after the flush lock was released")
	}
	for _, id := range []string{"s1", "s2"} {
		if _, found, err := wt.GetSpan("t-snap", id); err != nil || !found {
			t.Fatalf("GetSpan(%s) found=%v err=%v", id, found, err)
		}
	}
}
