package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- fake file system ------------------------------------------------------

// fakeFS hands out in-memory segment files whose Write and Sync can be failed,
// counted and blocked, so group-commit behaviour is tested deterministically
// instead of by hoping real fsyncs overlap.
type fakeFS struct {
	mu         sync.Mutex
	files      []*fakeFile
	byPath     map[string]*fakeFile
	writes     int
	syncs      int
	syncHook   func(n int, f *fakeFile) error // n is the 1-based global sync number
	failWrite  func(n int) bool
	shortWrite func(n int) bool
}

type fakeFile struct {
	mu                 sync.Mutex
	data               []byte
	syncCount          int
	syncing            int
	closed             bool
	closedWhileSyncing bool
}

func newFakeFS() *fakeFS { return &fakeFS{byPath: map[string]*fakeFile{}} }

func (fs *fakeFS) open(path string) (walFile, uint64, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	f, ok := fs.byPath[path]
	if !ok {
		f = &fakeFile{}
		fs.byPath[path] = f
		fs.files = append(fs.files, f)
	}
	f.mu.Lock()
	size := uint64(len(f.data))
	f.mu.Unlock()
	return &fakeHandle{fs: fs, f: f}, size, nil
}

func (fs *fakeFS) file(i int) *fakeFile {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.files[i]
}

func (fs *fakeFS) syncTotal() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.syncs
}

type fakeHandle struct {
	fs *fakeFS
	f  *fakeFile
}

func (h *fakeHandle) Write(p []byte) (int, error) {
	h.fs.mu.Lock()
	h.fs.writes++
	n := h.fs.writes
	fail, short := h.fs.failWrite, h.fs.shortWrite
	h.fs.mu.Unlock()
	if fail != nil && fail(n) {
		return 0, errors.New("injected write failure")
	}
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if short != nil && short(n) {
		half := len(p) / 2
		h.f.data = append(h.f.data, p[:half]...)
		return half, nil
	}
	h.f.data = append(h.f.data, p...)
	return len(p), nil
}

func (h *fakeHandle) Sync() error {
	h.fs.mu.Lock()
	h.fs.syncs++
	n := h.fs.syncs
	hook := h.fs.syncHook
	h.fs.mu.Unlock()

	h.f.mu.Lock()
	h.f.syncCount++
	h.f.syncing++
	h.f.mu.Unlock()

	var err error
	if hook != nil {
		err = hook(n, h.f)
	}

	h.f.mu.Lock()
	h.f.syncing--
	h.f.mu.Unlock()
	return err
}

func (h *fakeHandle) Close() error {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if h.f.syncing > 0 {
		h.f.closedWhileSyncing = true
	}
	h.f.closed = true
	return nil
}

// ---- helpers ---------------------------------------------------------------

func rec(i int) WALRecord {
	return WALRecord{Span: SpanPayload{TraceID: fmt.Sprintf("t%d", i), SpanID: "s", Timestamp: int64(i)}}
}

func recSize(i int) uint64 { return uint64(recordHeaderSize + payloadEncodedSize(rec(i))) }

func newFakeWAL(t *testing.T, fs *fakeFS, maxSeg uint64, cfg GroupCommitConfig) *WAL {
	t.Helper()
	w, err := createWAL(filepath.Join(t.TempDir(), "wal.log"), maxSeg, cfg, fs.open)
	if err != nil {
		t.Fatalf("createWAL() error = %v", err)
	}
	return w
}

type appendResult struct {
	seg uint64
	pos Position
	err error
}

func goAppend(w *WAL, r WALRecord, onWritten func(Position)) <-chan appendResult {
	ch := make(chan appendResult, 1)
	go func() {
		pos, err := w.AppendRecordTracked(r, onWritten)
		ch <- appendResult{pos.Segment, pos, err}
	}()
	return ch
}

func mustResult(t *testing.T, ch <-chan appendResult, what string) appendResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: timed out (hang or deadlock)", what)
	}
	return appendResult{}
}

func assertStillPending(t *testing.T, ch <-chan appendResult, what string) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("%s returned early with %+v; it must wait for a covering fsync", what, r)
	case <-time.After(40 * time.Millisecond):
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func (w *WAL) snapshot() (written, durable uint64, lifecycle int, syncing bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writtenTicket, w.durableTicket, w.lifecyclePending, w.syncInProgress
}

// ---- group commit ----------------------------------------------------------

func TestGroupCommitSharesFsyncsAcrossConcurrentWriters(t *testing.T) {
	fs := newFakeFS()
	gate := make(chan struct{})
	started := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		if n == 1 {
			close(started)
			<-gate
		}
		return nil
	}
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	var results []<-chan appendResult
	results = append(results, goAppend(w, rec(1), nil)) // becomes the leader
	<-started
	const followers = 8
	for i := 0; i < followers; i++ {
		results = append(results, goAppend(w, rec(2), nil))
	}
	waitFor(t, "all followers to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == followers+1 })
	close(gate)

	for i, ch := range results {
		if r := mustResult(t, ch, fmt.Sprintf("writer %d", i)); r.err != nil {
			t.Fatalf("writer %d: %v", i, r.err)
		}
	}
	// One fsync for the leader's own record, one shared by every follower.
	if got := fs.syncTotal(); got != 2 {
		t.Fatalf("fsync count = %d, want 2 (9 writers must share fsyncs)", got)
	}
}

func TestAckWaitsForCoveringFsyncAndLaterWritesNeedALaterOne(t *testing.T) {
	fs := newFakeFS()
	gate1, gate2 := make(chan struct{}), make(chan struct{})
	started1 := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		switch n {
		case 1:
			close(started1)
			<-gate1
		case 2:
			<-gate2
		}
		return nil
	}
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	a := goAppend(w, rec(1), nil)
	<-started1
	assertStillPending(t, a, "A while its fsync is blocked")

	b := goAppend(w, rec(2), nil) // written while fsync #1 is running
	waitFor(t, "B to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == 2 })

	close(gate1)
	if r := mustResult(t, a, "A"); r.err != nil {
		t.Fatalf("A: %v", r.err)
	}
	// fsync #1 started before B was written, so it does not cover B.
	assertStillPending(t, b, "B (written during fsync #1)")

	close(gate2)
	if r := mustResult(t, b, "B"); r.err != nil {
		t.Fatalf("B: %v", r.err)
	}
	if got := fs.syncTotal(); got != 2 {
		t.Fatalf("fsync count = %d, want 2", got)
	}
}

func TestOnWrittenRunsBeforeTheAckAndReportsTheHoldingSegment(t *testing.T) {
	fs := newFakeFS()
	gate := make(chan struct{})
	started := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		if n == 1 {
			close(started)
			<-gate
		}
		return nil
	}
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	var registered atomic.Int64
	var gotSeg atomic.Uint64
	ch := goAppend(w, rec(1), func(pos Position) { registered.Add(1); gotSeg.Store(pos.Segment) })
	<-started
	// The fsync is still blocked, so the append has not returned, yet the
	// record is already registered: reclamation can never miss it.
	if registered.Load() != 1 {
		t.Fatal("onWritten must run before the writer waits for the fsync")
	}
	assertStillPending(t, ch, "append")
	close(gate)
	r := mustResult(t, ch, "append")
	if r.err != nil || r.seg != gotSeg.Load() || r.seg != 1 {
		t.Fatalf("append = %+v, hook saw segment %d, want segment 1 from both", r, gotSeg.Load())
	}
}

// ---- rotation --------------------------------------------------------------

func TestRotationWaitsForInFlightFsyncAndNeverClosesTheFileUnderIt(t *testing.T) {
	fs := newFakeFS()
	gate := make(chan struct{})
	started := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		if n == 1 {
			close(started)
			<-gate
		}
		return nil
	}
	// The second record does not fit next to the first, so it must rotate.
	w := newFakeWAL(t, fs, recSize(1)+1, DefaultGroupCommitConfig())

	a := goAppend(w, rec(1), nil)
	<-started
	b := goAppend(w, rec(2), nil)
	waitFor(t, "B to be waiting to rotate", func() bool { _, _, lc, _ := w.snapshot(); return lc == 1 })
	if fs.file(0).closed {
		t.Fatal("segment 1 was closed while its fsync was still running")
	}

	close(gate)
	ra, rb := mustResult(t, a, "A"), mustResult(t, b, "B")
	if ra.err != nil || ra.seg != 1 {
		t.Fatalf("A = %+v, want segment 1", ra)
	}
	if rb.err != nil || rb.seg != 2 {
		t.Fatalf("B = %+v, want segment 2: it must report the segment actually holding it", rb)
	}
	f1 := fs.file(0)
	f1.mu.Lock()
	closed, bad := f1.closed, f1.closedWhileSyncing
	f1.mu.Unlock()
	if !closed || bad {
		t.Fatalf("segment 1 closed=%v closedWhileSyncing=%v, want closed after its fsync only", closed, bad)
	}
}

func TestBatchSpanningARotationSyncsTheSealedFileBeforeSealingIt(t *testing.T) {
	fs := newFakeFS()
	gate := make(chan struct{})
	started := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		if n == 1 {
			close(started)
			<-gate
		}
		return nil
	}
	// Records 1 and 2 fit in segment 1; record 3 forces rotation.
	w := newFakeWAL(t, fs, 2*recSize(1)+1, DefaultGroupCommitConfig())

	a := goAppend(w, rec(1), nil)
	<-started
	b := goAppend(w, rec(2), nil) // written into segment 1 while fsync #1 runs
	waitFor(t, "B to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == 2 })
	c := goAppend(w, rec(3), nil) // needs rotation
	waitFor(t, "C to be waiting to rotate", func() bool { _, _, lc, _ := w.snapshot(); return lc == 1 })

	close(gate)
	ra, rb, rc := mustResult(t, a, "A"), mustResult(t, b, "B"), mustResult(t, c, "C")
	if ra.err != nil || rb.err != nil || rc.err != nil {
		t.Fatalf("results: %+v %+v %+v", ra, rb, rc)
	}
	if ra.seg != 1 || rb.seg != 1 || rc.seg != 2 {
		t.Fatalf("segments = %d,%d,%d, want 1,1,2", ra.seg, rb.seg, rc.seg)
	}
	// B's record lives in segment 1, so segment 1 must have been fsynced again
	// (after fsync #1 captured only A) before it was sealed.
	if got := fs.file(0).syncCount; got != 2 {
		t.Fatalf("segment 1 fsyncs = %d, want 2 (remainder synced before sealing)", got)
	}
}

func TestExplicitRotateIsNotStarvedByContinuousAppenders(t *testing.T) {
	fs := newFakeFS()
	fs.syncHook = func(int, *fakeFile) error { time.Sleep(100 * time.Microsecond); return nil }
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	var stop atomic.Bool
	var appended atomic.Int64
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if _, err := w.AppendRecordWithSeg(rec(1)); err != nil {
					errs <- err
					return
				}
				appended.Add(1)
			}
		}()
	}
	// Rotations are prioritised over appenders, so on a coarse scheduler they can
	// all finish before any appender goroutine has run. Start rotating only once
	// appends are demonstrably in flight, or the test measures scheduling luck.
	waitForAppends := func(atLeast int64, what string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for appended.Load() < atLeast {
			if time.Now().After(deadline) {
				t.Fatalf("%s: only %d appends completed", what, appended.Load())
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitForAppends(1, "before rotating")
	for i := 0; i < 10; i++ {
		done := make(chan error, 1)
		go func() { _, err := w.Rotate(); done <- err }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Rotate() error = %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Rotate() starved by continuous appenders")
		}
	}
	// Appenders must still make progress after the rotations (no lock-out).
	waitForAppends(appended.Load()+1, "after rotating")
	stop.Store(true)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("appender error: %v", err)
	}
}

// ---- failure ---------------------------------------------------------------

func TestFsyncFailureWakesEveryOutstandingWriterAndBreaksTheWAL(t *testing.T) {
	fs := newFakeFS()
	gate := make(chan struct{})
	started := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		if n == 1 {
			close(started)
			<-gate
			return errors.New("disk on fire")
		}
		return nil
	}
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	a := goAppend(w, rec(1), nil)
	<-started
	b := goAppend(w, rec(2), nil) // written while the failing fsync runs,
	c := goAppend(w, rec(3), nil) // so not part of its target
	waitFor(t, "B and C to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == 3 })
	close(gate)

	for name, ch := range map[string]<-chan appendResult{"A": a, "B": b, "C": c} {
		r := mustResult(t, ch, name+" (must not hang)")
		if !errors.Is(r.err, ErrWALBroken) {
			t.Fatalf("%s error = %v, want ErrWALBroken", name, r.err)
		}
	}
	if err := w.Err(); !errors.Is(err, ErrWALBroken) {
		t.Fatalf("Err() = %v, want ErrWALBroken", err)
	}
	if _, err := w.AppendRecordWithSeg(rec(4)); !errors.Is(err, ErrWALBroken) {
		t.Fatalf("append on a broken WAL = %v, want ErrWALBroken", err)
	}
	if _, err := w.Rotate(); !errors.Is(err, ErrWALBroken) {
		t.Fatalf("Rotate() on a broken WAL = %v, want ErrWALBroken", err)
	}
	if err := w.RemoveSegmentsUpTo(100); !errors.Is(err, ErrWALBroken) {
		t.Fatalf("RemoveSegmentsUpTo() on a broken WAL = %v, want ErrWALBroken (files must be preserved)", err)
	}
}

// The interleaving: an fsync that covers followers F and G is in flight, and a
// concurrent writer H's write fails, breaking the WAL. Expected behaviour: H
// fails at once, but F and G are covered by an fsync that is still running, so
// they keep waiting and get that fsync's outcome (here: success). Returning an
// error to them early would report a failure for records about to be confirmed
// durable.
func TestCoveredFollowersKeepWaitingWhenAConcurrentWriteBreaksTheWALMidFsync(t *testing.T) {
	fs := newFakeFS()
	gate1, gate2 := make(chan struct{}), make(chan struct{})
	started1, started2 := make(chan struct{}), make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		switch n {
		case 1:
			close(started1)
			<-gate1
		case 2:
			close(started2)
			<-gate2
		}
		return nil
	}
	fs.failWrite = func(n int) bool { return n == 4 } // X=1, F=2, G=3, H=4
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	x := goAppend(w, rec(1), nil) // leads fsync #1, covering ticket 1 only
	<-started1
	f := goAppend(w, rec(2), nil)
	g := goAppend(w, rec(3), nil)
	waitFor(t, "F and G to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == 3 })

	close(gate1)
	if r := mustResult(t, x, "X"); r.err != nil {
		t.Fatalf("X: %v", r.err)
	}
	<-started2 // F or G now leads fsync #2 with target 3, covering both

	h := goAppend(w, rec(4), nil) // its write fails while fsync #2 is in flight
	if r := mustResult(t, h, "H"); !errors.Is(r.err, ErrWALBroken) {
		t.Fatalf("H error = %v, want ErrWALBroken", r.err)
	}
	if err := w.Err(); !errors.Is(err, ErrWALBroken) {
		t.Fatalf("Err() = %v, want ErrWALBroken", err)
	}
	assertStillPending(t, f, "F (covered by the fsync still in flight)")
	assertStillPending(t, g, "G (covered by the fsync still in flight)")

	close(gate2)
	if r := mustResult(t, f, "F"); r.err != nil {
		t.Fatalf("F = %v, want success: its fsync succeeded", r.err)
	}
	if r := mustResult(t, g, "G"); r.err != nil {
		t.Fatalf("G = %v, want success: its fsync succeeded", r.err)
	}
	if _, err := w.AppendRecordWithSeg(rec(5)); !errors.Is(err, ErrWALBroken) {
		t.Fatalf("append after the break = %v, want ErrWALBroken", err)
	}
}

// Same interleaving, but the in-flight fsync fails: the covered followers must
// then fail too (and not hang).
func TestCoveredFollowersFailWhenTheInFlightFsyncFailsAfterAConcurrentBreak(t *testing.T) {
	fs := newFakeFS()
	gate1, gate2 := make(chan struct{}), make(chan struct{})
	started1, started2 := make(chan struct{}), make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		switch n {
		case 1:
			close(started1)
			<-gate1
		case 2:
			close(started2)
			<-gate2
			return errors.New("disk on fire")
		}
		return nil
	}
	fs.failWrite = func(n int) bool { return n == 4 }
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	x := goAppend(w, rec(1), nil)
	<-started1
	f := goAppend(w, rec(2), nil)
	g := goAppend(w, rec(3), nil)
	waitFor(t, "F and G to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == 3 })
	close(gate1)
	mustResult(t, x, "X")
	<-started2
	h := goAppend(w, rec(4), nil)
	mustResult(t, h, "H")

	close(gate2)
	for name, ch := range map[string]<-chan appendResult{"F": f, "G": g} {
		if r := mustResult(t, ch, name+" (must not hang)"); !errors.Is(r.err, ErrWALBroken) {
			t.Fatalf("%s = %v, want ErrWALBroken", name, r.err)
		}
	}
}

func TestRemoveSegmentsUpToStopsAtTheFirstFailureSoSurvivorsStayASuffix(t *testing.T) {
	dir := t.TempDir()
	w, err := CreateWAL(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	appendN(t, w, 1, 1)
	if _, err := w.Rotate(); err != nil {
		t.Fatal(err)
	}
	appendN(t, w, 2, 2)
	if _, err := w.Rotate(); err != nil {
		t.Fatal(err)
	}
	appendN(t, w, 3, 3) // segments 1, 2 sealed; 3 active

	first := w.segmentPath(1)
	w.remove = func(p string) error {
		if p == first {
			return errors.New("file in use")
		}
		return os.Remove(p)
	}
	if err := w.RemoveSegmentsUpTo(2); err == nil {
		t.Fatal("RemoveSegmentsUpTo() error = nil, want the failure reported")
	}
	ids, err := w.Segments()
	if err != nil {
		t.Fatal(err)
	}
	// Segment 2 holds NEWER records than segment 1. It must not be deleted
	// while segment 1 survives, or replay would see only the older records.
	if fmt.Sprint(ids) != "[1 2 3]" {
		t.Fatalf("segments after a failed sweep = %v, want [1 2 3]", ids)
	}
}

// Reset cannot know which durable records an engine still owns as
// "acknowledged, not yet flushed", so it must refuse whenever the log holds any.
func TestResetRefusesWhileTheLogHoldsRecordsAndSucceedsOnAnEmptyLog(t *testing.T) {
	dir := t.TempDir()
	w, err := CreateWAL(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })

	if err := w.Reset(); err != nil {
		t.Fatalf("Reset() on an empty log error = %v, want nil", err)
	}
	appendN(t, w, 1, 2) // durable (fsynced) records, no engine has flushed them
	if err := w.Reset(); err == nil {
		t.Fatal("Reset() succeeded on a log holding durable records: it would delete acknowledged data")
	}
	if got := fmt.Sprint(replayedTraces(t, w)); got != "[t1 t2]" {
		t.Fatalf("records after a refused Reset = %s, want [t1 t2]", got)
	}
}

func sealedWAL(t *testing.T, n int) *WAL {
	t.Helper()
	w, err := CreateWAL(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	for i := 1; i <= n; i++ {
		appendN(t, w, i, i)
		if _, err := w.Rotate(); err != nil {
			t.Fatal(err)
		}
	} // segments 1..n sealed, n+1 active (empty)
	return w
}

// A segment at or below the durable watermark is a stale leftover (its unlink
// failed or did not persist) and must not be replayed.
func TestReplayIgnoresSegmentsAtOrBelowTheReclamationWatermark(t *testing.T) {
	w := sealedWAL(t, 3)
	first := w.segmentPath(1)
	w.remove = func(p string) error {
		if p == first {
			return errors.New("file in use")
		}
		return os.Remove(p)
	}
	if err := w.RemoveSegmentsUpTo(2); err == nil {
		t.Fatal("RemoveSegmentsUpTo() error = nil, want the unlink failure reported")
	}
	// The watermark (2) was written before the failed unlink, so segments 1 and 2
	// are both redundant even though both files are still present.
	if got := fmt.Sprint(replayedTraces(t, w)); got != "[t3]" {
		t.Fatalf("replay = %s, want [t3]", got)
	}
}

// A missing segment above the watermark is not proof of reclamation: it may be a
// lost directory entry for acknowledged records. Replay must fail closed.
func TestReplayFailsClosedOnAMissingSegmentAboveTheWatermark(t *testing.T) {
	w := sealedWAL(t, 3)
	if err := os.Remove(w.segmentPath(2)); err != nil {
		t.Fatal(err)
	}
	recs, err := w.Replay()
	if !errors.Is(err, ErrWALGap) {
		t.Fatalf("Replay() error = %v, want ErrWALGap", err)
	}
	if len(recs) != 0 {
		t.Fatalf("Replay() returned %d records alongside the gap error, want none", len(recs))
	}
}

func TestReplayFailsClosedWhenTheSegmentJustAboveTheWatermarkIsMissing(t *testing.T) {
	w := sealedWAL(t, 3)
	if err := w.RemoveSegmentsUpTo(1); err != nil { // watermark 1
		t.Fatal(err)
	}
	if err := os.Remove(w.segmentPath(2)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Replay(); !errors.Is(err, ErrWALGap) {
		t.Fatalf("Replay() error = %v, want ErrWALGap", err)
	}
}

func TestReplayRejectsACorruptWatermark(t *testing.T) {
	w := sealedWAL(t, 2)
	if err := w.RemoveSegmentsUpTo(1); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(w.watermarkPath(), []byte("garbage"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Replay(); err == nil {
		t.Fatal("Replay() with a corrupt watermark error = nil; treating it as 0 would replay stale segments")
	}
}

func TestResetRemovesTheWatermark(t *testing.T) {
	w := sealedWAL(t, 2)
	if err := w.RemoveSegmentsUpTo(2); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(w.watermarkPath()); err != nil {
		t.Fatalf("watermark missing after a sweep: %v", err)
	}
	if err := w.Reset(); err != nil {
		t.Fatalf("Reset() error = %v", err)
	}
	if _, err := os.Stat(w.watermarkPath()); !os.IsNotExist(err) {
		t.Fatalf("watermark still present after Reset (err=%v); a restarted id sequence would be ignored", err)
	}
}

// The watermark must be durable before the first unlink, and the directory must
// be synced after the unlinks.
func TestRemoveSegmentsUpToWritesTheWatermarkBeforeUnlinking(t *testing.T) {
	w := sealedWAL(t, 3)
	var events []string
	w.remove = func(p string) error {
		b, err := os.ReadFile(w.watermarkPath())
		if err != nil {
			t.Errorf("watermark not on disk at first unlink: %v", err)
		} else if len(b) == watermarkSize && binary.LittleEndian.Uint64(b[:8]) != 3 {
			t.Errorf("watermark = %d at unlink, want 3", binary.LittleEndian.Uint64(b[:8]))
		}
		events = append(events, "remove:"+filepath.Base(p))
		return os.Remove(p)
	}
	w.syncDirFn = func(string) error { events = append(events, "sync"); return nil }
	if err := w.RemoveSegmentsUpTo(3); err != nil {
		t.Fatalf("RemoveSegmentsUpTo() error = %v", err)
	}
	want := "[sync remove:wal_000001.log remove:wal_000002.log remove:wal_000003.log sync]"
	if got := fmt.Sprint(events); got != want {
		t.Fatalf("events = %s, want %s", got, want)
	}
}

func TestWriteFailureBreaksTheWALAndNeverRegistersOrAcks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(fs *fakeFS)
	}{
		{"error", func(fs *fakeFS) { fs.failWrite = func(n int) bool { return n == 2 } }},
		{"short write", func(fs *fakeFS) { fs.shortWrite = func(n int) bool { return n == 2 } }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFakeFS()
			tc.setup(fs)
			w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

			if _, err := w.AppendRecordWithSeg(rec(1)); err != nil {
				t.Fatalf("first append: %v", err)
			}
			var registered atomic.Int64
			_, err := w.AppendRecordTracked(rec(2), func(Position) { registered.Add(1) })
			if !errors.Is(err, ErrWALBroken) {
				t.Fatalf("failed write error = %v, want ErrWALBroken", err)
			}
			if registered.Load() != 0 {
				t.Fatal("onWritten ran for a record whose write failed")
			}
			// No record may land after a partial one.
			if _, err := w.AppendRecordWithSeg(rec(3)); !errors.Is(err, ErrWALBroken) {
				t.Fatalf("append after a failed write = %v, want ErrWALBroken", err)
			}
			if written, durable, _, _ := w.snapshot(); written != 1 || durable != 1 {
				t.Fatalf("tickets written=%d durable=%d, want 1/1: no ticket for the failed write", written, durable)
			}
		})
	}
}

func TestCloseDuringInFlightFsyncDrainsWaitersAndDoesNotHang(t *testing.T) {
	fs := newFakeFS()
	gate := make(chan struct{})
	started := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		if n == 1 {
			close(started)
			<-gate
		}
		return nil
	}
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	a := goAppend(w, rec(1), nil)
	<-started
	b := goAppend(w, rec(2), nil)
	waitFor(t, "B to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == 2 })

	closeDone := make(chan error, 1)
	go func() { closeDone <- w.Close() }()
	waitFor(t, "Close to be waiting", func() bool { _, _, lc, _ := w.snapshot(); return lc == 1 })
	select {
	case <-closeDone:
		t.Fatal("Close returned while an fsync was still in flight")
	case <-time.After(40 * time.Millisecond):
	}

	close(gate)
	if r := mustResult(t, a, "A"); r.err != nil {
		t.Fatalf("A: %v", r.err)
	}
	// B was written after fsync #1 captured its target: Close must sync it so
	// B resolves with success instead of hanging or being dropped.
	if r := mustResult(t, b, "B"); r.err != nil {
		t.Fatalf("B: %v", r.err)
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close() hung")
	}
	if _, err := w.AppendRecordWithSeg(rec(3)); err == nil {
		t.Fatal("append after Close() succeeded")
	}
	f := fs.file(0)
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.closed || f.closedWhileSyncing {
		t.Fatalf("closed=%v closedWhileSyncing=%v", f.closed, f.closedWhileSyncing)
	}
}

// ---- batching config and admission ----------------------------------------

func TestAdmissionControlBoundsOutstandingWriters(t *testing.T) {
	fs := newFakeFS()
	gate := make(chan struct{})
	started := make(chan struct{})
	fs.syncHook = func(n int, _ *fakeFile) error {
		if n == 1 {
			close(started)
			<-gate
		}
		return nil
	}
	w := newFakeWAL(t, fs, 0, GroupCommitConfig{MaxRecords: 1, MaxOutstandingRecords: 2})

	a := goAppend(w, rec(1), nil)
	<-started
	b := goAppend(w, rec(2), nil)
	waitFor(t, "B to be written", func() bool { wr, _, _, _ := w.snapshot(); return wr == 2 })
	c := goAppend(w, rec(3), nil) // two records outstanding: C must not be written yet
	time.Sleep(40 * time.Millisecond)
	if wr, _, _, _ := w.snapshot(); wr != 2 {
		t.Fatalf("written = %d, want 2: admission control must hold C back", wr)
	}

	close(gate)
	for name, ch := range map[string]<-chan appendResult{"A": a, "B": b, "C": c} {
		if r := mustResult(t, ch, name); r.err != nil {
			t.Fatalf("%s: %v", name, r.err)
		}
	}
}

func TestMaxDelayStartsEarlyOnceMaxRecordsIsReached(t *testing.T) {
	fs := newFakeFS()
	w := newFakeWAL(t, fs, 0, GroupCommitConfig{MaxRecords: 3, MaxDelay: 3 * time.Second})

	start := time.Now()
	var results []<-chan appendResult
	for i := 1; i <= 3; i++ {
		results = append(results, goAppend(w, rec(i), nil))
	}
	for i, ch := range results {
		if r := mustResult(t, ch, fmt.Sprintf("writer %d", i)); r.err != nil {
			t.Fatalf("writer %d: %v", i, r.err)
		}
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("the leader waited out MaxDelay instead of starting once MaxRecords was reached")
	}
	if got := fs.syncTotal(); got != 1 {
		t.Fatalf("fsync count = %d, want 1 for a batch of 3", got)
	}
}

func TestSingleWriterWithDefaultConfigSyncsImmediately(t *testing.T) {
	fs := newFakeFS()
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())
	start := time.Now()
	if _, err := w.AppendRecordWithSeg(rec(1)); err != nil {
		t.Fatalf("append: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("a lone writer was delayed")
	}
	if fs.syncTotal() != 1 {
		t.Fatalf("fsync count = %d, want 1", fs.syncTotal())
	}
}

// ---- hardening (real files) -----------------------------------------------

func TestAppendRejectsRecordsThatCouldNotBeReplayed(t *testing.T) {
	fs := newFakeFS()
	w := newFakeWAL(t, fs, 0, DefaultGroupCommitConfig())

	long := make([]byte, 70000) // past the uint16 string-length prefix
	r := rec(1)
	r.Span.AgentID = string(long)
	if _, err := w.AppendRecordWithSeg(r); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("append = %v, want ErrRecordTooLarge", err)
	}
	if err := w.Err(); err != nil {
		t.Fatalf("a rejected record must not break the WAL: %v", err)
	}
	f := fs.file(0)
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.data) != 0 {
		t.Fatalf("%d bytes reached the file for a rejected record", len(f.data))
	}
}

func appendN(t *testing.T, w *WAL, from, to int) {
	t.Helper()
	for i := from; i <= to; i++ {
		if err := w.AppendRecord(rec(i)); err != nil {
			t.Fatalf("AppendRecord(%d) error = %v", i, err)
		}
	}
}

func replayedTraces(t *testing.T, w *WAL) []string {
	t.Helper()
	records, err := w.Replay()
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	var got []string
	for _, r := range records {
		got = append(got, r.Span.TraceID)
	}
	return got
}

func TestOpenCutsOffATornTailSoLaterAppendsReplayCleanly(t *testing.T) {
	for _, tc := range []struct {
		name string
		tear func(t *testing.T, path string, size int64)
		cut  int64 // expected bytes removed
	}{
		{"partial payload", func(t *testing.T, path string, size int64) {
			if err := os.Truncate(path, size-5); err != nil {
				t.Fatal(err)
			}
		}, int64(recSize(3)) - 5},
		{"partial header", func(t *testing.T, path string, size int64) {
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err := f.Write([]byte{1, 2, 3, 4}); err != nil {
				t.Fatal(err)
			}
		}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "wal.log")
			w, err := CreateWAL(path)
			if err != nil {
				t.Fatal(err)
			}
			appendN(t, w, 1, 3)
			seg := w.segmentPath(w.CurrentSegment())
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(seg)
			if err != nil {
				t.Fatal(err)
			}
			tc.tear(t, seg, info.Size())

			re, err := CreateWAL(path)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			t.Cleanup(func() { _ = re.Close() })
			if got := re.TailRepairedBytes(); got != tc.cut {
				t.Fatalf("TailRepairedBytes() = %d, want %d", got, tc.cut)
			}
			sidecars, _ := filepath.Glob(seg + ".torn-*")
			if len(sidecars) != 1 {
				t.Fatalf("sidecars = %v, want exactly one preserving the cut bytes", sidecars)
			}

			// The proof that matters: a record appended after the repair must
			// still be readable, which it would not be after an uncut torn tail.
			appendN(t, re, 4, 4)
			want := "[t1 t2 t4]"
			if tc.name == "partial header" {
				want = "[t1 t2 t3 t4]"
			}
			if got := fmt.Sprint(replayedTraces(t, re)); got != want {
				t.Fatalf("replay = %s, want %s", got, want)
			}
		})
	}
}

func TestOpenDoesNotRepairChecksumCorruptionOrDiscardAnything(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := CreateWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, w, 1, 3)
	seg := w.segmentPath(w.CurrentSegment())
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	data[recordHeaderSize] ^= 0xFF // complete record, wrong CRC: corruption, not a torn tail
	if err := os.WriteFile(seg, data, 0644); err != nil {
		t.Fatal(err)
	}

	re, err := CreateWAL(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = re.Close() })
	if re.TailRepairedBytes() != 0 {
		t.Fatal("a checksum mismatch was treated as a torn tail")
	}
	after, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(data) {
		t.Fatalf("file size changed from %d to %d: nothing may be discarded on corruption", len(data), len(after))
	}
	if _, err := re.Replay(); err == nil {
		t.Fatal("Replay() error = nil, want the checksum mismatch reported")
	}
}

// The sidecar holding the cut bytes must be reachable (directory synced) before
// the original is truncated, or a power loss could lose the bytes with it.
func TestTornTailRepairSyncsTheSidecarsDirectoryBeforeTruncating(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := CreateWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, w, 1, 3)
	seg := w.segmentPath(w.CurrentSegment())
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(seg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(seg, info.Size()-5); err != nil {
		t.Fatal(err)
	}
	torn := info.Size() - 5

	calls := 0
	_, err = repairTornTailSync(seg, func(string) error {
		calls++
		if calls == 1 {
			// First directory sync: sidecar exists, original NOT yet cut.
			if m, _ := filepath.Glob(seg + ".torn-*"); len(m) != 1 {
				t.Errorf("sidecars at first dir sync = %v, want 1", m)
			}
			if st, e := os.Stat(seg); e != nil || st.Size() != torn {
				t.Errorf("segment already truncated at the first dir sync (size=%v err=%v)", st, e)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("repairTornTailSync() error = %v", err)
	}
	if calls < 2 {
		t.Fatalf("directory synced %d time(s), want at least 2 (after sidecar, after truncate)", calls)
	}
}

// ---- positions (rollup watermark support) -----------------------------------

// A record's Position is the end of the record: its segment and the byte offset
// just past it. Rollup state stores a Position to say which WAL prefix it covers,
// so it must match what Replay reports for the same record exactly.
func TestAppendPositionMatchesReplayAndFileSize(t *testing.T) {
	w, err := CreateWAL(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })

	var want []Position
	var offset uint64
	for i := 1; i <= 5; i++ {
		var hooked Position
		pos, err := w.AppendRecordTracked(rec(i), func(p Position) { hooked = p })
		if err != nil {
			t.Fatal(err)
		}
		offset += recSize(i)
		if pos != (Position{Segment: 1, EndOffset: offset}) {
			t.Fatalf("append %d position = %+v, want {1 %d}", i, pos, offset)
		}
		if hooked != pos {
			t.Fatalf("append %d: hook saw %+v but the call returned %+v", i, hooked, pos)
		}
		want = append(want, pos)
	}
	if st, err := os.Stat(w.segmentPath(1)); err != nil || uint64(st.Size()) != offset {
		t.Fatalf("segment size = %v (err %v), want %d: the last position must equal the file size", st, err, offset)
	}

	got, err := w.Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("replayed %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Position != want[i] {
			t.Fatalf("replayed record %d position = %+v, want %+v", i, got[i].Position, want[i])
		}
	}
}

// With many concurrent writers, positions handed to the registration hook are
// strictly increasing in hook order: that order is the ticket order, which is the
// order the engine's ordered ingest queue consumes, and Apply skips anything at
// or below the covered position, so any inversion would silently lose a record.
func TestConcurrentAppendPositionsAreStrictlyIncreasingInHookOrder(t *testing.T) {
	w, err := CreateWALWithSegmentSize(filepath.Join(t.TempDir(), "wal.log"), 2048)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })

	var mu sync.Mutex
	var order []Position
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := w.AppendRecordTracked(rec(g*100+i), func(p Position) {
					mu.Lock()
					order = append(order, p)
					mu.Unlock()
				}); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if len(order) != 8*50 {
		t.Fatalf("hook ran %d times, want %d", len(order), 8*50)
	}
	for i := 1; i < len(order); i++ {
		if !order[i].After(order[i-1]) {
			t.Fatalf("hook order position %d = %+v is not after %+v", i, order[i], order[i-1])
		}
	}
	recs, err := w.Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != len(order) {
		t.Fatalf("replayed %d records, want %d", len(recs), len(order))
	}
	for i := range recs {
		if recs[i].Position != order[i] {
			t.Fatalf("record %d: replay position %+v != hook position %+v", i, recs[i].Position, order[i])
		}
	}
}

// Replay's fallback trim (for a tail that open did not repair) must keep the cut
// bytes in a sidecar, keep the size accounting right, and leave the log
// appendable with correct positions afterwards.
func TestReplayTrimsAnIncompleteTailIntoASidecarAndStaysAppendable(t *testing.T) {
	w, err := CreateWAL(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	appendN(t, w, 1, 2)
	seg := w.segmentPath(w.CurrentSegment())

	// A partial record appears after the last complete one, with the WAL open.
	f, err := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	got, err := w.Replay()
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("replayed %d records, want 2", len(got))
	}
	if m, _ := filepath.Glob(seg + ".torn-*"); len(m) != 1 {
		t.Fatalf("sidecars = %v, want exactly one preserving the cut bytes", m)
	}
	if st, _ := os.Stat(seg); uint64(st.Size()) != recSize(1)+recSize(2) {
		t.Fatalf("segment size after trim = %d, want %d", st.Size(), recSize(1)+recSize(2))
	}
	if w.TailRepairedBytes() < 4 {
		t.Fatalf("TailRepairedBytes() = %d, want at least the 4 cut bytes", w.TailRepairedBytes())
	}

	pos, err := w.AppendRecordWithPosition(rec(3))
	if err != nil {
		t.Fatal(err)
	}
	if want := recSize(1) + recSize(2) + recSize(3); pos.EndOffset != want {
		t.Fatalf("position after trim+append = %d, want %d", pos.EndOffset, want)
	}
	if got := fmt.Sprint(replayedTraces(t, w)); got != "[t1 t2 t3]" {
		t.Fatalf("records after trim+append = %s, want [t1 t2 t3]", got)
	}
}

// ---- watermark edge cases ---------------------------------------------------

// The gap rule as a pure function, so every shape is testable without touching
// the filesystem (deleting an open file is not possible on Windows).
func TestCheckSegmentGapShapes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ids     []uint64
		mark    uint64
		wantErr bool
	}{
		{"no watermark, no segments", nil, 0, false},
		{"no watermark, contiguous", []uint64{1, 2, 3}, 0, false},
		{"no watermark, gap in the middle", []uint64{1, 3}, 0, true},
		{"watermark, first segment right above it", []uint64{5, 6}, 4, false},
		{"watermark, gap just above it", []uint64{6, 7}, 4, true},
		{"watermark, gap in the middle", []uint64{5, 7}, 4, true},
		{"watermark and NO segment above it", nil, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkSegmentGap(tc.ids, tc.mark)
			if tc.wantErr != (err != nil) {
				t.Fatalf("checkSegmentGap(%v, %d) = %v, wantErr %v", tc.ids, tc.mark, err, tc.wantErr)
			}
			if err != nil && !errors.Is(err, ErrWALGap) {
				t.Fatalf("error %v does not match ErrWALGap", err)
			}
		})
	}
}

// Every segment above the watermark is gone. Replay must fail closed, not return
// an empty log as if nothing had ever been acknowledged. (Unlinks an open file,
// so Linux/macOS only.)
func TestReplayFailsClosedWhenNoSegmentAboveTheWatermarkSurvives(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("cannot unlink the open active segment on Windows; covered by TestCheckSegmentGapShapes")
	}
	w := sealedWAL(t, 3)
	if err := w.RemoveSegmentsUpTo(3); err != nil { // watermark 3; segment 4 is the active one
		t.Fatal(err)
	}
	if err := os.Remove(w.segmentPath(4)); err != nil {
		t.Fatal(err)
	}
	recs, err := w.Replay()
	if !errors.Is(err, ErrWALGap) {
		t.Fatalf("Replay() = %d records, error %v; want ErrWALGap: nothing above watermark 3 survives", len(recs), err)
	}
}

// If the only segments left are at or below the watermark, opening must not pick
// one of them as the active WAL: new acknowledged writes would go into a segment
// that every future Replay ignores.
func TestOpenRefusesToReuseASegmentAtOrBelowTheWatermark(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := CreateWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		appendN(t, w, i, i)
		if _, err := w.Rotate(); err != nil {
			t.Fatal(err)
		}
	} // segments 1-3 sealed, 4 active
	stale := w.segmentPath(3)
	w.remove = func(p string) error { // the unlink of 3 does not persist
		if p == stale {
			return errors.New("file in use")
		}
		return os.Remove(p)
	}
	if err := w.RemoveSegmentsUpTo(3); err == nil {
		t.Fatal("expected the failed unlink to be reported")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Segment 4 (the active one) is lost; only stale segment 3 remains.
	if err := os.Remove(filepath.Join(dir, "wal_000004.log")); err != nil {
		t.Fatal(err)
	}

	re, err := CreateWAL(path)
	if err == nil {
		// Show the harm if it is allowed: an acknowledged write that replay drops.
		_, aerr := re.AppendRecordWithSeg(rec(9))
		got, _ := re.Replay()
		_ = re.Close()
		t.Fatalf("CreateWAL() succeeded (append err %v) with only segments at or below the watermark left; the write is replayed as %d records", aerr, len(got))
	}
	if !errors.Is(err, ErrWALGap) {
		t.Fatalf("CreateWAL() error = %v, want ErrWALGap", err)
	}
}

func TestOpenRefusesWhenTheWatermarkExistsButNoSegmentDoes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := CreateWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		appendN(t, w, i, i)
		if _, err := w.Rotate(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.RemoveSegmentsUpTo(2); err != nil { // watermark 2, active segment 3
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "wal_000003.log")); err != nil {
		t.Fatal(err)
	}
	if re, err := CreateWAL(path); err == nil {
		_ = re.Close()
		t.Fatal("CreateWAL() succeeded with a watermark and no segments: it would start a log at segment 1, which replay ignores")
	} else if !errors.Is(err, ErrWALGap) {
		t.Fatalf("CreateWAL() error = %v, want ErrWALGap", err)
	}
}

// A healthy reopen after a sweep must still work (guards against over-refusing).
func TestOpenAfterASweepStillWorks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := CreateWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		appendN(t, w, i, i)
		if _, err := w.Rotate(); err != nil {
			t.Fatal(err)
		}
	}
	appendN(t, w, 3, 3)
	if err := w.RemoveSegmentsUpTo(2); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	re, err := CreateWAL(path)
	if err != nil {
		t.Fatalf("reopen after a sweep: %v", err)
	}
	t.Cleanup(func() { _ = re.Close() })
	if got := fmt.Sprint(replayedTraces(t, re)); got != "[t3]" {
		t.Fatalf("replay after reopen = %s, want [t3]", got)
	}
}
