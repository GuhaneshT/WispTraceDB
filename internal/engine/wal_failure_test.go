package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/GuhaneshT/WispTraceDB/internal/wal"
)

func walFiles(t *testing.T, cfg WispTraceConfig) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(filepath.Dir(cfg.WALPath), "wal_*.log"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	return files
}

// A broken WAL needs a restart, but spans it already acknowledged must still
// reach a segment and the index, the WAL files must be preserved, and the next
// open must replay them without duplicating anything.
func TestFlushContinuesOnABrokenWALWithoutReclaimingItsFiles(t *testing.T) {
	cfg := testConfig(t)
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}

	for _, s := range []wal.SpanPayload{testSpan("t-brk", "s1", 100), testSpan("t-brk", "s2", 101)} {
		if err := wt.InsertSpan(s); err != nil {
			t.Fatalf("InsertSpan() error = %v", err)
		}
	}
	wt.WaitForIngest() // acknowledged, buffered, not yet flushed
	before := walFiles(t, cfg)

	wt.wal.InjectFailure(errors.New("injected fsync failure"))
	if err := wt.WALHealth(); !errors.Is(err, wal.ErrWALBroken) {
		t.Fatalf("WALHealth() = %v, want ErrWALBroken", err)
	}

	// Rotate is refused on a broken WAL; the flush must carry on regardless.
	if err := wt.Flush(); err != nil {
		t.Fatalf("Flush() on a broken WAL error = %v, want nil: acknowledged spans must still become queryable", err)
	}
	for _, id := range []string{"s1", "s2"} {
		if _, found, err := wt.GetSpan("t-brk", id); err != nil || !found {
			t.Fatalf("GetSpan(%s) found=%v err=%v, want the span after the flush", id, found, err)
		}
	}
	live, err := wt.LiveSegments()
	if err != nil || fmt.Sprint(live) != "[1]" {
		t.Fatalf("LiveSegments() = %v, %v, want [1]", live, err)
	}

	// Reclamation is skipped: nothing the WAL held may be deleted.
	after := walFiles(t, cfg)
	if len(after) < len(before) {
		t.Fatalf("WAL files went from %v to %v: a broken WAL must not be reclaimed", before, after)
	}

	// And no new write is accepted.
	if err := wt.InsertSpan(testSpan("t-brk", "s3", 102)); !errors.Is(err, wal.ErrWALBroken) {
		t.Fatalf("InsertSpan() on a broken WAL = %v, want ErrWALBroken", err)
	}
	if err := wt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	// Restart: the preserved WAL replays against an index that already has
	// these spans, so nothing is duplicated.
	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()
	if err := wt2.WALHealth(); err != nil {
		t.Fatalf("WALHealth() after restart = %v, want healthy", err)
	}
	all, err := wt2.RangeQuery(RangeFilter{StartTS: 0, EndTS: 1<<63 - 1})
	if err != nil {
		t.Fatalf("RangeQuery() error = %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("RangeQuery() returned %d spans after restart, want exactly 2", len(all))
	}
	live, _ = wt2.LiveSegments()
	if fmt.Sprint(live) != "[1]" {
		t.Fatalf("LiveSegments() after restart = %v, want [1] (no re-flush)", live)
	}
}

// Any failure after a segment file was created used to return before
// nextSegmentID advanced, so every later flush tried to overwrite that file and
// failed until restart. Here the checkpoint save fails after the segment, index
// and manifest were committed.
func TestFlushAfterAFailureFollowingSegmentCreationDoesNotReuseTheSegmentID(t *testing.T) {
	cfg := testConfig(t)
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}
	defer wt.Close()

	// A directory where the checkpoint file belongs makes its rename fail.
	if err := os.Mkdir(cfg.CheckpointPath, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	for _, s := range []wal.SpanPayload{testSpan("t-id", "s1", 100), testSpan("t-id", "s2", 101)} {
		if err := wt.InsertSpan(s); err != nil {
			t.Fatalf("InsertSpan() error = %v", err)
		}
	}
	wt.WaitForIngest()
	if err := wt.Flush(); err == nil {
		t.Skip("could not make the checkpoint save fail on this platform")
	}

	if err := os.Remove(cfg.CheckpointPath); err != nil {
		t.Fatalf("remove checkpoint dir: %v", err)
	}
	if err := wt.InsertSpan(testSpan("t-id", "s3", 102)); err != nil {
		t.Fatalf("InsertSpan() error = %v", err)
	}
	wt.WaitForIngest()
	if err := wt.Flush(); err != nil {
		t.Fatalf("Flush() after the earlier failure error = %v: the consumed segment id must not be reused", err)
	}
	if _, found, err := wt.GetSpan("t-id", "s3"); err != nil || !found {
		t.Fatalf("GetSpan(s3) found=%v err=%v", found, err)
	}
	live, err := wt.LiveSegments()
	if err != nil {
		t.Fatalf("LiveSegments() error = %v", err)
	}
	has2 := false
	for _, id := range live {
		has2 = has2 || id == 2
	}
	if !has2 {
		t.Fatalf("LiveSegments() = %v, want a second segment (id 2) for the later flush", live)
	}
}

// A crash mid-append leaves an incomplete final WAL record. It was never
// acknowledged; opening must cut it off, report it, keep every complete record,
// and let new appends proceed.
func TestTornWALTailIsRepairedAndObservableAfterRestart(t *testing.T) {
	cfg := testConfig(t)
	cfg.SegmentFlushThreshold = 100 // keep everything unflushed in the WAL
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}
	if got := wt.WALTailRepairedBytes(); got != 0 {
		t.Fatalf("WALTailRepairedBytes() on a fresh database = %d, want 0", got)
	}
	for i := 1; i <= 3; i++ {
		if err := wt.InsertSpan(testSpan("t-torn", fmt.Sprintf("s%d", i), int64(100+i))); err != nil {
			t.Fatalf("InsertSpan() error = %v", err)
		}
	}
	wt.WaitForIngest()
	if err := wt.CloseWithoutFlush(); err != nil {
		t.Fatalf("CloseWithoutFlush() error = %v", err)
	}

	segPath := filepath.Join(filepath.Dir(cfg.WALPath), "wal_000001.log")
	info, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat wal segment: %v", err)
	}
	if err := os.Truncate(segPath, info.Size()-5); err != nil { // tear the third record
		t.Fatalf("truncate: %v", err)
	}

	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()
	if wt2.WALTailRepairedBytes() <= 0 {
		t.Fatal("WALTailRepairedBytes() = 0 after a torn tail, want the repaired size reported")
	}
	sidecars, _ := filepath.Glob(segPath + ".torn-*")
	if len(sidecars) != 1 {
		t.Fatalf("sidecars = %v, want exactly one", sidecars)
	}
	for _, id := range []string{"s1", "s2"} {
		if _, found, _ := wt2.GetSpan("t-torn", id); !found {
			t.Fatalf("complete record %s was lost by the repair", id)
		}
	}
	if _, found, _ := wt2.GetSpan("t-torn", "s3"); found {
		t.Fatal("the torn (never acknowledged) record was resurrected")
	}
	if err := wt2.InsertSpan(testSpan("t-torn", "s4", 110)); err != nil {
		t.Fatalf("InsertSpan() after repair error = %v", err)
	}
}

// Recovery drops a superseded record from the buffer (so it cannot overwrite
// the newer version) but must keep its rollup contribution exactly as before.
func TestRecoveryKeepsRollupCountsForSupersededRecords(t *testing.T) {
	cfg := testConfig(t)
	cfg.SegmentFlushThreshold = 100
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}
	v1 := testSpan("t-roll", "s1", 100)
	v1.TokensIn = 1
	v2 := testSpan("t-roll", "s1", 100)
	v2.TokensIn = 2
	for _, s := range []wal.SpanPayload{v1, v2} {
		if err := wt.InsertSpan(s); err != nil {
			t.Fatalf("InsertSpan() error = %v", err)
		}
	}
	wt.WaitForIngest()
	live := func(w *WispTrace) int64 {
		buckets, err := w.QueryAggregations("1m", 0, 200000000000)
		if err != nil {
			t.Fatalf("QueryAggregations() error = %v", err)
		}
		var n int64
		for _, v := range buckets {
			n += v.Count
		}
		return n
	}
	beforeCrash := live(wt)
	if err := wt.CloseWithoutFlush(); err != nil {
		t.Fatalf("CloseWithoutFlush() error = %v", err)
	}

	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()
	if got := live(wt2); got != beforeCrash {
		t.Fatalf("rollup count after recovery = %d, want %d (the pre-crash count)", got, beforeCrash)
	}
	got, found, err := wt2.GetSpan("t-roll", "s1")
	if err != nil || !found || got.TokensIn != 2 {
		t.Fatalf("GetSpan() = %+v found=%v err=%v, want the newer version (TokensIn 2)", got, found, err)
	}
}
