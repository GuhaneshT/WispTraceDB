package engine

import (
	"testing"

	"github.com/GuhaneshT/WispTraceDB/internal/wal"
)

// appendRawToWAL simulates the crash residue where a flush committed (segment
// and index) but the WAL segments holding its records were not yet reclaimed.
func appendRawToWAL(t *testing.T, cfg WispTraceConfig, spans ...wal.SpanPayload) {
	t.Helper()
	w, err := wal.CreateWALWithSegmentSize(cfg.WALPath, wal.DefaultMaxSegmentSize)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	for _, s := range spans {
		if err := w.AppendRecord(wal.WALRecord{Span: s}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close wal: %v", err)
	}
}

// A key written twice, both flushed, both still in the WAL: replay used to
// treat the OLD version as "not indexed" (the index holds the newer one) and
// the NEW version as "already indexed", so the flush overwrote the newer
// version with the older one.
func TestRecoveryDoesNotReplayOlderVersionOverNewerIndexedOne(t *testing.T) {
	cfg := testConfig(t)
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}

	v1 := testSpan("t-ver", "s1", 100)
	v1.TokensIn = 1
	v2 := testSpan("t-ver", "s1", 100)
	v2.TokensIn = 2

	insertAndFlush(t, wt, v1)
	insertAndFlush(t, wt, v2)
	if err := wt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	appendRawToWAL(t, cfg, v1, v2)

	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()

	got, found, err := wt2.GetSpan("t-ver", "s1")
	if err != nil || !found {
		t.Fatalf("GetSpan() found=%v err=%v, want the span", found, err)
	}
	if got.TokensIn != 2 {
		t.Fatalf("GetSpan().TokensIn = %d, want 2: recovery resurrected the older version", got.TokensIn)
	}
}

// Delete then re-insert, both flushed, both still in the WAL: the replayed
// tombstone used to be applied (the index holds a live record, so it was "not
// indexed") while the re-insert was skipped, erasing a live acknowledged span.
func TestRecoveryDoesNotLetOldTombstoneEraseReinsertedSpan(t *testing.T) {
	cfg := testConfig(t)
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("CreateWispTraceWithConfig() error = %v", err)
	}

	live := testSpan("t-del", "s1", 100)
	tomb := live
	tomb.Deleted = true
	reinserted := testSpan("t-del", "s1", 100)
	reinserted.TokensIn = 9

	insertAndFlush(t, wt, live)
	insertAndFlush(t, wt, tomb)
	insertAndFlush(t, wt, reinserted)
	if err := wt.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	appendRawToWAL(t, cfg, tomb, reinserted)

	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()

	got, found, err := wt2.GetSpan("t-del", "s1")
	if err != nil {
		t.Fatalf("GetSpan() error = %v", err)
	}
	if !found {
		t.Fatal("GetSpan() found = false: recovery let a stale tombstone erase the re-inserted span")
	}
	if got.TokensIn != 9 {
		t.Fatalf("GetSpan().TokensIn = %d, want 9", got.TokensIn)
	}
}
