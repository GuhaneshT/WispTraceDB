package rollup

import (
	"os"
	"testing"

	"github.com/GuhaneshT/WispTraceDB/internal/wal"
)

// ─── Cost scaling tests ─────────────────────────────────────────────────────

// TestScaleCostPreservesSubDollarAmounts is the regression test for the bug
// where int64(span.Cost) truncated any cost under $1.00 to zero — the
// common case for a single LLM span.
func TestScaleCostPreservesSubDollarAmounts(t *testing.T) {
	cases := []float64{0.002, 0.05, 0.0001, 1.5, 0}
	for _, dollars := range cases {
		scaled := ScaleCost(dollars)
		if dollars > 0 && scaled == 0 {
			t.Fatalf("ScaleCost(%v) = 0, want > 0 (this is the truncation-to-zero bug)", dollars)
		}
		got := UnscaleCost(scaled)
		if diff := got - dollars; diff > 1e-9 || diff < -1e-9 {
			t.Fatalf("UnscaleCost(ScaleCost(%v)) = %v, want %v (within float rounding)", dollars, got, dollars)
		}
	}
}

// TestManagerAccumulatesScaledCostCorrectly proves the actual end-to-end
// path: adding several sub-dollar costs through the manager and reading the
// bucket back must reflect their real sum, not zero.
func TestManagerAccumulatesScaledCostCorrectly(t *testing.T) {
	mgr := NewRollupManager()
	ts := int64(10 * 1_000_000_000)

	costs := []float64{0.002, 0.003, 0.001} // sums to 0.006
	for _, c := range costs {
		mgr.Add(ts, "gpt-4o", ScaleCost(c), 0, 0, 0)
	}

	bucket, ok, _ := mgr.GetBucket(WindowMinute, BucketKey{WindowStart: 0, Model: "gpt-4o"})
	if !ok {
		t.Fatal("GetBucket() not found")
	}
	gotDollars := UnscaleCost(bucket.SumCost)
	wantDollars := 0.006
	if diff := gotDollars - wantDollars; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("SumCost as dollars = %v, want %v", gotDollars, wantDollars)
	}
}

// ─── RollupManager tests ────────────────────────────────────────────────────

// TestManagerRoutesToAllWindows verifies that a single Add call lands in all
// four window stores.
func TestManagerRoutesToAllWindows(t *testing.T) {
	mgr := NewRollupManager()

	// 90 seconds in nanoseconds — falls into the 1m bucket starting at 60s,
	// and into the 0s bucket for 5m / 1h / 1d.
	ts := int64(90 * 1_000_000_000)
	mgr.Add(ts, "gpt-4o", 100, 10, 20, 500)

	for _, window := range []string{WindowMinute, WindowFiveMin, WindowHour, WindowDay} {
		buckets, err := mgr.GetBucketInRange(window, 0, ts+1)
		if err != nil {
			t.Fatalf("window %s: GetBucketInRange: %v", window, err)
		}
		if len(buckets) != 1 {
			t.Fatalf("window %s: want 1 bucket, got %d", window, len(buckets))
		}
	}
}

// TestBucketAlignment verifies that a timestamp lands in the correct bucket
// for the 1m window.
func TestBucketAlignment(t *testing.T) {
	mgr := NewRollupManager()

	// Timestamp 90s → 1m bucket must start at 60s.
	ts := int64(90 * 1_000_000_000)
	mgr.Add(ts, "gpt-4o", 0, 0, 0, 0)

	expectedStart := int64(60 * 1_000_000_000)
	key := BucketKey{WindowStart: expectedStart, Model: "gpt-4o"}
	v, ok, err := mgr.GetBucket(WindowMinute, key)
	if err != nil {
		t.Fatalf("GetBucket: %v", err)
	}
	if !ok {
		t.Fatalf("expected bucket at WindowStart=%d, not found", expectedStart)
	}
	if v.Count != 1 {
		t.Fatalf("want Count=1, got %d", v.Count)
	}
}

// TestManagerUnknownWindowReturnsError verifies that an invalid window string
// returns an error rather than panicking.
func TestManagerUnknownWindowReturnsError(t *testing.T) {
	mgr := NewRollupManager()
	if _, _, err := mgr.GetBucket("2h", BucketKey{}); err == nil {
		t.Fatal("want error for unknown window, got nil")
	}
	if _, err := mgr.GetBucketInRange("2h", 0, 1); err == nil {
		t.Fatal("want error for unknown window in GetBucketInRange, got nil")
	}
}

// TestEvictRemovesOldBuckets verifies that Evict removes buckets strictly
// older than the given cutoff and returns them as the evicted set.
func TestEvictRemovesOldBuckets(t *testing.T) {
	store := NewStore(WindowSizeMinute)

	// Bucket at t=0 (WindowStart 0) and bucket at t=90s (WindowStart 60s).
	store.Add(0, "gpt-4o", 10, 1, 2, 100)
	store.Add(int64(90*1_000_000_000), "gpt-4o", 20, 2, 4, 200)

	// Evict everything with WindowStart < 60s  → only the t=0 bucket.
	evicted := store.Evict(int64(60 * 1_000_000_000))
	if len(evicted) != 1 {
		t.Fatalf("want 1 evicted bucket, got %d", len(evicted))
	}

	remaining := store.GetAllBuckets()
	if len(remaining) != 1 {
		t.Fatalf("want 1 remaining bucket after eviction, got %d", len(remaining))
	}
}

// ─── Writer / Reader round-trip ─────────────────────────────────────────────

// TestWriterRoundTrip is the end-to-end correctness gate: flush a store to
// disk, reload it, and verify that every bucket key and value is identical.
func TestWriterRoundTrip(t *testing.T) {
	dir := t.TempDir()

	// Populate a store with two models in the same 1m bucket.
	store := NewStore(WindowSizeMinute)
	store.Add(int64(90*1_000_000_000), "gpt-4o", 100, 10, 20, 500)
	store.Add(int64(90*1_000_000_000), "claude-3", 200, 30, 40, 600)
	// Also add to a second bucket to exercise min/max WindowStart in the header.
	store.Add(int64(200*1_000_000_000), "gpt-4o", 50, 5, 10, 300)

	original := store.GetAllBuckets()

	w := NewWriter()
	for key, val := range original {
		w.Add(AggregatedMetrics{BucketKey: key, Value: *val})
	}

	if err := w.Flush(dir, WindowMinute, WindowSizeMinute); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	loaded, err := ReadSnapshot(RollupPath(dir, WindowMinute), WindowSizeMinute)
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}

	got := loaded.GetAllBuckets()
	if len(got) != len(original) {
		t.Fatalf("bucket count mismatch: want %d, got %d", len(original), len(got))
	}
	for key, want := range original {
		v, ok := got[key]
		if !ok {
			t.Fatalf("missing bucket %+v after reload", key)
		}
		if *v != *want {
			t.Fatalf("bucket %+v: want %+v, got %+v", key, *want, *v)
		}
	}
}

// TestWriterWrongWindowSizeRejected verifies that ReadSnapshot refuses to load
// a file whose stored WindowSize doesn't match the requested one.
func TestWriterWrongWindowSizeRejected(t *testing.T) {
	dir := t.TempDir()

	w := NewWriter()
	w.Add(AggregatedMetrics{
		BucketKey: BucketKey{WindowStart: 0, Model: "gpt-4o"},
		Value:     Value{Count: 1, MinLatencyMs: 100, MaxLatencyMs: 100},
	})
	if err := w.Flush(dir, WindowMinute, WindowSizeMinute); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Try loading with the wrong window size (1h instead of 1m).
	if _, err := ReadSnapshot(RollupPath(dir, WindowMinute), WindowSizeHour); err == nil {
		t.Fatal("want error when loading with mismatched windowSize, got nil")
	}
}

// TestWriterEmptyFlushErrors verifies that Flush on an empty Writer returns an
// error and leaves no orphan file on disk.
func TestWriterEmptyFlushErrors(t *testing.T) {
	dir := t.TempDir()
	w := NewWriter()

	if err := w.Flush(dir, WindowMinute, WindowSizeMinute); err == nil {
		t.Fatal("want error flushing empty writer, got nil")
	}
	if _, err := os.Stat(RollupPath(dir, WindowMinute)); !os.IsNotExist(err) {
		t.Fatal("want no rollup file after failed flush, but file exists")
	}
}

func TestLiveSnapshotPositionAndRetention(t *testing.T) {
	dir := t.TempDir()
	m := NewRollupManager()
	if loaded, err := m.OpenSnapshot(dir, wal.Position{}); err != nil || loaded {
		t.Fatalf("open empty snapshot: loaded=%v err=%v", loaded, err)
	}
	a := wal.SpanPayload{Timestamp: 65e9, Model: "m", LatencyMs: 5}
	m.Apply("a", a, wal.Position{Segment: 1, EndOffset: 10})
	m.Evict(45e9) // A's minute is retained, its coarser windows have expired.
	if err := m.FlushSnapshot(); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	m = NewRollupManager()
	if loaded, err := m.OpenSnapshot(dir, wal.Position{Segment: 1, EndOffset: 10}); err != nil || !loaded {
		t.Fatalf("reopen: loaded=%v err=%v", loaded, err)
	}
	defer m.Close()
	m.Evict(45e9)
	m.Evict(0) // An earlier snapshot can acquire the lock second.
	m.Apply("a", wal.SpanPayload{Deleted: true}, wal.Position{Segment: 1, EndOffset: 10})
	if len(m.Minute.GetAllBuckets()) != 1 {
		t.Fatal("replayed a record covered by the watermark")
	}
	b := wal.SpanPayload{Timestamp: 125e9, Model: "m", LatencyMs: 7}
	m.Apply("b", b, wal.Position{Segment: 1, EndOffset: 20})
	if len(m.FiveMin.GetAllBuckets()) != 0 {
		t.Fatal("revived an expired 5m bucket")
	}
	m.Apply("a", wal.SpanPayload{Deleted: true}, wal.Position{Segment: 2, EndOffset: 1})
	if len(m.Minute.GetAllBuckets()) != 1 {
		t.Fatal("a delete in the next segment should leave only b")
	}
	m.Evict(130e9)
	if len(m.live) != 0 {
		t.Fatal("retained expired contributions")
	}
}
