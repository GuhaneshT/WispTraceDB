package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GuhaneshT/WispTraceDB/internal/pebble"
	"github.com/GuhaneshT/WispTraceDB/internal/rollup"
	"github.com/GuhaneshT/WispTraceDB/internal/segment"
	"github.com/GuhaneshT/WispTraceDB/internal/wal"
)

func openRollupDB(t *testing.T, cfg WispTraceConfig) *WispTrace {
	t.Helper()
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return wt
}

// Check every field, including both latency extrema and the absence of empty buckets.
func checkRollups(t *testing.T, wt *WispTrace, spans ...wal.SpanPayload) {
	t.Helper()
	want := rollup.NewRollupManager()
	for _, s := range spans {
		want.Add(s.Timestamp, s.Model, rollup.ScaleCost(s.Cost), int64(s.TokensIn), int64(s.TokensOut), s.LatencyMs)
	}
	for _, window := range []string{"1m", "5m", "1h", "1d"} {
		got, err := wt.QueryAggregations(window, 0, 1<<62)
		if err != nil {
			t.Fatal(err)
		}
		expected, err := want.GetBucketInRange(window, 0, 1<<62)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(expected) {
			t.Fatalf("%s: got %d buckets, want %d", window, len(got), len(expected))
		}
		for k, v := range expected {
			if got[k] == nil || *got[k] != *v {
				t.Fatalf("%s %+v: got %+v, want %+v", window, k, got[k], v)
			}
		}
	}
}

func TestRollupRetryAndReplacement(t *testing.T) {
	cfg := testConfig(t)
	wt := openRollupDB(t, cfg)
	defer wt.Close()
	a := testSpan("first", "same", 100)
	b := testSpan("second", "same", 100)
	b.LatencyMs = 90
	insertAndFlush(t, wt, a, a, b)
	checkRollups(t, wt, a, b)
	insertAndFlush(t, wt, a)
	checkRollups(t, wt, a, b)

	a.LatencyMs, a.Cost, a.TokensIn, a.TokensOut = 110, 0.0034, 27, 3
	insertAndFlush(t, wt, a)
	checkRollups(t, wt, a, b)
	a.Model = "other"
	a.Timestamp += int64(24 * time.Hour)
	insertAndFlush(t, wt, a)
	checkRollups(t, wt, a, b)
}

func TestRollupCrashAcrossSnapshot(t *testing.T) {
	for _, snapshot := range []bool{false, true} {
		cfg := testConfig(t)
		cfg.SegmentFlushThreshold = 100
		wt := openRollupDB(t, cfg)
		a, b := testSpan("t", "a", 100), testSpan("t", "b", 100)
		if err := wt.InsertSpan(a); err != nil {
			t.Fatal(err)
		}
		wt.WaitForIngest()
		if snapshot {
			if err := wt.flushRollups(); err != nil {
				t.Fatal(err)
			}
		}
		// Same WAL segment, past the snapshot.
		if err := wt.InsertSpan(b); err != nil {
			t.Fatal(err)
		}
		wt.WaitForIngest()
		if err := wt.CloseWithoutFlush(); err != nil {
			t.Fatal(err)
		}

		wt = openRollupDB(t, cfg)
		checkRollups(t, wt, a, b)
		for _, s := range []wal.SpanPayload{a, b} {
			if _, ok, err := wt.GetSpan(s.TraceID, s.SpanID); err != nil || !ok {
				t.Fatalf("raw replay of %s: found=%v err=%v", s.SpanID, ok, err)
			}
		}
		if err := wt.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRollupDeleteAndReinsert(t *testing.T) {
	cfg := testConfig(t)
	wt := openRollupDB(t, cfg)
	s := testSpan("t", "s", 100)
	insertAndFlush(t, wt, s)
	for i := 0; i < 2; i++ {
		if err := wt.DeleteSpan(s.TraceID, s.SpanID); err != nil {
			t.Fatal(err)
		}
		wt.WaitForIngest()
		checkRollups(t, wt)
	}
	if err := wt.Close(); err != nil {
		t.Fatal(err)
	}
	wt = openRollupDB(t, cfg)
	checkRollups(t, wt)
	if err := wt.InsertSpan(s); err != nil {
		t.Fatal(err)
	}
	wt.WaitForIngest()
	checkRollups(t, wt, s)
	if err := wt.flushRollups(); err != nil {
		t.Fatal(err)
	}
	if err := wt.CloseWithoutFlush(); err != nil {
		t.Fatal(err)
	}
	wt = openRollupDB(t, cfg)
	defer wt.Close()
	checkRollups(t, wt, s)
}

// Crash just after the index commit, before the corresponding rollup snapshot.
// During migration an intact WAL record can also repair an unreadable row.
func TestRollupRecoveryWithIndexAhead(t *testing.T) {
	for _, mode := range []string{"indexed", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testConfig(t)
			wt := openRollupDB(t, cfg)
			a, b := testSpan("t", "a", 100), testSpan("t", "b", 101)
			insertAndFlush(t, wt, a)
			if _, err := wt.appendTracked(b); err != nil {
				t.Fatal(err)
			}
			writer := segment.NewWriter()
			writer.Add(b)
			result, err := writer.Flush(cfg.SegmentDir, wt.nextSegmentID)
			if err != nil {
				t.Fatal(err)
			}
			key := segment.CompositeKey(b.TraceID, b.SpanID)
			loc := pebble.SpanLocation{SegmentID: result.SegmentID, Offset: result.Offsets[key]}
			if err := wt.index.PutSpan([]byte(key), loc); err != nil {
				t.Fatal(err)
			}
			if err := wt.CloseWithoutFlush(); err != nil {
				t.Fatal(err)
			}

			if mode == "legacy" {
				if err := os.Rename(filepath.Join(cfg.SegmentDir, "rollup_live_v2"), filepath.Join(cfg.SegmentDir, "saved")); err != nil {
					t.Fatal(err)
				}
				if err := os.Truncate(segment.SegmentPath(cfg.SegmentDir, loc.SegmentID), int64(loc.Offset)); err != nil {
					t.Fatal(err)
				}
			}
			wt = openRollupDB(t, cfg)
			defer wt.Close()
			checkRollups(t, wt, a, b)
			got, found, err := wt.GetSpan("t", "b")
			if err != nil || !found || !spansEqual(got, b) {
				t.Fatalf("b after recovery: %+v, found=%v err=%v", got, found, err)
			}
		})
	}
}

func TestRollupRejectsSnapshotAheadOfWAL(t *testing.T) {
	for _, count := range []int64{1, 2} {
		cfg := testConfig(t)
		wt := openRollupDB(t, cfg)
		for i := range count {
			insertAndFlush(t, wt, testSpan("trace", "span", 10+i))
		}
		if err := wt.Close(); err != nil {
			t.Fatal(err)
		}

		// Omitting the empty active segment resets the WAL offset (one
		// flush) or segment number (two). New writes would look replayed.
		cfg.WALPath = filepath.Join(t.TempDir(), "wal.log")
		reopened, err := CreateWispTraceWithConfig(cfg)
		if err == nil {
			reopened.Close()
			t.Fatalf("accepted a WAL behind the snapshot after %d flushes", count)
		}
		if !strings.Contains(err.Error(), "ahead of WAL tail") {
			t.Fatal(err)
		}
	}
}
