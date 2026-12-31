package engine

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GuhaneshT/WispTraceDB/internal/wal"
)

// Rollup state records the WAL position it covers and skips anything at or below
// it, so it is exact only if spans are applied in WAL order. This drives many
// concurrent writers at a few shared keys (inserts, updates with different
// metrics, and deletes) while flushes run, then requires the rollups to equal
// exactly what the live spans imply, both live and after a crash and recovery.
func TestRollupsStayExactUnderConcurrentSameKeyWritesAndCrash(t *testing.T) {
	cfg := testConfig(t)
	cfg.SegmentFlushThreshold = 7
	wt, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}

	keys := []string{"k0", "k1", "k2", "k3", "k4"}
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
			r := rand.New(rand.NewSource(int64(g) + 11))
			for i := 0; i < 100; i++ {
				k := keys[r.Intn(len(keys))]
				var err error
				if r.Intn(4) == 0 {
					err = wt.DeleteSpan("t-roll", k)
				} else {
					n := atomic.AddInt32(&ctr, 1)
					s := testSpan("t-roll", k, 100+int64(n%3)*int64(time.Minute))
					s.TokensIn = n
					s.TokensOut = n % 7
					s.LatencyMs = int64(5 + n%40)
					s.Cost = float64(n%9) / 1000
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

	liveSpans := func(w *WispTrace) []wal.SpanPayload {
		var out []wal.SpanPayload
		for _, k := range keys {
			s, found, err := w.GetSpan("t-roll", k)
			if err != nil {
				t.Fatalf("GetSpan(%s): %v", k, err)
			}
			if found {
				out = append(out, s)
			}
		}
		return out
	}

	live := liveSpans(wt)
	checkRollups(t, wt, live...)

	if err := wt.CloseWithoutFlush(); err != nil {
		t.Fatal(err)
	}
	wt2, err := CreateWispTraceWithConfig(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer wt2.Close()
	recovered := liveSpans(wt2)
	if len(recovered) != len(live) {
		t.Fatalf("recovered %d live spans, live had %d", len(recovered), len(live))
	}
	checkRollups(t, wt2, recovered...)
}
