package rollup

import (
	"encoding/binary"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	"github.com/GuhaneshT/WispTraceDB/internal/wal"
	"github.com/cockroachdb/pebble"
)

// Retain only the fields needed to reverse a live span, never payloads.
type contribution struct {
	Timestamp           int64
	Model               string
	Cost                float64
	TokensIn, TokensOut int32
	LatencyMs           int64
}

func metrics(s wal.SpanPayload) contribution {
	return contribution{s.Timestamp, s.Model, s.Cost, s.TokensIn, s.TokensOut, s.LatencyMs}
}

type liveSnapshot struct {
	mu       sync.Mutex
	db       *pebble.DB
	cutoff   int64
	position wal.Position
	live     map[string]contribution
	dirty    map[string]struct{}
}

func newLiveSnapshot() liveSnapshot {
	return liveSnapshot{live: make(map[string]contribution), dirty: make(map[string]struct{})}
}

// OpenSnapshot restores a single consistent set for all four windows. The
// empty key is reserved for the WAL position, even in an empty snapshot.
// Span keys always include the composite key separator.
func (m *RollupManager) OpenSnapshot(dir string, tail wal.Position) (bool, error) {
	db, err := pebble.Open(filepath.Join(dir, "rollup_live_v2"), &pebble.Options{})
	if err != nil {
		return false, err
	}
	m.db = db
	it, err := db.NewIter(nil)
	if err != nil {
		return false, err
	}
	defer it.Close()
	if !it.First() {
		return false, it.Error()
	}
	if len(it.Key()) != 0 || len(it.Value()) != 16 {
		return false, fmt.Errorf("invalid rollup WAL position")
	}
	m.position = wal.Position{Segment: binary.LittleEndian.Uint64(it.Value()), EndOffset: binary.LittleEndian.Uint64(it.Value()[8:])}
	if m.position.After(tail) {
		return false, fmt.Errorf("rollup position %+v is ahead of WAL tail %+v", m.position, tail)
	}
	for it.Next() {
		s, err := wal.DecodeSpanPayload(it.Value())
		if err != nil {
			return false, fmt.Errorf("decode rollup contribution: %w", err)
		}
		m.add(string(it.Key()), metrics(s))
	}
	return true, it.Error()
}

func (m *RollupManager) add(key string, v contribution) {
	// Model may be a short slice of a much larger input line.
	v.Model = strings.Clone(v.Model)
	m.live[key] = v
	m.Add(v.Timestamp, v.Model, ScaleCost(v.Cost), int64(v.TokensIn), int64(v.TokensOut), v.LatencyMs)
}

// Apply advances the snapshot even for an exact retry. A zero position
// seeds live entries when upgrading a database with bucket-only snapshots.
func (m *RollupManager) Apply(key string, s wal.SpanPayload, pos wal.Position) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pos != (wal.Position{}) && !pos.After(m.position) {
		return
	}
	m.position = pos
	v := metrics(s)
	// An overwrite outside retention still removes the previous value.
	deleted := s.Deleted || v.Timestamp/WindowSizeMinute*WindowSizeMinute < m.cutoff
	if old, ok := m.live[key]; ok {
		if !deleted && old == v {
			return
		}
		for _, store := range []*Store{m.Minute, m.FiveMin, m.Hour, m.Day} {
			store.remove(old)
		}
		delete(m.live, key)
	} else if deleted {
		return
	}
	if !deleted {
		m.add(key, v)
	}
	m.dirty[key] = struct{}{}
}

func (m *RollupManager) Evict(cutoff int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Concurrent snapshot calls can acquire the lock out of timestamp order.
	if cutoff <= m.cutoff {
		return
	}
	m.cutoff = cutoff
	if len(m.Minute.Evict(cutoff)) > 0 {
		// The minute bucket expires last. Drop its contributions as well.
		for k, v := range m.live {
			if v.Timestamp/WindowSizeMinute*WindowSizeMinute < cutoff {
				delete(m.live, k)
				m.dirty[k] = struct{}{}
			}
		}
	}
	m.FiveMin.Evict(cutoff)
	m.Hour.Evict(cutoff)
	m.Day.Evict(cutoff)
}

// FlushSnapshot persists only changed keys and the exact WAL prefix they
// cover. Keep the changes for the next attempt if the synced batch fails.
func (m *RollupManager) FlushSnapshot() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.db.NewBatch()
	defer b.Close()
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:], m.position.Segment)
	binary.LittleEndian.PutUint64(buf[8:], m.position.EndOffset)
	if err := b.Set(nil, buf[:], nil); err != nil {
		return err
	}
	for k := range m.dirty {
		var err error
		if v, ok := m.live[k]; ok {
			data := wal.EncodeSpanPayload(wal.SpanPayload{Timestamp: v.Timestamp, Model: v.Model, Cost: v.Cost, TokensIn: v.TokensIn, TokensOut: v.TokensOut, LatencyMs: v.LatencyMs})
			err = b.Set([]byte(k), data, nil)
		} else {
			err = b.Delete([]byte(k), nil)
		}
		if err != nil {
			return err
		}
	}
	if err := b.Commit(pebble.Sync); err != nil {
		return err
	}
	clear(m.dirty)
	return nil
}

func (m *RollupManager) Close() error {
	if m.db == nil {
		return nil
	}
	return m.db.Close()
}
