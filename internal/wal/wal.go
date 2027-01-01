package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	// ErrWALBroken is returned (wrapped, with the original cause) by every
	// operation on a WAL that hit a write or fsync failure. A failed fsync does
	// not prove the data is absent from disk and retrying it can silently lose
	// dirty pages, so the WAL never recovers in-process: restart and Replay.
	// Use errors.Is(err, ErrWALBroken).
	ErrWALBroken = errors.New("wal broken: restart required")

	// ErrRecordTooLarge is returned before anything is written when a record
	// could not be replayed (a string field past the uint16 length prefix, or a
	// payload past maxRecordSize). Rejecting it at append time keeps an
	// acknowledged record from making the WAL unreadable.
	ErrRecordTooLarge = errors.New("wal record too large")

	// ErrWALGap is returned by Replay when a segment is missing above the
	// reclamation watermark. That is not proof of a clean reclamation (a power
	// failure can lose a segment's directory entry while it held acknowledged
	// records), so the WAL fails closed instead of guessing.
	ErrWALGap = errors.New("wal segment missing")

	errWALClosed = errors.New("wal is closed")
)

// GroupCommitConfig tunes how concurrent appenders share fsyncs.
//
// MaxRecords / MaxBytes / MaxDelay only matter when MaxDelay > 0. With the
// default (MaxDelay == 0) the leader syncs immediately, so a lone writer pays
// no added latency and batching happens naturally behind an in-flight fsync.
// With MaxDelay > 0 the leader lingers up to MaxDelay, but starts early once
// MaxRecords or MaxBytes unsynced records have accumulated. They are
// early-start triggers, not hard caps: fsync cannot cover "only the first N".
//
// MaxOutstandingRecords / MaxOutstandingBytes are admission control: an
// appender blocks before writing while that many records (or bytes) are
// written but not yet durable. They bound how many writers and how much
// buffered data can pile up behind one slow fsync.
type GroupCommitConfig struct {
	MaxRecords            int
	MaxBytes              int
	MaxDelay              time.Duration
	MaxOutstandingRecords int
	MaxOutstandingBytes   int
}

// DefaultGroupCommitConfig returns the starting values used for benchmarking.
// They are not validated production defaults.
func DefaultGroupCommitConfig() GroupCommitConfig {
	return GroupCommitConfig{
		MaxRecords:            64,
		MaxBytes:              256 << 10,
		MaxDelay:              0,
		MaxOutstandingRecords: 4096,
		MaxOutstandingBytes:   64 << 20,
	}
}

func (c GroupCommitConfig) normalized() GroupCommitConfig {
	d := DefaultGroupCommitConfig()
	if c.MaxRecords <= 0 {
		c.MaxRecords = d.MaxRecords
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = d.MaxBytes
	}
	if c.MaxDelay < 0 {
		c.MaxDelay = 0
	}
	if c.MaxOutstandingRecords <= 0 {
		c.MaxOutstandingRecords = d.MaxOutstandingRecords
	}
	if c.MaxOutstandingBytes <= 0 {
		c.MaxOutstandingBytes = d.MaxOutstandingBytes
	}
	// Admission must never be tighter than the batch triggers, or a lingering
	// leader could wait for records that admission refuses to let in.
	if c.MaxOutstandingRecords < c.MaxRecords {
		c.MaxOutstandingRecords = c.MaxRecords
	}
	if c.MaxOutstandingBytes < c.MaxBytes {
		c.MaxOutstandingBytes = c.MaxBytes
	}
	return c
}

// walFile is the slice of *os.File the WAL uses; tests substitute a fake whose
// Sync can be blocked, counted and failed.
type walFile interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// opener opens (creating if needed) a segment file for appending and reports
// its current size.
type opener func(path string) (walFile, uint64, error)

func osOpener(path string) (walFile, uint64, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, 0, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, 0, err
	}
	return file, uint64(info.Size()), nil
}

type WALMetadata struct {
	Version uint8
}

const CurrentWALVersion uint8 = 1

type SpanPayload struct {
	TraceID      string  // Distributed trace ID
	SpanID       string  // Unique span identifier
	ParentSpanID string  // Parent span identifier; "" means root span — same convention OTel uses, not a separate null encoding on the wire
	Timestamp    int64   // When the span was created
	AgentID      string  // Agent that processed this span
	Model        string  // Model name/identifier
	ToolName     string  // Tool invoked (if any)
	Team         string  // Team identifier
	Status       string  // Span status (success, error, etc.)
	TokensIn     int32   // Input tokens consumed
	TokensOut    int32   // Output tokens generated
	Cost         float64 // Estimated cost of the span
	LatencyMs    int64   // Duration in milliseconds
	Payload      []byte  // Raw span data/metadata
	Deleted      bool    // Whether this span has been marked deleted
}

// Position is the end of a complete, synced record. It is derived from the
// segment and byte count, so the on-disk WAL format is unchanged.
type Position struct {
	Segment, EndOffset uint64
}

func (p Position) After(other Position) bool {
	return p.Segment > other.Segment || (p.Segment == other.Segment && p.EndOffset > other.EndOffset)
}

type WALRecord struct {
	Position Position // populated by Replay
	Metadata WALMetadata
	Span     SpanPayload
}

const (
	DefaultMaxSegmentSize  uint64 = 4 * 1024 * 1024
	recordHeaderSize              = 9
	maxRecordSize          uint64 = 64 << 20
	fixedPayloadHeaderSize        = 8 + 4 + 4 + 8 + 8 + 1
	strLenSize                    = 2 // uint16 prefix for each string field
	blobLenSize                   = 4 // uint32 prefix for the Payload blob

)

func stringFields(span *SpanPayload) [8]*string {
	return [8]*string{
		&span.TraceID,
		&span.SpanID,
		&span.ParentSpanID,
		&span.AgentID,
		&span.Model,
		&span.ToolName,
		&span.Team,
		&span.Status,
	}
}

// payloadEncodedSize returns the exact on-disk size of record.
func payloadEncodedSize(record WALRecord) int {
	size := fixedPayloadHeaderSize
	for _, f := range stringFields(&record.Span) {
		size += strLenSize + len(*f)
	}
	size += blobLenSize + len(record.Span.Payload)
	return size
}

//helpers

func putString(dst []byte, s string) int {
	binary.LittleEndian.PutUint16(dst[0:strLenSize], uint16(len(s)))
	copy(dst[strLenSize:], s)
	return strLenSize + len(s)
}

func getString(data []byte) (string, int, error) {
	if len(data) < strLenSize {
		return "", 0, fmt.Errorf("wal payload truncated: want %d bytes for string length, have %d", strLenSize, len(data))
	}
	strLen := int(binary.LittleEndian.Uint16(data[0:strLenSize]))
	end := strLenSize + strLen
	if end > len(data) {
		return "", 0, fmt.Errorf("wal payload truncated: want %d string bytes, have %d", strLen, len(data)-strLenSize)
	}
	s := string(append([]byte(nil), data[strLenSize:end]...)) // copy, don't pin read buffer
	return s, end, nil
}

// encode the wal record payload
func encodePayload(dst []byte, record WALRecord) {
	span := record.Span
	binary.LittleEndian.PutUint64(dst[0:8], uint64(span.Timestamp))
	binary.LittleEndian.PutUint32(dst[8:12], uint32(span.TokensIn))
	binary.LittleEndian.PutUint32(dst[12:16], uint32(span.TokensOut))
	binary.LittleEndian.PutUint64(dst[16:24], math.Float64bits(span.Cost))
	binary.LittleEndian.PutUint64(dst[24:32], uint64(span.LatencyMs))
	if span.Deleted {
		dst[32] = 1
	} else {
		dst[32] = 0
	}

	off := fixedPayloadHeaderSize
	for _, f := range stringFields(&span) {
		off += putString(dst[off:], *f)
	}

	binary.LittleEndian.PutUint32(dst[off:off+blobLenSize], uint32(len(span.Payload)))
	off += blobLenSize
	copy(dst[off:], span.Payload)
}

// serializePayload is a non-hot-path convenience wrapper around encodePayload
// for callers (tests, legacy-format fixtures) that just want an owned
// payload slice. AppendRecord bypasses this and encodes straight into a
// pooled record buffer instead, since it's the path allocation profiling
// flagged.
func serializePayload(record WALRecord) ([]byte, error) {
	buf := make([]byte, payloadEncodedSize(record))
	encodePayload(buf, record)
	return buf, nil
}

// EncodeSpanPayload serializes a span using the same field layout as a WAL record.

func EncodeSpanPayload(span SpanPayload) []byte {
	record := WALRecord{Span: span}
	buf := make([]byte, payloadEncodedSize(record))
	encodePayload(buf, record)
	return buf
}

// DecodeSpanPayload is the inverse of EncodeSpanPayload.
func DecodeSpanPayload(data []byte) (SpanPayload, error) {
	record, err := deserializePayload(data)
	if err != nil {
		return SpanPayload{}, err
	}
	return record.Span, nil
}

// rebuilds a SpanPayload that was encoded.
func deserializePayload(data []byte) (WALRecord, error) {
	if len(data) < fixedPayloadHeaderSize {
		return WALRecord{}, fmt.Errorf("wal payload too short: %d bytes, want at least %d", len(data), fixedPayloadHeaderSize)
	}

	var span SpanPayload
	span.Timestamp = int64(binary.LittleEndian.Uint64(data[0:8]))
	span.TokensIn = int32(binary.LittleEndian.Uint32(data[8:12]))
	span.TokensOut = int32(binary.LittleEndian.Uint32(data[12:16]))
	span.Cost = math.Float64frombits(binary.LittleEndian.Uint64(data[16:24]))
	span.LatencyMs = int64(binary.LittleEndian.Uint64(data[24:32]))
	span.Deleted = data[32] != 0

	off := fixedPayloadHeaderSize
	for _, f := range stringFields(&span) {
		s, n, err := getString(data[off:])
		if err != nil {
			return WALRecord{}, err
		}
		*f = s
		off += n
	}

	if len(data)-off < blobLenSize {
		return WALRecord{}, fmt.Errorf("wal payload truncated: want %d bytes for blob length, have %d", blobLenSize, len(data)-off)
	}
	blobLen := binary.LittleEndian.Uint32(data[off : off+blobLenSize])
	off += blobLenSize
	blobEnd := off + int(blobLen)
	if blobEnd > len(data) {
		return WALRecord{}, fmt.Errorf("wal payload truncated: want %d blob bytes, have %d", blobLen, len(data)-off)
	}
	payload := make([]byte, blobLen)
	copy(payload, data[off:blobEnd])
	span.Payload = payload

	return WALRecord{Span: span}, nil
}

func putRecordHeader(buf []byte, version uint8, payload []byte) {
	buf[0] = version
	binary.LittleEndian.PutUint32(buf[1:5], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(buf[5:9], uint32(len(payload)))
}

// WAL is a segmented write-ahead log. Records are appended to the active
// segment; once a segment exceeds maxSegmentSize, or the engine explicitly
// seals it via Rotate, a new segment is started. Segments are named after the
// base path with a generation suffix: wal.log -> wal_000001.log.
//
// Durability is group-committed. Every append takes a ticket under mu, writes,
// and then waits until durableTicket >= its ticket. The first waiter that finds
// no fsync running becomes the leader: it captures the active file and
// writtenTicket under mu, drops mu, fsyncs, and publishes. Everything written
// before the capture shares that one fsync.
//
// Invariants (the safety argument; keep them true):
//
//	I1  An append returns success only if durableTicket >= its ticket, i.e. a
//	    completed fsync of the file holding its record started after the record
//	    was written.
//	I3  A leader syncs the file handle that held the batch, captured under mu.
//	    Nothing closes or replaces that handle while syncInProgress (see I4).
//	I4  Rotation, Close, Reset and Replay are "exclusive": they wait (releasing
//	    mu) for the in-flight fsync, then fsync any remainder under mu, publish
//	    durableTicket, and only then touch the file. So unsynced records only
//	    ever live in the active segment and durableTicket is a contiguous
//	    prefix: every ticket <= durableTicket is confirmed durable.
//	I5  After any write or fsync error the WAL is broken: it acks nothing it
//	    has not confirmed, accepts no append, refuses rotation and reclamation
//	    (so a possibly partial tail is never sealed into a non-final segment and
//	    the affected files are preserved), and wakes every waiter.
//
// Lock order: mu is the innermost lock the engine may hold *around* the
// onWritten callback; the callback may take the engine's walPendingMu, so
// nothing may call back into the WAL while holding walPendingMu.
type WAL struct {
	mu             sync.Mutex
	cond           *sync.Cond // on mu
	dir            string
	prefix         string
	ext            string
	maxSegmentSize uint64
	segmentID      uint64
	size           uint64
	file           walFile
	open           opener
	remove         func(path string) error // os.Remove; replaceable so tests can fail a deletion
	syncDirFn      func(dir string) error  // syncDir; replaceable so tests can observe ordering
	cfg            GroupCommitConfig

	writtenTicket  uint64
	durableTicket  uint64
	writtenBytes   uint64
	durableBytes   uint64
	syncInProgress bool
	lingering      bool
	// lifecyclePending counts exclusive operations waiting for, or running
	// after, an in-flight fsync. While it is non-zero no new leader starts, so a
	// steady stream of appenders cannot starve rotation or Close.
	lifecyclePending int

	closing  bool
	broken   bool
	fatalErr error

	tailRepairedBytes int64
}

func CreateWAL(path string) (*WAL, error) {
	return CreateWALWithSegmentSize(path, DefaultMaxSegmentSize)
}

func CreateWALWithSegmentSize(path string, maxSegmentSize uint64) (*WAL, error) {
	return CreateWALWithOptions(path, maxSegmentSize, DefaultGroupCommitConfig())
}

// CreateWALWithOptions is CreateWALWithSegmentSize plus group-commit tuning.
func CreateWALWithOptions(path string, maxSegmentSize uint64, cfg GroupCommitConfig) (*WAL, error) {
	return createWAL(path, maxSegmentSize, cfg, osOpener)
}

func createWAL(path string, maxSegmentSize uint64, cfg GroupCommitConfig, open opener) (*WAL, error) {
	if maxSegmentSize == 0 {
		maxSegmentSize = DefaultMaxSegmentSize
	}
	ext := filepath.Ext(path)
	w := &WAL{
		dir:            filepath.Dir(path),
		prefix:         strings.TrimSuffix(filepath.Base(path), ext),
		ext:            ext,
		maxSegmentSize: maxSegmentSize,
		open:           open,
		remove:         os.Remove,
		syncDirFn:      syncDir,
		cfg:            cfg.normalized(),
	}
	w.cond = sync.NewCond(&w.mu)

	ids, err := w.listSegmentIDs()
	if err != nil {
		return nil, err
	}

	// A pre-segmentation WAL is a single file sitting at the base path. Adopt
	// it as segment 1 rather than silently ignoring the records it holds.
	if len(ids) == 0 {
		if info, statErr := os.Stat(path); statErr == nil && !info.IsDir() {
			if err := os.Rename(path, w.segmentPath(1)); err != nil {
				return nil, fmt.Errorf("migrate legacy wal %s: %w", path, err)
			}
			if err := syncDir(w.dir); err != nil {
				return nil, fmt.Errorf("sync wal dir after legacy adoption: %w", err)
			}
			ids = []uint64{1}
		}
	}

	// Segments at or below the reclamation watermark are stale: Replay ignores
	// them. Never adopt one as the active segment, or every write acknowledged
	// into it would be dropped by the next recovery. If nothing above the
	// watermark survives, refuse to open rather than start a fresh log.
	mark, err := w.readWatermark()
	if err != nil {
		return nil, err
	}
	if mark > 0 && (len(ids) == 0 || ids[len(ids)-1] <= mark) {
		return nil, fmt.Errorf("%w: no segment above the reclamation watermark %d survives (on disk: %v); refusing to open a log whose writes replay would ignore",
			ErrWALGap, mark, ids)
	}

	next := uint64(1)
	if len(ids) > 0 {
		next = ids[len(ids)-1]
		// A crash mid-append can leave an incomplete record at the end of the
		// final segment. Replay tolerates it, but appending after it would
		// shift the framing of every later record, so cut it off first.
		repaired, err := repairTornTailSync(w.segmentPath(next), w.syncDirFn)
		if err != nil {
			return nil, fmt.Errorf("repair wal tail: %w", err)
		}
		w.tailRepairedBytes = repaired
	}
	if err := w.openSegment(next); err != nil {
		return nil, err
	}
	return w, nil
}

// Err returns nil while the WAL is healthy and an error matching ErrWALBroken
// once a write or fsync failure has made it terminal. It is the observable
// signal for "restart required".
func (w *WAL) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.broken {
		return w.fatalErr
	}
	return nil
}

// TailRepairedBytes reports how many bytes of an incomplete final record were
// cut off when the WAL was opened (0 if the tail was clean). The removed bytes
// are preserved in a ".torn-<unixnano>" sidecar next to the segment.
func (w *WAL) TailRepairedBytes() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.tailRepairedBytes
}

// setBrokenLocked records the first failure and wakes everyone. Later failures
// keep the first cause.
func (w *WAL) setBrokenLocked(cause error) {
	if !w.broken {
		w.broken = true
		w.fatalErr = fmt.Errorf("%w: %v", ErrWALBroken, cause)
	}
	w.cond.Broadcast()
}

// usableLocked reports why an append or rotation cannot proceed, if it cannot.
func (w *WAL) usableLocked() error {
	if w.broken {
		return w.fatalErr
	}
	if w.closing || w.file == nil {
		return errWALClosed
	}
	return nil
}

// beginExclusiveLocked starts an exclusive section. It waits, releasing mu, for
// an in-flight fsync to finish so the file is never closed or replaced under a
// leader, and it suppresses new leaders while it waits. The caller must
// re-check state afterwards (mu was released) and must call endExclusiveLocked.
func (w *WAL) beginExclusiveLocked() {
	w.lifecyclePending++
	if w.lingering {
		w.cond.Broadcast() // end the leader's linger so it syncs now
	}
	for w.syncInProgress {
		w.cond.Wait()
	}
}

func (w *WAL) endExclusiveLocked() {
	w.lifecyclePending--
	w.cond.Broadcast()
}

// drainLocked fsyncs anything written but not yet covered and publishes it.
// Only valid inside an exclusive section (no leader is running).
func (w *WAL) drainLocked() error {
	if w.broken {
		return w.fatalErr
	}
	if w.file == nil || w.writtenTicket <= w.durableTicket {
		return nil
	}
	if err := w.file.Sync(); err != nil {
		w.setBrokenLocked(fmt.Errorf("wal fsync: %w", err))
		return w.fatalErr
	}
	w.durableTicket = w.writtenTicket
	w.durableBytes = w.writtenBytes
	w.cond.Broadcast()
	return nil
}

func (w *WAL) segmentPath(id uint64) string {
	return filepath.Join(w.dir, fmt.Sprintf("%s_%06d%s", w.prefix, id, w.ext))
}

// listSegmentIDs returns the ids of every segment on disk, ascending.
func (w *WAL) listSegmentIDs() ([]uint64, error) {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var ids []uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, w.prefix+"_") || !strings.HasSuffix(name, w.ext) {
			continue
		}
		idPart := strings.TrimSuffix(strings.TrimPrefix(name, w.prefix+"_"), w.ext)
		id, err := strconv.ParseUint(idPart, 10, 64)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func (w *WAL) openSegment(id uint64) error {
	file, size, err := w.open(w.segmentPath(id))
	if err != nil {
		return err
	}
	// fsync of the file does not make its directory entry durable on every
	// filesystem, so a record acknowledged out of a brand-new segment could
	// otherwise vanish with the file itself after a power loss.
	if err := w.syncDirFn(w.dir); err != nil {
		file.Close()
		return fmt.Errorf("sync wal dir: %w", err)
	}
	w.file = file
	w.segmentID = id
	w.size = size
	return nil
}

// validateRecord rejects a record that could not be replayed, before anything
// reaches the file.
func validateRecord(record WALRecord) error {
	for _, f := range stringFields(&record.Span) {
		if len(*f) > math.MaxUint16 {
			return fmt.Errorf("%w: string field of %d bytes exceeds %d", ErrRecordTooLarge, len(*f), math.MaxUint16)
		}
	}
	if size := uint64(payloadEncodedSize(record)); size > maxRecordSize {
		return fmt.Errorf("%w: encoded size %d exceeds %d", ErrRecordTooLarge, size, maxRecordSize)
	}
	return nil
}

func (w *WAL) outstandingTooHighLocked() bool {
	records := w.writtenTicket - w.durableTicket
	if records == 0 {
		return false // always admit into an empty pipeline
	}
	return records >= uint64(w.cfg.MaxOutstandingRecords) ||
		w.writtenBytes-w.durableBytes >= uint64(w.cfg.MaxOutstandingBytes)
}

func (w *WAL) needsRotationLocked(recordSize int) bool {
	// size > 0 keeps a single oversized record from rotating forever; it gets
	// a segment to itself instead.
	return w.size > 0 && w.size+uint64(recordSize) > w.maxSegmentSize
}

// recordBufPool holds reusable record-framing buffers (header + payload) for
// AppendRecord. AppendRecord builds this buffer before acquiring w.mu, so
// concurrent callers can be encoding at the same time; a sync.Pool gives each
// of them its own buffer to reuse without needing a lock of its own (unlike a
// single struct-held buffer, which would either race or require one).
var recordBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 256)
		return &buf
	},
}

// Append record to the active WAL segment, rotating first if it would overflow.
func (w *WAL) AppendRecord(record WALRecord) error {
	_, err := w.AppendRecordWithSeg(record)
	return err
}

// AppendRecordWithSeg appends a record and returns the id of the WAL segment
// that now holds it. The caller needs this to know which segments still contain
// records that have not yet been folded into a segment: reclamation may only
// delete segments strictly below the lowest such id, and that cannot be derived
// from the segment that happens to be active at flush time.
func (w *WAL) AppendRecordWithSeg(record WALRecord) (uint64, error) {
	pos, err := w.AppendRecordWithPosition(record)
	return pos.Segment, err
}

// AppendRecordWithPosition appends a record and returns the position of its end:
// the segment that holds it and the byte offset just past it. Both are captured
// under the same lock as the write, so the position is exact even with many
// concurrent writers. The offset is what lets rollup state say precisely which
// WAL prefix it covers.
func (w *WAL) AppendRecordWithPosition(record WALRecord) (Position, error) {
	return w.AppendRecordTracked(record, nil)
}

// AppendRecordTracked is AppendRecordWithPosition plus a hook for ownership
// bookkeeping. onWritten (if non-nil) runs exactly once, under the WAL mutex,
// right after the record is successfully written to the segment it reports and
// BEFORE the caller waits for the covering fsync. So a record is registered by
// the time it can be acknowledged, and a concurrent reclaim that consults the
// registrations can never miss an acknowledged record. It is not called when
// the write fails. Because it runs under the WAL mutex it must be short,
// must not block, and must never call back into the WAL (sync.Mutex is not
// reentrant). Lock order for callers: WAL mutex, then any lock the hook takes.
//
// It returns only after an fsync that covers the record has completed (I1). An
// error means the record is NOT acknowledged, but is not proof it is absent
// from disk: after an fsync failure the record may still replay on restart.
//
// The hook receives the record's end Position. Positions are strictly increasing
// in ticket order, because the ticket and the offset are assigned together under
// the WAL mutex.
func (w *WAL) AppendRecordTracked(record WALRecord, onWritten func(Position)) (Position, error) {
	if err := validateRecord(record); err != nil {
		return Position{}, err
	}
	recordSize := recordHeaderSize + payloadEncodedSize(record)

	bufPtr := recordBufPool.Get().(*[]byte)
	// The framing buffer is only needed until Write returns. Release it then,
	// not on return, so writers parked waiting for the fsync do not pin up to
	// one record's worth of memory each.
	released := false
	release := func() {
		if !released {
			released = true
			recordBufPool.Put(bufPtr)
		}
	}
	defer release()
	buf := *bufPtr
	if cap(buf) < recordSize {
		buf = make([]byte, recordSize)
	}
	version := record.Metadata.Version
	if version == 0 {
		version = CurrentWALVersion
	}

	buf = buf[:recordSize]
	encodePayload(buf[recordHeaderSize:], record)
	putRecordHeader(buf, version, buf[recordHeaderSize:])
	*bufPtr = buf

	w.mu.Lock()
	defer w.mu.Unlock()

	// Admission, state checks and rotation. Any of these can park on the
	// condition variable (releasing mu), so every check is re-evaluated after a
	// wake-up instead of being trusted across it.
	for {
		if err := w.usableLocked(); err != nil {
			return Position{}, err
		}
		if w.outstandingTooHighLocked() {
			w.cond.Wait()
			continue
		}
		if w.needsRotationLocked(recordSize) {
			if err := w.rotateForAppendLocked(recordSize); err != nil {
				return Position{}, err
			}
			continue
		}
		break
	}

	n, err := w.file.Write(buf)
	w.size += uint64(n)
	if err == nil && n != len(buf) {
		err = io.ErrShortWrite
	}
	release()
	if err != nil {
		// A partial record in the middle of the file would corrupt every later
		// append, and other writers are queued right behind this one. Fatal.
		w.setBrokenLocked(fmt.Errorf("wal write: %w", err))
		return Position{}, w.fatalErr
	}

	w.writtenTicket++
	ticket := w.writtenTicket
	w.writtenBytes += uint64(n)
	pos := Position{Segment: w.segmentID, EndOffset: w.size}
	if onWritten != nil {
		onWritten(pos)
	}
	if w.lingering {
		w.cond.Broadcast() // a leader is waiting for more records
	}

	for {
		// Durable first: a ticket already confirmed keeps its success even if
		// a later round failed.
		if ticket <= w.durableTicket {
			return pos, nil
		}
		// A broken WAL fails an unconfirmed ticket only once no fsync is in
		// flight. While one is, this ticket may be covered by it: a concurrent
		// writer's failed write marks the WAL broken, but the leader's fsync is
		// still going to succeed or fail on its own, and a covered follower
		// must get that outcome rather than a premature error for a record that
		// is about to be confirmed durable. The leader always clears
		// syncInProgress and broadcasts when it finishes, so this cannot hang.
		if w.broken {
			if !w.syncInProgress {
				return Position{}, w.fatalErr
			}
			w.cond.Wait()
			continue
		}
		if !w.syncInProgress && w.lifecyclePending == 0 {
			w.leadLocked()
			continue
		}
		w.cond.Wait()
	}
}

// leadLocked runs one fsync round as the leader. mu is held on entry and on
// return, and released only around the fsync itself.
func (w *WAL) leadLocked() {
	w.syncInProgress = true
	if w.cfg.MaxDelay > 0 {
		w.lingerLocked()
	}
	if w.broken || w.file == nil {
		w.syncInProgress = false
		w.cond.Broadcast()
		return
	}

	// Capture under mu: this exact handle, and exactly the tickets written so
	// far. Anything written after this point is not claimed by this round.
	f := w.file
	target, targetBytes := w.writtenTicket, w.writtenBytes
	w.mu.Unlock()
	err := f.Sync()
	w.mu.Lock()

	w.syncInProgress = false
	if err != nil {
		w.setBrokenLocked(fmt.Errorf("wal fsync: %w", err))
		return
	}
	// A successful fsync of a prefix stays valid even if a concurrent writer
	// broke the WAL meanwhile: its failed write landed after this prefix.
	if target > w.durableTicket {
		w.durableTicket, w.durableBytes = target, targetBytes
	}
	w.cond.Broadcast()
}

// lingerLocked lets the leader wait for more records, up to MaxDelay, starting
// early once MaxRecords or MaxBytes unsynced records exist. Opt-in only.
func (w *WAL) lingerLocked() {
	timedOut := false
	timer := time.AfterFunc(w.cfg.MaxDelay, func() {
		w.mu.Lock()
		timedOut = true
		w.cond.Broadcast()
		w.mu.Unlock()
	})
	w.lingering = true
	for !timedOut && !w.broken && w.lifecyclePending == 0 &&
		w.writtenTicket-w.durableTicket < uint64(w.cfg.MaxRecords) &&
		w.writtenBytes-w.durableBytes < uint64(w.cfg.MaxBytes) {
		w.cond.Wait()
	}
	w.lingering = false
	timer.Stop()
}

// rotateForAppendLocked rotates because the next record would overflow the
// segment. Another writer may have rotated while we waited for an in-flight
// fsync, so the need is re-checked inside the exclusive section.
func (w *WAL) rotateForAppendLocked(recordSize int) error {
	w.beginExclusiveLocked()
	defer w.endExclusiveLocked()
	if err := w.usableLocked(); err != nil {
		return err
	}
	if !w.needsRotationLocked(recordSize) {
		return nil
	}
	_, err := w.rotateExclusiveLocked()
	return err
}

// Rotate seals the active segment and starts a new one. It returns the id of
// the segment that was sealed, which is the highest segment whose records are
// now immutable and eligible for reclamation once they reach an SSTable. It
// fails with ErrWALBroken on a broken WAL: sealing a segment that may end in a
// partial record would leave it as a non-final segment that Replay rejects.
func (w *WAL) Rotate() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usableLocked(); err != nil {
		return 0, err
	}
	w.beginExclusiveLocked()
	defer w.endExclusiveLocked()
	if err := w.usableLocked(); err != nil {
		return 0, err
	}
	return w.rotateExclusiveLocked()
}

// rotateExclusiveLocked must run inside an exclusive section. It syncs and
// publishes anything unsynced in the sealed file BEFORE closing it, so tickets
// in the sealed segment are covered and the durable watermark stays a
// contiguous prefix (I4).
func (w *WAL) rotateExclusiveLocked() (uint64, error) {
	sealed := w.segmentID
	if err := w.drainLocked(); err != nil {
		return 0, err
	}
	if err := w.file.Close(); err != nil {
		w.setBrokenLocked(fmt.Errorf("wal close sealed segment: %w", err))
		return 0, w.fatalErr
	}
	w.file = nil
	if err := w.openSegment(sealed + 1); err != nil {
		w.setBrokenLocked(fmt.Errorf("wal open segment %d: %w", sealed+1, err))
		return 0, w.fatalErr
	}
	return sealed, nil
}

// CurrentSegment returns the id of the segment currently being appended to.
func (w *WAL) CurrentSegment() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.segmentID
}

// Segments returns the ids of every segment currently on disk, ascending.
func (w *WAL) Segments() ([]uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.listSegmentIDs()
}

// RemoveSegmentsUpTo deletes every sealed segment with an id <= id. The active
// segment is never removed, so callers cannot accidentally discard the records
// that have not yet been flushed.
//
// It refuses on a broken WAL: after a write or fsync failure the files are in
// an uncertain state and must be preserved for recovery.
func (w *WAL) RemoveSegmentsUpTo(id uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.broken {
		return w.fatalErr
	}
	ids, err := w.listSegmentIDs()
	if err != nil {
		return err
	}
	// Durably declare the sweep's target redundant BEFORE unlinking anything.
	// After a crash or power loss any subset of the unlinks may have persisted;
	// the watermark is what lets Replay tell "stale leftover, ignore" (id <= W)
	// from "missing, possibly lost data" (a gap above W). Without it an
	// out-of-order unlink would leave an old record without the newer one that
	// superseded it, and nothing could tell that from a lost segment.
	var target uint64
	for _, segmentID := range ids {
		if segmentID <= id && segmentID != w.segmentID && segmentID > target {
			target = segmentID
		}
	}
	if target == 0 {
		return nil
	}
	mark, err := w.readWatermark()
	if err != nil {
		return err
	}
	if target > mark {
		if err := w.writeWatermark(target); err != nil {
			return fmt.Errorf("record reclamation watermark %d: %w", target, err)
		}
	}

	// ids ascend and the first failure stops the sweep, so in-process survivors
	// are still a suffix; the watermark already covers them either way.
	for _, segmentID := range ids {
		if segmentID > id || segmentID == w.segmentID {
			continue
		}
		if err := w.remove(w.segmentPath(segmentID)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if err := w.syncDirFn(w.dir); err != nil {
		return fmt.Errorf("sync wal dir after reclamation: %w", err)
	}
	return nil
}

const watermarkSize = 12 // id(8) + crc32(4)

func (w *WAL) watermarkPath() string {
	return filepath.Join(w.dir, w.prefix+".reclaimed")
}

// readWatermark returns the highest segment id durably declared reclaimed, or 0
// if none was ever recorded. A damaged watermark is an error, not 0: treating it
// as "nothing reclaimed" would replay stale segments.
func (w *WAL) readWatermark() (uint64, error) {
	data, err := os.ReadFile(w.watermarkPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	if len(data) != watermarkSize || crc32.ChecksumIEEE(data[:8]) != binary.LittleEndian.Uint32(data[8:]) {
		return 0, fmt.Errorf("wal reclamation watermark %s is corrupt (%d bytes)", w.watermarkPath(), len(data))
	}
	return binary.LittleEndian.Uint64(data[:8]), nil
}

// writeWatermark durably records id: temp file written and fsynced, renamed into
// place, directory synced. Only after it returns may segments <= id be unlinked.
func (w *WAL) writeWatermark(id uint64) error {
	var buf [watermarkSize]byte
	binary.LittleEndian.PutUint64(buf[:8], id)
	binary.LittleEndian.PutUint32(buf[8:], crc32.ChecksumIEEE(buf[:8]))

	tmp := w.watermarkPath() + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf[:]); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, w.watermarkPath()); err != nil {
		return err
	}
	return w.syncDirFn(w.dir)
}

// InjectFailure puts the WAL into the broken state exactly as a failed write or
// fsync would. It exists for fault-injection tests of the layers above; nothing
// in production calls it.
func (w *WAL) InjectFailure(cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.setBrokenLocked(cause)
}

// checkSegmentGap validates the segments above the reclamation watermark (ids is
// ascending and holds only ids > mark). Anything other than an unbroken run that
// starts at mark+1 means acknowledged records may be missing, so it fails closed.
//
// With a watermark set and NO segment above it that is also a gap: the active
// segment is never reclaimed (RemoveSegmentsUpTo skips it), so a healthy log
// always has at least one. Returning an empty log here would silently discard
// whatever the lost segment(s) held.
func checkSegmentGap(ids []uint64, mark uint64) error {
	for i := 1; i < len(ids); i++ {
		if ids[i] != ids[i-1]+1 {
			return fmt.Errorf("%w: segments %d..%d are missing between %d and %d (reclamation watermark %d); acknowledged records may have been lost",
				ErrWALGap, ids[i-1]+1, ids[i]-1, ids[i-1], ids[i], mark)
		}
	}
	if mark > 0 {
		if len(ids) == 0 {
			return fmt.Errorf("%w: no segment above the reclamation watermark %d survives; acknowledged records may have been lost",
				ErrWALGap, mark)
		}
		if ids[0] != mark+1 {
			return fmt.Errorf("%w: segments %d..%d are missing just above the reclamation watermark %d; acknowledged records may have been lost",
				ErrWALGap, mark+1, ids[0]-1, mark)
		}
	}
	return nil
}

// Replay reads every segment in order after a restart or crash. A partial
// append is removed before another record can be written after it.
func (w *WAL) Replay() ([]WALRecord, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Exclusive so no leader is mid-fsync while we read; drain so everything
	// written is on disk first. A broken WAL can still be read: reading is how
	// its contents are recovered.
	w.beginExclusiveLocked()
	defer w.endExclusiveLocked()
	if !w.broken {
		if err := w.drainLocked(); err != nil {
			return nil, err
		}
	}

	ids, err := w.listSegmentIDs()
	if err != nil {
		return nil, err
	}

	// The reclamation watermark is the ONLY thing that licenses ignoring a
	// segment. RemoveSegmentsUpTo durably records "every segment <= W is flushed
	// and redundant" BEFORE it unlinks anything, so a segment at or below W that
	// is still on disk (its unlink did not persist, or failed) is stale: replaying
	// it could restore an old version of a key without the newer one that
	// superseded it. It is skipped here.
	//
	// A missing segment ABOVE the watermark is different, and is not proof of
	// anything: it may be a segment whose directory entry was lost in a power
	// failure while it held acknowledged records. Discarding everything below
	// such a gap would turn one lost segment into several. So it fails closed
	// with ErrWALGap and replays nothing.
	mark, err := w.readWatermark()
	if err != nil {
		return nil, err
	}
	live := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if id > mark {
			live = append(live, id)
		}
	}
	ids = live
	if err := checkSegmentGap(ids, mark); err != nil {
		return nil, err
	}

	var records []WALRecord
	for i, id := range ids {
		// Only the final segment can hold a torn tail from a crash mid-append.
		segmentRecords, err := w.replaySegment(id, i == len(ids)-1)
		if err != nil {
			return nil, fmt.Errorf("replay wal segment %d: %w", id, err)
		}
		records = append(records, segmentRecords...)
	}
	return records, nil
}

func (w *WAL) replaySegment(id uint64, tolerateTornTail bool) ([]WALRecord, error) {
	file, err := os.Open(w.segmentPath(id))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var offset uint64
	var records []WALRecord
	for {
		header := make([]byte, recordHeaderSize)
		if _, err := io.ReadFull(reader, header); err != nil {
			if err == io.EOF {
				break
			}
			// A short header is a partial append; anything else is a real
			// read failure.
			if tolerateTornTail && errors.Is(err, io.ErrUnexpectedEOF) {
				return records, w.trimTail(id, offset)
			}
			return nil, err
		}
		version := header[0]
		checksum := binary.LittleEndian.Uint32(header[1:5])
		size := binary.LittleEndian.Uint32(header[5:9])
		if uint64(size) > maxRecordSize {
			return nil, fmt.Errorf("WAL record size %d exceeds maximum %d", size, maxRecordSize)
		}
		if version != CurrentWALVersion {
			return nil, fmt.Errorf("WAL record version %d unsupported (this build reads version %d)", version, CurrentWALVersion)
		}

		payload := make([]byte, size)
		if _, err := io.ReadFull(reader, payload); err != nil {
			if tolerateTornTail && (err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF)) {
				return records, w.trimTail(id, offset)
			}
			return nil, err
		}
		// A checksum mismatch is always corruption: every append is fsynced, so
		// a crash truncates the tail rather than rewriting a complete record.
		if crc32.ChecksumIEEE(payload) != checksum {
			return nil, fmt.Errorf("WAL checksum mismatch")
		}
		record, err := deserializePayload(payload)
		if err != nil {
			return nil, err
		}
		offset += recordHeaderSize + uint64(size)
		record.Metadata.Version = version
		record.Position = Position{Segment: id, EndOffset: offset}
		records = append(records, record)
	}
	return records, nil
}

// trimTail cuts an incomplete final record out of the ACTIVE segment so the next
// append cannot land after it and shift the framing of every later record. A
// no-op recovery can leave the active segment open for appends, so this must
// also run from Replay, not only at open.
//
// Normally createWAL has already repaired a torn tail before the segment was
// opened and there is nothing to cut. This is the fallback for a tail that open
// classified as not-repairable (for example one longer than a single record could
// be), which would otherwise be left in front of new appends. The cut bytes go
// through cutTail, so they are preserved in a ".torn-*" sidecar and never
// silently discarded; the segment's size accounting is updated to match.
func (w *WAL) trimTail(id, offset uint64) error {
	if w.file == nil || id != w.segmentID {
		return nil
	}
	path := w.segmentPath(id)
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if uint64(info.Size()) <= offset {
		return nil
	}
	cut, err := cutTail(path, int64(offset), info.Size(), w.syncDirFn)
	if err != nil {
		return err
	}
	w.size = offset
	w.tailRepairedBytes += cut
	return nil
}

// Reset discards every segment and restarts the log from segment 1.
//
// It is refused while any append is outstanding (written but not yet durable),
// on a broken WAL (whose files must be preserved for recovery), and whenever
// the log still holds any record. The last rule is what makes it safe: the WAL
// cannot know which durable records an engine still owns as "acknowledged but
// not yet flushed" (walPending), and deleting those would lose acknowledged
// data. It also restarts ids at 1, which would break the monotonic-id
// assumption reclamation relies on. So Reset only succeeds on an empty log. No
// production path calls it.
func (w *WAL) Reset() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.beginExclusiveLocked()
	defer w.endExclusiveLocked()
	if w.broken {
		return w.fatalErr
	}
	if w.closing {
		return errWALClosed
	}
	if w.writtenTicket > w.durableTicket {
		return errors.New("wal reset refused: appends are outstanding")
	}
	existing, err := w.listSegmentIDs()
	if err != nil {
		return err
	}
	for _, id := range existing {
		if info, statErr := os.Stat(w.segmentPath(id)); statErr == nil && info.Size() > 0 {
			return errors.New("wal reset refused: the log still holds records that may be acknowledged but not yet flushed")
		}
	}

	if w.file != nil {
		if err := w.file.Close(); err != nil {
			w.setBrokenLocked(fmt.Errorf("wal close on reset: %w", err))
			return w.fatalErr
		}
		w.file = nil
	}

	ids, err := w.listSegmentIDs()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := os.Remove(w.segmentPath(id)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	// Ids restart at 1, so the old watermark would make Replay ignore the new
	// log's segments.
	if err := os.Remove(w.watermarkPath()); err != nil && !os.IsNotExist(err) {
		return err
	}
	return w.openSegment(1)
}

// Close stops accepting appends, lets any in-flight fsync finish, syncs and
// publishes whatever is still unsynced so every waiting writer resolves (a
// covered ticket succeeds, anything else fails), and then closes the file.
// It is idempotent.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil
	}
	w.closing = true
	w.beginExclusiveLocked()
	defer w.endExclusiveLocked()
	if w.file == nil { // a concurrent Close finished while we waited
		return nil
	}

	var errs []error
	if !w.broken {
		if err := w.drainLocked(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := w.file.Close(); err != nil {
		errs = append(errs, err)
	}
	w.file = nil
	w.cond.Broadcast()
	return errors.Join(errs...)
}
