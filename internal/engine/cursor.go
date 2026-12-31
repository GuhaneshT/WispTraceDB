package engine

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"sort"

	"github.com/GuhaneshT/WispTraceDB/internal/wal"
)

// ErrInvalidCursor reports a malformed cursor or a mismatched query direction.
var ErrInvalidCursor = errors.New("wisptrace: invalid cursor")

// SortSpans uses the same total order as cursor lookups. Only the time
// comparison changes direction, even when a page splits a timestamp.
func SortSpans(spans []wal.SpanPayload, newestFirst bool) {
	sort.Slice(spans, func(i, j int) bool {
		return spanLess(&spans[i], &spans[j], newestFirst)
	})
}

func spanLess(a, b *wal.SpanPayload, newestFirst bool) bool {
	if a.Timestamp != b.Timestamp {
		if newestFirst {
			return a.Timestamp > b.Timestamp
		}
		return a.Timestamp < b.Timestamp
	}
	if a.TraceID != b.TraceID {
		return a.TraceID < b.TraceID
	}
	return a.SpanID < b.SpanID
}

// The header holds a version, direction, Unix nanoseconds and trace ID length.
// Preserve both IDs byte-for-byte, including any delimiters. A trailing CRC
// detects accidental corruption of the key.
const (
	cursorVersion = 1
	cursorHeader  = 1 + 1 + 8 + 4
)

func encodeCursor(last *wal.SpanPayload, newestFirst bool) string {
	b := make([]byte, cursorHeader, cursorHeader+len(last.TraceID)+len(last.SpanID)+4)
	b[0] = cursorVersion
	if newestFirst {
		b[1] = 1
	}
	binary.BigEndian.PutUint64(b[2:10], uint64(last.Timestamp))
	binary.BigEndian.PutUint32(b[10:14], uint32(len(last.TraceID)))
	b = append(b, last.TraceID...)
	b = append(b, last.SpanID...)
	b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(cursor string, newestFirst bool) (wal.SpanPayload, error) {
	var key wal.SpanPayload
	enc := base64.RawURLEncoding.Strict()
	b, err := enc.DecodeString(cursor)
	// Even strict base64 decoding skips line breaks. Require the exact length.
	if err != nil || enc.EncodedLen(len(b)) != len(cursor) || len(b) < cursorHeader+4 {
		return key, ErrInvalidCursor
	}
	if b[0] != cursorVersion || b[1] > 1 || (b[1] == 1) != newestFirst {
		return key, ErrInvalidCursor
	}
	data := b[:len(b)-4]
	if crc32.ChecksumIEEE(data) != binary.BigEndian.Uint32(b[len(data):]) {
		return key, ErrInvalidCursor
	}
	ids := data[cursorHeader:]
	n := int(binary.BigEndian.Uint32(b[10:14]))
	if n <= 0 || n >= len(ids) {
		return key, ErrInvalidCursor
	}
	key.Timestamp = int64(binary.BigEndian.Uint64(b[2:10]))
	key.TraceID, key.SpanID = string(ids[:n]), string(ids[n:])
	return key, nil
}
