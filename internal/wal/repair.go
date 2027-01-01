package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"time"
)

// tailState classifies how a segment file ends.
type tailState int

const (
	tailClean   tailState = iota // every byte belongs to a complete, CRC-valid record
	tailTorn                     // valid records, then one incomplete record running to EOF
	tailCorrupt                  // anything else: leave it for Replay to report
)

// scanTail walks the frames of a segment and returns the byte offset of the end
// of the last complete, CRC-valid record, plus how the file ends.
//
// Torn vs corrupt is decided by what is observable, and is deliberately
// conservative:
//
//   - Torn: the file ends inside a record. Either fewer than recordHeaderSize
//     bytes remain, or a header with a supported version and a plausible length
//     declares more payload than the file holds. That is exactly what a crash
//     mid-append leaves, since appends are sequential.
//   - Corrupt: a complete record whose CRC does not match, an unsupported
//     version, an impossible length, or a torn region larger than any single
//     record could be. None of these is what a crash produces, so none is
//     repaired; Replay reports them and nothing is deleted.
//
// Residual ambiguity: a bit-flip in the length field of a mid-file record, that
// still yields a plausible length reaching past EOF, looks like a torn tail,
// because the header carries no checksum of its own. repairTornTail therefore
// never discards bytes: it preserves them in a sidecar first.
func scanTail(path string) (validEnd int64, size int64, state tailState, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, tailCorrupt, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, 0, tailCorrupt, err
	}
	size = info.Size()

	var off int64
	header := make([]byte, recordHeaderSize)
	for {
		if _, rerr := io.ReadFull(f, header); rerr != nil {
			switch rerr {
			case io.EOF:
				return off, size, tailClean, nil
			case io.ErrUnexpectedEOF:
				return off, size, tornIfPlausible(off, size), nil
			}
			return off, size, tailCorrupt, rerr
		}
		version := header[0]
		checksum := binary.LittleEndian.Uint32(header[1:5])
		length := binary.LittleEndian.Uint32(header[5:9])
		if version != CurrentWALVersion || uint64(length) > maxRecordSize {
			return off, size, tailCorrupt, nil
		}
		payload := make([]byte, length)
		if _, rerr := io.ReadFull(f, payload); rerr != nil {
			if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
				return off, size, tornIfPlausible(off, size), nil
			}
			return off, size, tailCorrupt, rerr
		}
		if crc32.ChecksumIEEE(payload) != checksum {
			return off, size, tailCorrupt, nil
		}
		off += int64(recordHeaderSize) + int64(length)
	}
}

func tornIfPlausible(validEnd, size int64) tailState {
	if uint64(size-validEnd) > uint64(recordHeaderSize)+maxRecordSize {
		return tailCorrupt
	}
	return tailTorn
}

// repairTornTail truncates an incomplete final record off the last segment so
// new appends start on a record boundary. It returns the number of bytes cut.
//
// Order matters for crash safety: the cut bytes are first copied to a sidecar,
// the sidecar's data is fsynced AND its directory entry is synced (a file's own
// fsync does not make its directory entry durable on every Unix filesystem), and
// only then is the original truncated, synced, and the directory synced again.
// A crash anywhere in between leaves either the original file or the repaired
// one plus its sidecar, never a loss. On Windows the directory sync is a no-op,
// so the sidecar's entry is not guaranteed there (see dirsync_windows.go).
// Corruption is not repaired and not an error here: Replay is where it is
// reported, as before.
func repairTornTail(path string) (int64, error) {
	return repairTornTailSync(path, syncDir)
}

func repairTornTailSync(path string, syncDirFn func(string) error) (int64, error) {
	validEnd, size, state, err := scanTail(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	if state != tailTorn || validEnd == size {
		return 0, nil
	}
	return cutTail(path, validEnd, size, syncDirFn)
}

// cutTail removes path[validEnd:size], first preserving those bytes in a
// ".torn-<unixnano>" sidecar that is made durable (data and directory entry)
// before the original is truncated. It returns the number of bytes cut. Both the
// repair at open and Replay's fallback trim go through it, so no code path ever
// discards WAL bytes without keeping them.
func cutTail(path string, validEnd, size int64, syncDirFn func(string) error) (int64, error) {
	src, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	if _, err := src.Seek(validEnd, io.SeekStart); err != nil {
		return 0, err
	}
	sidecar := fmt.Sprintf("%s.torn-%d", path, time.Now().UnixNano())
	dst, err := os.OpenFile(sidecar, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return 0, err
	}
	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		return 0, err
	}
	if err := dst.Sync(); err != nil {
		dst.Close()
		return 0, err
	}
	if err := dst.Close(); err != nil {
		return 0, err
	}
	// The sidecar must be reachable after a power loss BEFORE the original is
	// cut, or the removed bytes could be lost with it.
	if err := syncDirFn(filepath.Dir(path)); err != nil {
		return 0, err
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	if err := f.Truncate(validEnd); err != nil {
		return 0, err
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	if err := syncDirFn(filepath.Dir(path)); err != nil {
		return 0, err
	}
	return size - validEnd, nil
}
