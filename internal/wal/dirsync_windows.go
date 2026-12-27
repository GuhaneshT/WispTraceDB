//go:build windows

package wal

// syncDir is a NO-OP on Windows, and that is a real gap, not a guarantee.
//
// What is known: os.File.Sync on a directory handle is not supported by the
// standard library on Windows, so the Unix approach (open the directory, fsync
// it) is unavailable here.
//
// What is NOT known or claimed: that creating, truncating or unlinking a WAL
// file is durable, in order, after a sudden power loss. NTFS journals its
// metadata, which makes ordering plausible, but this code neither relies on that
// nor has it been tested under power loss. So on Windows:
//
//   - a segment created by rotation may, after power loss, be missing even
//     though records in it were fsynced and acknowledged;
//   - unlinks during WAL reclamation may persist out of order.
//
// The second is covered by a backstop (Replay ignores segments below a gap in
// the id sequence). The first is not covered by anything here. See
// dev-docs/11-group-commit-proposal.md, "Platform guarantees and limitations".
func syncDir(dir string) error { return nil }
