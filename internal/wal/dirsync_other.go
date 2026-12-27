//go:build !windows

package wal

import (
	"errors"
	"os"
	"syscall"
)

// syncDir fsyncs a directory so a newly created, renamed or truncated file's
// directory entry survives a power loss. fsync of the file alone does not
// guarantee that on every Unix filesystem.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil && !errors.Is(err, syscall.EINVAL) {
		// EINVAL: the filesystem does not support fsync on directories, and
		// there is nothing more we can do for it.
		return err
	}
	return nil
}
