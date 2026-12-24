//go:build windows

package writeback

import (
	"errors"
	"os"
)

/* Windows Directory and File Sync Helpers */

func syncDir(string) error {
	// Windows does not support fsync on directory handles.
	return nil
}

// syncExistingFile fsyncs an existing file on Windows (FlushFileBuffers
// requires GENERIC_WRITE access), returning (false, nil) if it no longer exists.
func syncExistingFile(path string) (bool, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		if errors.Is(syncErr, os.ErrNotExist) {
			return false, nil
		}
		return false, syncErr
	}
	return true, closeErr
}
