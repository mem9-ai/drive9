//go:build unix

package writeback

import (
	"errors"
	"os"
)

/* Unix Directory and File Sync Helpers */

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// syncExistingFile fsyncs an existing file opened read-only on Unix, returning
// (false, nil) if the file no longer exists.
func syncExistingFile(path string) (bool, error) {
	f, err := os.Open(path)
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
