//go:build !linux

package fuse

import "errors"

func setReadAheadKB(string, string, uint32) error {
	return errors.New("kernel read-ahead tuning requires Linux")
}
