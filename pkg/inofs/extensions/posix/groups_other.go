//go:build !linux

package posix

func processSupplementaryGroups(uint32) []uint32 {
	return nil
}
