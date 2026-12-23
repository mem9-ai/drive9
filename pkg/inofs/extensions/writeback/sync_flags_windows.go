//go:build windows

package writeback

// hasSyncOpenFlag reports whether open flags include O_SYNC or O_DSYNC; Windows has none.
func hasSyncOpenFlag(uint32) bool {
	return false
}
