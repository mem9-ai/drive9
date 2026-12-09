//go:build !linux && !darwin

package mountcontrol

func unixPeerPID(int) int { return 0 }
