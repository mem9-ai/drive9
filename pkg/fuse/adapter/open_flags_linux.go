//go:build linux

package adapter

import "syscall"

// directOpenFlag holds the Linux architecture-specific O_DIRECT open flag.
const directOpenFlag uint32 = syscall.O_DIRECT
