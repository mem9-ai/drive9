package fuse

import "testing"

func TestNewGoFuseMountOptionsWritebackAndCaching(t *testing.T) {
	t.Run("linux exclusive alone leaves writeback disabled by default", func(t *testing.T) {
		opts := newGoFuseMountOptionsFor("linux", MountConfig{
			Exclusive:   true,
			WritePolicy: "writeback",
		})
		if opts.EnableWriteback {
			t.Errorf("EnableWriteback = true without KernelWritebackCache opt-in, want false")
		}
		if !opts.EnableSymlinkCaching {
			t.Errorf("EnableSymlinkCaching = false, want true")
		}
		if opts.MaxBackground != 64 {
			t.Errorf("MaxBackground = %d, want 64", opts.MaxBackground)
		}
	})

	t.Run("linux opt-in exclusive default policy enables writeback", func(t *testing.T) {
		opts := newGoFuseMountOptionsFor("linux", MountConfig{
			Exclusive:            true,
			KernelWritebackCache: true,
		})
		if !opts.EnableWriteback {
			t.Errorf("EnableWriteback = false, want true")
		}
		if !opts.EnableSymlinkCaching {
			t.Errorf("EnableSymlinkCaching = false, want true")
		}
		if opts.MaxBackground != 64 {
			t.Errorf("MaxBackground = %d, want 64", opts.MaxBackground)
		}
	})

	t.Run("linux opt-in exclusive explicit writeback policy enables writeback", func(t *testing.T) {
		opts := newGoFuseMountOptionsFor("linux", MountConfig{
			Exclusive:            true,
			KernelWritebackCache: true,
			WritePolicy:          "writeback",
		})
		if !opts.EnableWriteback {
			t.Errorf("EnableWriteback = false, want true")
		}
		if !opts.EnableSymlinkCaching {
			t.Errorf("EnableSymlinkCaching = false, want true")
		}
		if opts.MaxBackground != 64 {
			t.Errorf("MaxBackground = %d, want 64", opts.MaxBackground)
		}
	})

	t.Run("linux opt-in without exclusive disables writeback", func(t *testing.T) {
		opts := newGoFuseMountOptionsFor("linux", MountConfig{
			Exclusive:            false,
			KernelWritebackCache: true,
			WritePolicy:          "writeback",
		})
		if opts.EnableWriteback {
			t.Errorf("EnableWriteback = true, want false in shared mode")
		}
		if !opts.EnableSymlinkCaching {
			t.Errorf("EnableSymlinkCaching = false, want true")
		}
		if opts.MaxBackground != 64 {
			t.Errorf("MaxBackground = %d, want 64", opts.MaxBackground)
		}
	})

	t.Run("linux opt-in exclusive readonly disables writeback", func(t *testing.T) {
		opts := newGoFuseMountOptionsFor("linux", MountConfig{
			Exclusive:            true,
			KernelWritebackCache: true,
			ReadOnly:             true,
			WritePolicy:          "writeback",
		})
		if opts.EnableWriteback {
			t.Errorf("EnableWriteback = true, want false for read-only mount")
		}
	})

	for _, policy := range []string{"write-sync", "close-sync"} {
		t.Run("linux opt-in exclusive "+policy+" disables writeback", func(t *testing.T) {
			opts := newGoFuseMountOptionsFor("linux", MountConfig{
				Exclusive:            true,
				KernelWritebackCache: true,
				WritePolicy:          policy,
			})
			if opts.EnableWriteback {
				t.Errorf("EnableWriteback = true for WritePolicy=%q, want false", policy)
			}
		})
	}

	t.Run("darwin opt-in exclusive disables writeback for macFUSE safety", func(t *testing.T) {
		opts := newGoFuseMountOptionsFor("darwin", MountConfig{
			Exclusive:            true,
			KernelWritebackCache: true,
			WritePolicy:          "writeback",
		})
		if opts.EnableWriteback {
			t.Errorf("darwin EnableWriteback = true, want false")
		}
		if !opts.EnableSymlinkCaching {
			t.Errorf("darwin EnableSymlinkCaching = false, want true")
		}
		if opts.MaxBackground != 64 {
			t.Errorf("darwin MaxBackground = %d, want 64", opts.MaxBackground)
		}
	})
}
