package fuse

import "testing"

func TestMountBootstrapKeepsDirectMountOptIn(t *testing.T) {
	// The pinned go-fuse direct path leaves /dev/fuse open across exec.
	for _, strict := range []bool{false, true} {
		opts := newGoFuseMountOptionsFor("linux", MountConfig{
			BootstrapMain: true, Exclusive: true, DirectMountStrict: strict,
		})
		if opts.DirectMount || opts.DirectMountStrict != strict {
			t.Errorf("strict=%t: DirectMount=%t DirectMountStrict=%t", strict, opts.DirectMount, opts.DirectMountStrict)
		}
	}
}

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

func TestKernelWritebackCacheEnabledFor(t *testing.T) {
	cases := []struct {
		name string
		cfg  MountConfig
		want map[string]bool
	}{
		{
			name: "opt_in_exclusive_default_policy",
			cfg: MountConfig{
				KernelWritebackCache: true,
				Exclusive:            true,
			},
			want: map[string]bool{"linux": true, "darwin": false},
		},
		{
			name: "opt_in_exclusive_writeback_policy",
			cfg: MountConfig{
				KernelWritebackCache: true,
				Exclusive:            true,
				WritePolicy:          "writeback",
			},
			want: map[string]bool{"linux": true, "darwin": false},
		},
		{
			name: "no_opt_in_exclusive_writeback",
			cfg: MountConfig{
				KernelWritebackCache: false,
				Exclusive:            true,
				WritePolicy:          "writeback",
			},
			want: map[string]bool{"linux": false, "darwin": false},
		},
		{
			name: "opt_in_shared_writeback",
			cfg: MountConfig{
				KernelWritebackCache: true,
				Exclusive:            false,
				WritePolicy:          "writeback",
			},
			want: map[string]bool{"linux": false, "darwin": false},
		},
		{
			name: "opt_in_exclusive_readonly",
			cfg: MountConfig{
				KernelWritebackCache: true,
				Exclusive:            true,
				ReadOnly:             true,
				WritePolicy:          "writeback",
			},
			want: map[string]bool{"linux": false, "darwin": false},
		},
		{
			name: "opt_in_exclusive_write_sync",
			cfg: MountConfig{
				KernelWritebackCache: true,
				Exclusive:            true,
				WritePolicy:          "write-sync",
			},
			want: map[string]bool{"linux": false, "darwin": false},
		},
		{
			name: "opt_in_exclusive_close_sync",
			cfg: MountConfig{
				KernelWritebackCache: true,
				Exclusive:            true,
				WritePolicy:          "close-sync",
			},
			want: map[string]bool{"linux": false, "darwin": false},
		},
	}

	for _, tc := range cases {
		for _, goos := range []string{"linux", "darwin"} {
			t.Run(goos+"/"+tc.name, func(t *testing.T) {
				want := tc.want[goos]
				gotHelper := kernelWritebackCacheEnabledFor(goos, tc.cfg)
				gotOpts := newGoFuseMountOptionsFor(goos, tc.cfg).EnableWriteback
				if gotHelper != want {
					t.Errorf("kernelWritebackCacheEnabledFor(%q, %+v) = %v, want %v", goos, tc.cfg, gotHelper, want)
				}
				if gotOpts != want {
					t.Errorf("newGoFuseMountOptionsFor(%q, %+v).EnableWriteback = %v, want %v", goos, tc.cfg, gotOpts, want)
				}
				if gotHelper != gotOpts {
					t.Errorf("helper (%v) != mount options EnableWriteback (%v)", gotHelper, gotOpts)
				}
			})
		}
	}
}
