//go:build !windows

package fuse

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func startupBindingTestConfig(t *testing.T, mock *publishedControlMock, mp string) MountConfig {
	t.Helper()
	return MountConfig{
		Server:                 mock.srv.URL,
		APIKey:                 "owner-key",
		MountPoint:             mp,
		RemoteRoot:             "/",
		CacheDir:               filepath.Join(filepath.Dir(mp), "cache"),
		Exclusive:              true,
		SyncMode:               "strict",
		WritePolicy:            "write-sync",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
}

func startupBindingScope(t *testing.T, cfg MountConfig) string {
	t.Helper()
	scope, err := mountstate.SwitchScope(
		cfg.Server,
		mountCredentialKind(&cfg)+":"+sha256HexString(mountCredentialSecret(&cfg)),
		"/",
		resolveCanonicalStateMountPoint(cfg.MountPoint),
	)
	if err != nil {
		t.Fatalf("SwitchScope: %v", err)
	}
	return scope
}

func requireNoSwitchJournal(t *testing.T, scope, actorID string) {
	t.Helper()
	path, err := mountstate.SwitchScopedJournalPath(scope, actorID)
	if err != nil {
		t.Fatalf("SwitchScopedJournalPath: %v", err)
	}
	if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
		t.Fatalf("switch journal exists after startup failure: %s (%v)", path, statErr)
	}
}

func TestInodePublishedFSStartupRestoreClassification(t *testing.T) {
	ctx := context.Background()
	const actorID = "published-startup-actor"
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, mock *publishedControlMock, statePath string)
		want  int
	}{
		{name: "invalid state", want: ExitStartupPermanent, setup: func(t *testing.T, _ *publishedControlMock, statePath string) {
			if err := os.WriteFile(statePath, []byte(`{"version":1}`), 0o600); err != nil {
				t.Fatalf("overwrite state: %v", err)
			}
		}},
		{name: "owner 401", want: ExitStartupPermanent, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.setTokenProof(http.StatusUnauthorized, "")
		}},
		{name: "scoped owner proof", want: ExitStartupPermanent, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.setTokenProof(http.StatusForbidden, `{"error":"scoped token cannot manage tokens"}`)
		}},
		{name: "owner proof 403", want: ExitStartupPermanent, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.setTokenProof(http.StatusForbidden, `{"error":"unknown authorization failure"}`)
		}},
		{name: "owner proof malformed", want: ExitStartupPermanent, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.setTokenProof(http.StatusOK, `{"tokens":"invalid"}`)
		}},
		{name: "owner proof transient", want: ExitStartupTransient, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.setTokenProof(http.StatusServiceUnavailable, "")
		}},
		{name: "owner proof network", want: ExitStartupTransient, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.srv.Close()
		}},
		{name: "v2 unsupported", want: ExitStartupPermanent, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.setMainCapsError(http.StatusNotFound, client.V2MetaErrCodeNotFound)
		}},
		{name: "v2 transient", want: ExitStartupTransient, setup: func(_ *testing.T, mock *publishedControlMock, _ string) {
			mock.setMainCapsError(http.StatusServiceUnavailable, client.V2MetaErrCodeInternal)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortDir, mp := newShortFuseTestEnv(t)
			mock := newPublishedControlMock(t)
			cfg := startupBindingTestConfig(t, mock, mp)
			scope := startupBindingScope(t, cfg)
			statePath := filepath.Join(shortDir, "drive9-fs-bindings-"+scope+".json")
			if err := mountstate.WriteFSBinding(scope, mountstate.FSBinding{Path: "/deps/go", FSID: "drive_a"}); err != nil {
				t.Fatalf("WriteFSBinding: %v", err)
			}
			tc.setup(t, mock, statePath)
			mv, err := prepareMountView(ctx, cfg, client.New(cfg.Server, cfg.APIKey), actorID)
			if mv != nil {
				t.Cleanup(func() { _ = mv.close(context.Background()) })
			}
			if err == nil {
				t.Fatalf("prepareMountView succeeded, want startup exit %d", tc.want)
			}
			requireMountExitCode(t, err, tc.want)
			if got := mock.base.statusCalls.Load(); got != 0 {
				t.Fatalf("status calls = %d, want 0 before persisted binding admits startup", got)
			}
			if got := mock.publishedCaps.Load(); got != 0 {
				t.Fatalf("startup probed Published capabilities %d times", got)
			}
			requireNoSwitchJournal(t, scope, actorID)
		})
	}

	t.Run("valid owner restores without probing Published", func(t *testing.T) {
		shortDir, mp := newShortFuseTestEnv(t)
		mock := newPublishedControlMock(t)
		cfg := startupBindingTestConfig(t, mock, mp)
		scope := startupBindingScope(t, cfg)
		statePath := filepath.Join(shortDir, "drive9-fs-bindings-"+scope+".json")
		want := mountstate.FSBinding{Path: "/deps/go", FSID: "drive_a"}
		if err := mountstate.WriteFSBinding(scope, want); err != nil {
			t.Fatalf("WriteFSBinding: %v", err)
		}
		mv, err := prepareMountView(ctx, cfg, client.New(cfg.Server, cfg.APIKey), actorID)
		if err != nil {
			t.Fatalf("prepareMountView: %v", err)
		}
		t.Cleanup(func() { _ = mv.close(context.Background()) })
		v2, ok := mv.switcher.current.runtimeFS().(*v2RuntimeFS)
		if !ok || v2.publishedFS == nil {
			t.Fatalf("runtime = %T, want v2 published router", mv.switcher.current.runtimeFS())
		}
		path, fsid, bound := v2.publishedFS.ActiveBinding()
		if !bound || path != "/deps/go" || fsid != "drive_a" {
			t.Fatalf("restored binding = (%q, %q, %v)", path, fsid, bound)
		}
		if got := mock.publishedCaps.Load(); got != 0 {
			t.Fatalf("startup probed Published capabilities %d times", got)
		}
		if got := mock.base.capProbes.Load(); got != 1 {
			t.Fatalf("main capability probes = %d, want 1", got)
		}
		if got := mock.base.statusCalls.Load(); got != 1 {
			t.Fatalf("fresh status calls = %d, want 1", got)
		}
		gotState, err := mountstate.ReadFSBinding(scope)
		if err != nil || gotState == nil || *gotState != want {
			t.Fatalf("state after restore = (%+v, %v), want %+v", gotState, err, want)
		}
		if _, err := os.Stat(statePath); err != nil {
			t.Fatalf("state file after restore: %v", err)
		}
	})
}
