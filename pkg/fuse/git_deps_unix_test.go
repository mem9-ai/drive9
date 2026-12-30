//go:build !windows

package fuse

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestGitDependencyBindingCredential(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		status     int
		id, kind   string
	}{
		{"bound", "/.deps", 200, "tools", ""},
		{"wrong path", "/other", 200, "tools", "permanent"},
		{"unverified", "/.deps", 200, "", "permanent"},
		{"wrong id", "/.deps", 200, "other", "permanent"},
		{"denied", "/.deps", 403, "tools", "permanent"},
		{"redirect", "/.deps", 302, "tools", "permanent"},
		{"unavailable", "/.deps", 503, "tools", "transient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.path != "/.deps" || r.Method != "HEAD" || r.URL.Path != "/v1/published-fs/tools/v1/fs/" || r.Header.Get("Authorization") != "Bearer d9gitmnt_fixture" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				if tc.id != "" {
					w.Header().Set(client.V2MetaPublishedFSIDHeader, tc.id)
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()
			err := verifyBindingCredential(t.Context(), MountConfig{Server: srv.URL, APIKey: "d9gitmnt_fixture"}, &mountcontrol.FSBindingUpdate{FSID: "tools", Path: tc.path})
			if fsBindingErrorKind(err) != tc.kind || (err == nil) != (tc.kind == "") {
				t.Fatalf("credential check: %v", err)
			}
			_, mp := newShortFuseTestEnv(t)
			cfg := MountConfig{Server: srv.URL, APIKey: "d9gitmnt_fixture", MountPoint: mp}
			scope := startupBindingScope(t, cfg)
			if err := mountstate.WriteFSBinding(scope, mountstate.FSBinding{Path: tc.path, FSID: "tools"}); err != nil {
				t.Fatal(err)
			}
			restored, err := loadPersistedFSBinding(t.Context(), scope, cfg)
			switch tc.kind {
			case "permanent":
				requireMountExitCode(t, err, ExitStartupPermanent)
			case "transient":
				requireMountExitCode(t, err, ExitStartupTransient)
			default:
				if err != nil || restored == nil || restored.Path != tc.path || restored.FSID != "tools" {
					t.Fatalf("restore: %+v, %v", restored, err)
				}
			}
		})
	}
}

func TestGitDependencyControlBinding(t *testing.T) {
	f := newV2FSBindingFixture(t, func(cfg *MountConfig) { cfg.APIKey = "d9gitmnt_fixture"; cfg.OmitProcessStateCredentials = true })
	f.mock.setTokenProof(http.StatusForbidden, "")
	if _, err := f.requestBind("/.deps", "unselected"); err == nil {
		t.Fatal("accepted unselected FS")
	}
	if f.mock.publishedCaps.Load() != 0 {
		t.Fatal("probed an unauthorized target")
	}
	for range 2 {
		bound, err := f.requestBind("/.deps", "git-tools")
		if err != nil {
			t.Fatal(err)
		}
		if bound == nil || bound.Path != "/.deps" || bound.FSID != "git-tools" {
			t.Fatalf("unexpected binding %+v", bound)
		}
	}
	if f.mock.publishedCaps.Load() < 2 {
		t.Fatal("expected a fresh published target probe on repeat bind")
	}
}
