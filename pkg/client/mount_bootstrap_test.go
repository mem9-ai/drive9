package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const mountSnapshot = `{"tenant":{"tenant_id":"drive","status":"active","inline_threshold":120,"max_upload_bytes":456},
"capabilities":{"drive_id":"drive","view":{"kind":"main"},"supported_views":["main"],"root_id":"root","base_root_path":"/"},
"root":{"node_id":"root","kind":"dir"},
"page":{"entries":[{"name":"f","node_id":"n","kind":"file","attr":{"node_id":"n","kind":"file"}}],"next_cursor":"f"},
"git_index_absent":true}`

func TestMountBootstrapWarmsSettingsOnly(t *testing.T) {
	var count atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		if r.URL.Path == "/v1/status" {
			_, _ = w.Write([]byte(`{"status":"published","migration_state":"migrated"}`))
			return
		}
		var req struct {
			Root     string
			GitIndex bool `json:"git_index"`
		}
		if r.URL.Path != "/v1/mounts:bootstrap" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer key" || json.NewDecoder(r.Body).Decode(&req) != nil || req.Root != "/" || !req.GitIndex {
			t.Errorf("unexpected %s %s %+v", r.Method, r.URL.Path, req)
		}
		_, _ = w.Write([]byte(mountSnapshot))
	}))
	defer srv.Close()
	c := New(srv.URL, "key")
	b, err := c.MountBootstrap(t.Context(), true)
	if err != nil || !b.GitIndexAbsent || b.Page.NextCursor != "f" {
		t.Fatalf("snapshot=%+v err=%v", b, err)
	}
	c.Warm(t.Context())
	if count.Load() != 1 || c.CachedSmallFileThreshold() != 120 {
		t.Fatal("missing cached settings")
	}
	if st, err := c.GetTenantStatus(t.Context()); err != nil || st != "published" {
		t.Fatalf("status=%q err=%v", st, err)
	}
	if st, err := c.GetMigrationState(t.Context()); err != nil || st != "migrated" {
		t.Fatalf("migration=%q err=%v", st, err)
	}
}

func TestMountBootstrapFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		code   int
		body   string
		legacy bool
	}{
		{"mux", 404, "404 page not found\n", true},
		{"contract server", 404, "", true},
		{"unsupported", 501, `{"code":"MOUNT_BOOTSTRAP_UNSUPPORTED","error":"unsupported"}`, true},
		{"metadata miss", 404, `{"code":"NOT_FOUND","message":"node missing"}`, false},
		{"denied", 403, "", false},
		{"migrated", 409, `{"code":"TENANT_MIGRATED","error":"migrated"}`, false},
		{"busy", 503, "", false},
		{"unknown", 501, "", false},
		{"redirect", 307, "", false},
		{"trailing data", 200, mountSnapshot + "{}", false},
		{"missing snapshot", 200, "{}", false},
		{"wrong tenant", 200, strings.Replace(mountSnapshot, `"drive_id":"drive"`, `"drive_id":"other"`, 1), false},
		{"wrong view", 200, strings.Replace(mountSnapshot, `"kind":"main"`, `"kind":"working"`, 1), false},
		{"wrong root", 200, strings.Replace(mountSnapshot, `"kind":"dir"`, `"kind":"file"`, 1), false},
		{"missing cursor", 200, strings.Replace(mountSnapshot, `,"next_cursor":"f"`, "", 1), false},
		{"null cursor", 200, strings.Replace(mountSnapshot, `"next_cursor":"f"`, `"next_cursor":null`, 1), false},
		{"invalid entry", 200, strings.Replace(mountSnapshot, `"name":"f"`, `"name":"../x"`, 1), false},
		{"mismatched attribute", 200, strings.Replace(mountSnapshot, `"node_id":"n"`, `"node_id":"x"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/mounts:bootstrap" {
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				w.Header().Set("Location", "/redirected")
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			c := New(srv.URL, "key")
			_, err := c.MountBootstrap(t.Context(), false)
			if err == nil || errors.Is(err, ErrMountBootstrapUnsupported) != tc.legacy || c.statusBody.Load() != nil {
				t.Fatalf("error=%v legacy=%t", err, tc.legacy)
			}
		})
	}
}
