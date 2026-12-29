package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func runPublication(t *testing.T, server, action string, flags ...string) (string, error) {
	t.Helper()
	args := []string{"tenant", action, "--tenant-id", "fs_1", "--server", server, "--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "private-secret"}
	return captureStdoutE(t, func() error { return Admin(append(args, flags...)) })
}

func TestAdminTenantPublishCommands(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	for _, action := range []string{"publish", "set-visibility"} {
		t.Run(action, func(t *testing.T) {
			path := "/v1/admin/tenants/fs_1/publish"
			want := map[string]string{"tenant_id": "fs_1", "kind": "live", "status": "published"}
			header, row := "TENANT_ID STATUS KIND", "fs_1 published live"
			var flags []string
			if action == "set-visibility" {
				path += "/set-visibility"
				want["publish_visibility"] = "region"
				header += " PUBLISH_VISIBILITY"
				row += " region"
				flags = []string{"--visibility", "region"}
			}
			var calls atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "POST" || r.RequestURI != path || r.Header.Get("X-TiDBCloud-Public-Key") != "pub" || r.Header.Get("X-TiDBCloud-Private-Key") != "private-secret" {
					t.Errorf("unexpected %s %s or credentials", r.Method, r.RequestURI)
				}
				_ = json.NewEncoder(w).Encode(want)
			}))
			defer ts.Close()
			out, err := runPublication(t, ts.URL, action, flags...)
			if err != nil || strings.Join(strings.Fields(out), " ") != header+" "+row || calls.Load() != 1 {
				t.Fatalf("output=%q err=%v calls=%d", out, err, calls.Load())
			}
			out, err = runPublication(t, ts.URL, action, append(flags, "--json")...)
			var got map[string]string
			if err != nil || json.Unmarshal([]byte(out), &got) != nil || !reflect.DeepEqual(got, want) || calls.Load() != 2 {
				t.Fatalf("JSON=%q err=%v calls=%d", out, err, calls.Load())
			}
		})
	}
}

func TestAdminTenantSetVisibilityFlags(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") }))
	defer ts.Close()
	for _, args := range [][]string{nil, {"--visibility"}, {"--visibility", ""}, {"--visibility", "org"}, {"--visibility", "public"}, {"--visibility", "REGION"}, {"--visibility", "region "}, {"--visibility", "region", "--visibility", "region"}} {
		if _, err := runPublication(t, ts.URL, "set-visibility", args...); err == nil || !strings.Contains(err.Error(), "visibility") {
			t.Errorf("%q: %v", args, err)
		}
	}
	for _, cmd := range []string{"publish", "get", "delete"} {
		if _, err := runPublication(t, ts.URL, cmd, "--visibility", "region"); err == nil {
			t.Errorf("%s accepted --visibility", cmd)
		}
	}
	for _, cmd := range []string{"promote", "promote-to-region", "make-region-visible"} {
		if _, err := runPublication(t, ts.URL, cmd); err == nil {
			t.Errorf("accepted alias %s", cmd)
		}
	}
	for _, args := range [][]string{{"--tenant-id", "fs_1"}, {"--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "private-secret"}} {
		if err := Admin(append([]string{"tenant", "publish", "--server", ts.URL}, args...)); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
	for _, cmd := range []string{"publish", "set-visibility"} {
		out, err := captureStdoutE(t, func() error { return Admin([]string{"tenant", cmd, "--help"}) })
		if err != nil || !strings.Contains(out, "--tenant-id") || !strings.Contains(out, "irreversible") || (cmd == "set-visibility" && !strings.Contains(out, "--visibility region")) {
			t.Errorf("help=%s err=%v", out, err)
		}
	}
}

func TestAdminTenantPublishErrors(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	for _, tc := range []struct {
		status int
		code   string
	}{
		{400, "INVALID_ARGUMENT"}, {401, "unauthorized"}, {403, "FORBIDDEN"}, {404, "not_found"}, {404, "not_enabled"},
		{409, "PUBLISH_IN_PROGRESS"}, {409, "PUBLISH_BUSY"}, {409, "PUBLISH_ACTIVE_UPLOAD"}, {409, "PUBLISH_ACTIVE_MOUNT"}, {409, "PUBLISH_RESTORE_PENDING"}, {409, "TENANT_STATE_CONFLICT"},
		{503, "PUBLISH_UNAVAILABLE"}, {200, ""},
	} {
		t.Run(fmt.Sprintf("%d_%s", tc.status, tc.code), func(t *testing.T) {
			var calls atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"error":"message private-secret","code":%q}`, tc.code)
			}))
			defer ts.Close()
			for _, cmd := range []string{"publish", "set-visibility"} {
				calls.Store(0)
				args := []string{"--json"}
				field := "status"
				if cmd == "set-visibility" {
					args = append(args, "--visibility", "region")
					field = "publish_visibility"
				}
				out, err := runPublication(t, ts.URL, cmd, args...)
				if err == nil || out != "" || calls.Load() != 1 || !strings.Contains(err.Error(), tc.code) || strings.Contains(err.Error(), "private-secret") {
					t.Fatalf("%s out=%s err=%v calls=%d", cmd, out, err, calls.Load())
				}
				if cmd == "publish" && (tc.code == "PUBLISH_IN_PROGRESS" || tc.code == "TENANT_STATE_CONFLICT") && !strings.Contains(err.Error(), "drive9 admin tenant get") {
					t.Errorf("missing status guidance: %v", err)
				}
				if tc.status == 503 || tc.status == 200 {
					for _, word := range []string{"outcome unknown", field, "drive9 admin tenant get", "fs_1", ts.URL, "--json"} {
						if !strings.Contains(err.Error(), word) {
							t.Errorf("missing %q: %v", word, err)
						}
					}
				}
			}
		})
	}
}

func TestAdminTenantListVisibility(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "2" {
			_, _ = io.WriteString(w, `{"tenants":[],"page":2}`)
			return
		}
		if r.URL.Path == "/v1/admin/tenants/b" {
			_, _ = io.WriteString(w, `{"tenant_id":"b","status":"published","kind":"live","publish_visibility":"region"}`)
			return
		}
		_, _ = io.WriteString(w, `{"tenants":[
 {"tenant_id":"a","status":"published","kind":"live","publish_visibility":"org"},
 {"tenant_id":"b","status":"published","kind":"live","publish_visibility":"region"},
 {"tenant_id":"c","status":"published","kind":"live"},
 {"tenant_id":"d","status":"publishing","kind":"live"},
 {"tenant_id":"e","status":"active","kind":"live"}],"next_page":2}`)
	}))
	defer ts.Close()
	for _, args := range [][]string{{"list"}, {"list", "--include-quota"}, {"list", "--page", "2"}, {"get", "--tenant-id", "b"}} {
		out, err := captureStdoutE(t, func() error {
			return Admin(append(append([]string{"tenant"}, args...), "--server", ts.URL, "--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "priv"))
		})
		want := []string{"PUBLISH_VISIBILITY", "org", "region", "-", "-", "-"}
		if args[0] == "get" {
			want = []string{"PUBLISH_VISIBILITY", "region"}
		} else if len(args) == 3 && args[1] == "--page" {
			want = want[:1]
			if strings.Contains(strings.TrimSpace(out), "\n") {
				t.Errorf("expected only a header: %s", out)
			}
		} else if !strings.Contains(out, "next_page=2") {
			t.Errorf("missing pagination %s", out)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if err != nil || len(lines) < len(want) || !strings.Contains(out, "MAX_STORAGE") {
			t.Fatalf("%v: %s", err, out)
		}
		for i, value := range want {
			if !strings.HasSuffix(strings.TrimSpace(lines[i]), value) {
				t.Errorf("expected %q in %s", value, lines[i])
			}
		}
	}
}

func TestAdminTenantPublishRegionAndCredentials(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/admin/tenants/fs_1/publish/set-visibility" || r.Header.Get("X-TiDBCloud-Public-Key") != "env-pub" || r.Header.Get("X-TiDBCloud-Private-Key") != "env-priv" {
			t.Error("wrong target or credentials")
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer ts.Close()
	manifest := newRegionManifestTestServer(t, []RegionManifestEntry{{RegionCode: "test", Mode: RegionModeTiDBCloudNative, ServerURL: ts.URL}})
	defer manifest.Close()
	t.Setenv(EnvRegionManifestURL, manifest.URL)
	t.Setenv(EnvTiDBCloudPublicKey, "env-pub")
	t.Setenv(EnvTiDBCloudPrivateKey, "env-priv")
	err := Admin([]string{"tenant", "set-visibility", "--visibility", "region", "--region-code", "test", "--tenant-id", "fs_1"})
	if err == nil || !strings.Contains(err.Error(), ts.URL) || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestAdminTenantGetListVisibilityJSON(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	const published = `{"tenant_id":"fs_1","status":"published","kind":"live","publish_visibility":"region"}`
	const legacy = `{"tenant_id":"fs_2","status":"published","kind":"live"}`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/admin/tenants/fs_1":
			_, _ = io.WriteString(w, published)
		case "/v1/admin/tenants/fs_2":
			_, _ = io.WriteString(w, legacy)
		case "/v1/admin/tenants":
			_, _ = fmt.Fprintf(w, `{"tenants":[%s,%s],"page":1,"page_size":2,"next_page":2}`, published, legacy)
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()
	for _, args := range [][]string{{"get", "--tenant-id", "fs_1"}, {"get", "--tenant-id", "fs_2"}, {"list"}} {
		out, err := captureStdoutE(t, func() error {
			return Admin(append(append([]string{"tenant"}, args...), "--json", "--server", ts.URL, "--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "priv"))
		})
		if err != nil {
			t.Fatal(err)
		}
		var rows []map[string]any
		if args[0] == "list" {
			var list struct {
				Tenants []map[string]any `json:"tenants"`
				Next    int              `json:"next_page"`
			}
			if err := json.Unmarshal([]byte(out), &list); err != nil || list.Next != 2 || len(list.Tenants) != 2 {
				t.Fatalf("list %s: %v", out, err)
			}
			rows = list.Tenants
		} else {
			var row map[string]any
			if err := json.Unmarshal([]byte(out), &row); err != nil {
				t.Fatal(err)
			}
			rows = append(rows, row)
		}
		for _, row := range rows {
			v, ok := row["publish_visibility"]
			if row["tenant_id"] == "fs_1" && v != "region" || row["tenant_id"] == "fs_2" && ok {
				t.Errorf("visibility in %s", out)
			}
		}
	}
}

func TestAdminTenantPublishRejectsAmbiguousTargetAndInlineKeys(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") }))
	defer ts.Close()
	for _, cmd := range []string{"publish", "set-visibility"} {
		args := []string{"tenant", cmd, "--server", ts.URL, "--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "priv"}
		if cmd == "set-visibility" {
			args = append(args, "--visibility", "region")
		}
		for _, flags := range [][]string{
			{"--tenant-id", " fs_1"}, {"--tenant-id", "fs_1 "},
			{"--tenant-id", "fs_1", "--tenant-id", "fs_2"}, {"--tenant-id", "fs_1", "--tenant-id", "fs_1"},
			{"--tenant-id", "fs_1", "--server", "--tidbcloud-private-key=inline-secret"},
			{"--tenant-id", "fs_1", "--tidbcloud-private-key=inline-secret"}, {"--tenant-id", "fs_1", "--tidbcloud-public-key=inline-secret"},
		} {
			err := Admin(append(args, flags...))
			if err == nil || strings.Contains(err.Error(), "inline-secret") {
				t.Errorf("%s: invalid arguments accepted or leaked", cmd)
			}
		}
	}
}

func TestAdminTenantPublishTargetSelectors(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	unexpected := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("unexpected region lookup or request to alternate server")
	}))
	defer unexpected.Close()
	t.Setenv(EnvRegionManifestURL, unexpected.URL)

	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		if r.Method != http.MethodPost {
			t.Errorf("unexpected method %s", r.Method)
		}
		tenant := map[string]string{"tenant_id": "fs_1", "kind": "live", "status": "published"}
		if strings.HasSuffix(r.URL.Path, "/set-visibility") {
			tenant["publish_visibility"] = "region"
		}
		_ = json.NewEncoder(w).Encode(tenant)
	}))
	defer server.Close()

	for _, cmd := range []string{"publish", "set-visibility"} {
		args := []string{"tenant", cmd, "--tenant-id", "fs_1", "--tidbcloud-public-key", "pub", "--tidbcloud-private-key", "priv"}
		if cmd == "set-visibility" {
			args = append(args, "--visibility", "region")
		}
		for _, flags := range [][]string{
			{"--server", server.URL, "--server", server.URL},
			{"--server", server.URL, "--server", unexpected.URL},
			{"--region-code", "a", "--region-code", "a"},
			{"--region-code", "a", "--region-code", "b"},
			{"--region-code", "a", "--server", server.URL, "--region-code", "b"},
		} {
			err := Admin(append(args, flags...))
			if n := posts.Swap(0); err == nil || !strings.Contains(err.Error(), flags[0]+" may only be specified once") || n != 0 {
				t.Errorf("%s %v: expected local duplicate rejection, got %v", cmd, flags, err)
			}
		}
		for _, flags := range [][]string{
			{"--server", server.URL, "--region-code", "a"},
			{"--region-code", "a", "--server", server.URL},
		} {
			_, err := captureStdoutE(t, func() error { return Admin(append(args, flags...)) })
			if n := posts.Swap(0); err != nil || n != 1 {
				t.Errorf("%s %v: expected one POST to explicit server, got %v", cmd, flags, err)
			}
		}
	}
}

func TestAdminTenantPublishStalledBody(t *testing.T) {
	withIsolatedHome(t)
	clearProvisionEnv(t)
	previous := adminPublicationTimeout
	adminPublicationTimeout = 500 * time.Millisecond
	t.Cleanup(func() { adminPublicationTimeout = previous })
	var headers atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		headers.Add(1)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			t.Error("CLI did not cancel stalled response")
		}
	}))
	defer ts.Close()
	for _, cmd := range []string{"publish", "set-visibility"} {
		args := []string{"--json"}
		field := "status"
		if cmd == "set-visibility" {
			args = append(args, "--visibility", "region")
			field = "publish_visibility"
		}
		out, err := runPublication(t, ts.URL, cmd, args...)
		if out != "" || err == nil || !strings.Contains(err.Error(), "outcome unknown") || !strings.Contains(err.Error(), "Check "+field) || !strings.Contains(err.Error(), "drive9 admin tenant get") {
			t.Errorf("%s: output=%q error=%v", cmd, out, err)
		}
	}
	if headers.Load() != 2 {
		t.Fatalf("got %d responses, want 2", headers.Load())
	}
}
