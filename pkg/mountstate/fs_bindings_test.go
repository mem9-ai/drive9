package mountstate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFSBindingValidation(t *testing.T) {
	for _, path := range []string{"/deps/go", "/a/b-c", "/caf\u00e9", "/" + strings.Repeat("a", 255)} {
		got, err := ValidateFSBindingPath(path)
		if err != nil || got != path {
			t.Fatalf("ValidateFSBindingPath(%q) = (%q, %v), want valid", path, got, err)
		}
	}
	for _, path := range []string{
		"", "/", "/deps/", "deps/go", "/deps//go", "/deps/../go", "/deps\\go", "/deps\x00",
		"/" + strings.Repeat("a", 256), "/cafe\u0301",
	} {
		if _, err := ValidateFSBindingPath(path); err == nil {
			t.Fatalf("ValidateFSBindingPath(%q) succeeded, want error", path)
		}
	}
	for _, id := range []string{"A", "a_1-b", "0", strings.Repeat("a", 64)} {
		if err := ValidatePublishedFSID(id); err != nil {
			t.Fatalf("ValidatePublishedFSID(%q) = %v, want nil", id, err)
		}
	}
	for _, id := range []string{"", " A", "A ", "a b", "-a", "_a", "a.b", "\u00e9", strings.Repeat("a", 65)} {
		if err := ValidatePublishedFSID(id); err == nil {
			t.Fatalf("ValidatePublishedFSID(%q) succeeded, want error", id)
		}
	}
}

func TestFSBindingStateRoundTripStrictAndPermissions(t *testing.T) {
	runtimeDir := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
	t.Setenv("TMPDIR", runtimeDir)
	scope := strings.Repeat("a", 64)

	if binding, err := ReadFSBinding(scope); err != nil || binding != nil {
		t.Fatalf("ReadFSBinding absent = (%+v, %v), want nil", binding, err)
	}
	want := FSBinding{Path: "/deps/go", FSID: "drive_a"}
	if err := WriteFSBinding(scope, want); err != nil {
		t.Fatalf("WriteFSBinding: %v", err)
	}
	path, err := fsBindingsPath(scope)
	if err != nil {
		t.Fatalf("fsBindingsPath: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat state file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("state file mode = %o, want 600", info.Mode().Perm())
	}
	got, err := ReadFSBinding(scope)
	if err != nil || got == nil || *got != want {
		t.Fatalf("ReadFSBinding = (%+v, %v), want %+v", got, err, want)
	}

	next := FSBinding{Path: "/other/tool", FSID: "B"}
	if err := WriteFSBinding(scope, next); err != nil {
		t.Fatalf("WriteFSBinding replace: %v", err)
	}
	got, err = ReadFSBinding(scope)
	if err != nil || got == nil || *got != next {
		t.Fatalf("ReadFSBinding after replace = (%+v, %v), want %+v", got, err, next)
	}

	for name, payload := range map[string]string{
		"unknown field": `{"version":1,"kind":"published_fs","binding":{"path":"/a","fs_id":"A"},"extra":true}` + "\n",
		"trailing data": `{"version":1,"kind":"published_fs","binding":{"path":"/a","fs_id":"A"}} {}` + "\n",
		"empty":         "",
		"null":          "null\n",
		"bad version":   `{"version":2,"kind":"published_fs","binding":{"path":"/a","fs_id":"A"}}` + "\n",
		"bad kind":      `{"version":1,"kind":"other","binding":{"path":"/a","fs_id":"A"}}` + "\n",
		"no binding":    `{"version":1,"kind":"published_fs"}` + "\n",
		"bad path":      `{"version":1,"kind":"published_fs","binding":{"path":"/a/","fs_id":"A"}}` + "\n",
		"bad fs_id":     `{"version":1,"kind":"published_fs","binding":{"path":"/a","fs_id":"A B"}}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(payload), 0o600); err != nil {
				t.Fatalf("write malformed state: %v", err)
			}
			if got, err := ReadFSBinding(scope); err == nil {
				t.Fatalf("ReadFSBinding malformed = (%+v, nil), want error", got)
			}
		})
	}

	if err := RemoveFSBinding(scope); err != nil {
		t.Fatalf("RemoveFSBinding: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("state file still exists after remove: %v", err)
	}
	if err := RemoveFSBinding(scope); err != nil {
		t.Fatalf("RemoveFSBinding idempotent: %v", err)
	}

	if err := WriteToolMounts(scope, map[string]string{"/old": "layer_01j00000000000000000000001"}); err != nil {
		t.Fatalf("WriteToolMounts: %v", err)
	}
	if got, err := ReadFSBinding(scope); err != nil || got != nil {
		t.Fatalf("ReadFSBinding read legacy tool state = (%+v, %v), want nil", got, err)
	}
	if _, err := os.Stat(filepath.Join(runtimeDir, "drive9-fs-bindings-"+scope+".json")); !os.IsNotExist(err) {
		t.Fatalf("legacy state created fs binding file: %v", err)
	}
	if _, err := fsBindingsPath("short"); err == nil {
		t.Fatal("fsBindingsPath accepted short scope")
	}
}
