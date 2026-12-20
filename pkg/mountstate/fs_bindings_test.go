package mountstate

import (
	"encoding/json"
	"os"
	"runtime"
	"testing"
)

func TestPublishedFSBindingsRejectLegacyLayerState(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX state file")
	}
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	if err := EnsureStateDir(); err != nil {
		t.Fatal(err)
	}
	const scope = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	legacy, err := legacyToolMountsPath(scope)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]string{"/deps": "layer_01j00000000000000000000001"})
	if err := os.WriteFile(legacy, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadPublishedFSBindings(scope); err == nil {
		t.Fatal("legacy published layer binding was interpreted as a Published FS binding")
	}
	// An explicitly empty legacy map names no binding and is safe to ignore.
	if err := os.WriteFile(legacy, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadPublishedFSBindings(scope); err != nil || got != nil {
		t.Fatalf("empty legacy state: %v %v", got, err)
	}
}

func TestPublishedFSBindingsAreTypedAndValidated(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX state file")
	}
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	const scope = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	if err := WritePublishedFSBindings(scope, map[string]string{"/deps": "tnt_A"}); err != nil {
		t.Fatal(err)
	}
	got, err := ReadPublishedFSBindings(scope)
	if err != nil || got["/deps"] != "tnt_A" {
		t.Fatalf("got=%v err=%v", got, err)
	}
	path, err := publishedFSBindingsPath(scope)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil || doc["version"] != float64(1) || doc["kind"] != "published_fs" {
		t.Fatalf("persisted=%s err=%v", raw, err)
	}
	for _, invalid := range []map[string]string{
		{"/": "tnt_A"}, {"relative": "tnt_A"}, {"/deps": ""}, {"/deps": " tnt_A"},
	} {
		if err := WritePublishedFSBindings(scope, invalid); err == nil {
			t.Errorf("accepted invalid bindings %v", invalid)
		}
	}
}
