package staging

import (
	"os"
	"path/filepath"
	"testing"
)

// A confirmed rename onto /b must not prune /b/f while an earlier unfinished
// intent /b -> /d still needs it as its unmigrated source.
func TestRecoverRenameIntentKeepsSourceOfOverlappingIntent(t *testing.T) {
	dir := t.TempDir()
	c, err := NewWriteBackCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Put("/b/f", []byte("B_PAYLOAD"), 9, PendingNew); err != nil {
		t.Fatal(err)
	}
	if _, err := c.BeginRenameIntent("/b", "/d"); err != nil {
		t.Fatal(err)
	}
	ri2, err := c.BeginRenameIntent("/clean", "/b")
	if err != nil {
		t.Fatal(err)
	}
	ri2.Complete()

	r, err := NewWriteBackCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	src, ok := r.GetMeta("/b/f")
	if !ok || src.Kind != PendingConflict {
		t.Fatalf("expected /b/f fenced, not pruned, got %+v (ok=%v)", src, ok)
	}
	if got, rerr := os.ReadFile(r.DatFile("/b/f")); rerr != nil || string(got) != "B_PAYLOAD" {
		t.Fatalf("expected /b/f payload preserved, got (%q,%v)", got, rerr)
	}
	dst, ok := r.GetMeta("/d/f")
	if !ok || dst.Kind != PendingConflict || !dst.WitnessOnly {
		t.Fatalf("expected /d/f conflict witness from unfinished /b -> /d, got %+v (ok=%v)", dst, ok)
	}
}

// A confirmed rename /s -> /d replaced the pre-intent /d/f remotely. Its dead
// pending chmod must not survive recovery; /d/f must become the witness
// derived from /s/f.
func TestRecoverRenameIntentPrunesReplacedChmodIncumbent(t *testing.T) {
	run := func(t *testing.T, readOnlyDuringComplete bool) {
		dir := t.TempDir()
		c, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Put("/s/f", []byte("SRC"), 3, PendingNew); err != nil {
			t.Fatal(err)
		}
		if _, installed, err := c.InstallPendingChmod("/d/f", 99, 0o750, 0); err != nil || !installed {
			t.Fatalf("InstallPendingChmod: installed=%v err=%v", installed, err)
		}
		ri, err := c.BeginRenameIntent("/s", "/d")
		if err != nil {
			t.Fatal(err)
		}
		if readOnlyDuringComplete {
			if err := os.Chmod(dir, 0o555); err != nil {
				t.Fatal(err)
			}
		}
		ri.Complete()
		if readOnlyDuringComplete {
			if err := os.Chmod(dir, 0o755); err != nil {
				t.Fatal(err)
			}
		}

		r, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		dst, ok := r.GetMeta("/d/f")
		if !ok || dst.Kind != PendingConflict || !dst.WitnessOnly {
			t.Fatalf("expected /d/f witness from /s/f, got %+v (ok=%v)", dst, ok)
		}
		if dst.ModeOutcomeUnknown || dst.Size == 99 || dst.HasLiveMode() {
			t.Fatalf("dead incumbent chmod leaked into /d/f witness: %+v", dst)
		}
		src, ok := r.GetMeta("/s/f")
		if !ok || src.Kind != PendingConflict {
			t.Fatalf("expected /s/f fenced, got %+v (ok=%v)", src, ok)
		}
		if intents, _ := filepath.Glob(filepath.Join(dir, "*.intent")); len(intents) != 0 {
			t.Fatalf("expected .intent removed after witness persisted, got %v", intents)
		}
	}
	t.Run("writable", func(t *testing.T) { run(t, false) })
	t.Run("read-only-complete", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permission faults")
		}
		run(t, true)
	})
}

// A sealed intent's source only covers entries written before the seal: a
// later-mount entry under its source prefix is not its unmigrated source.
func TestNeededAsIntentSourceIgnoresPostSealEntries(t *testing.T) {
	sealed := renameIntentRecord{SrcPrefix: "/b/", DstPrefix: "/d/", IntentGen: 5, CompletedGen: 10, RecoverySealed: true}
	if !neededAsIntentSource("/b/f", 7, sealed, 30) {
		t.Fatal("pre-seal entry must stay needed by the sealed intent")
	}
	if neededAsIntentSource("/b/f", 20, sealed, 30) {
		t.Fatal("post-seal entry must not be treated as the sealed intent's source")
	}
	unfinished := renameIntentRecord{SrcPrefix: "/b/", DstPrefix: "/d/", IntentGen: 5}
	if !neededAsIntentSource("/b/f", 20, unfinished, 30) {
		t.Fatal("an unfinished intent needs every entry under its source")
	}
	if neededAsIntentSource("/b/f", 7, renameIntentRecord{SrcPrefix: "/b/", DstPrefix: "/d/", IntentGen: 40}, 30) {
		t.Fatal("an intent begun after the confirmed rename completed cannot need the entry")
	}
	excluded := renameIntentRecord{SrcPrefix: "/a/", DstPrefix: "/z/", IntentGen: 5, ExcludeSrcExact: true}
	if neededAsIntentSource("/a", 7, excluded, 30) {
		t.Fatal("an excluded exact source belongs to a replacement")
	}
}
