package fs

import "testing"

func TestHasPublishedFSIdentityRequiresExplicitVersion(t *testing.T) {
	if !HasPublishedFSIdentity("", "A") {
		t.Fatal("a response-stamped Published FS identity was not recognized")
	}
	if HasPublishedFSIdentity("published_file", "") {
		t.Fatal("an opaque main-view resource ID was mistaken for a Published FS identity")
	}
	if HasPublishedFSIdentity("opaque-1", "") {
		t.Fatal("a main-view resource ID was mistaken for a Published FS identity")
	}
}
