package publishedfs

import (
	"strings"
	"testing"
)

func TestValidateID(t *testing.T) {
	for _, id := range []string{"tnt_abc", "A", "a-b", "a_1", "0", strings.Repeat("a", 64)} {
		if err := ValidateID(id); err != nil {
			t.Errorf("ValidateID(%q): %v", id, err)
		}
	}
	for _, id := range []string{
		"", "  A  ", ".", "..", "a/b", "a\\b", "a\nb", "-A", "--help", "_A",
		"a.b", "a b", "a@b", "a\x7fb", "é", strings.Repeat("a", 65),
	} {
		if err := ValidateID(id); err == nil {
			t.Errorf("ValidateID(%q) succeeded", id)
		}
	}
}

func TestRequestAndRestoreIDs(t *testing.T) {
	const id = "12345678-1234-4234-a234-123456789abc"
	if err := ValidateRequestID(id); err != nil {
		t.Fatal(err)
	}
	restore, err := RestoreIDForRequest(id)
	if err != nil || restore != "rs_1234567812344234a234123456789abc" {
		t.Fatalf("restore=%q err=%v", restore, err)
	}
	if err := ValidateRestoreID(restore); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "12345678-1234-1234-a234-123456789abc", "12345678-1234-4234-7234-123456789ABC", "12345678-1234-4234-a234-123456789abc/x"} {
		if err := ValidateRequestID(bad); err == nil {
			t.Errorf("ValidateRequestID(%q) succeeded", bad)
		}
	}
	for _, bad := range []string{"rs_1234", "rs_1234567812344234a234123456789ABC"} {
		if err := ValidateRestoreID(bad); err == nil {
			t.Errorf("ValidateRestoreID(%q) succeeded", bad)
		}
	}
	generated, err := NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateRequestID(generated); err != nil {
		t.Fatalf("NewRequestID()=%q: %v", generated, err)
	}
}
