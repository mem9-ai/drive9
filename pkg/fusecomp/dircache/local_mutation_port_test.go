package dircache

// A row this mount wrote keeps its provenance through the cache: the
// namespace lookup hands LocalMutation back to the terminal's trust gate.

import (
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestLocalMutationRowKeepsProvenance(t *testing.T) {
	dc := New(time.Minute)
	dc.Upsert("/", fs.DirEntryInfo{Name: "local.txt", Size: 5, LocalMutation: true})
	item, kind := dc.LookupNamespace("/", "local.txt")
	if kind != fs.LookupPositive || !item.LocalMutation || item.Size != 5 {
		t.Fatalf("row = %+v kind=%v, want the local provenance preserved", item, kind)
	}
	// A listing observation carries no provenance.
	dc.Upsert("/", fs.DirEntryInfo{Name: "listed.txt", Size: 7})
	if item, _ := dc.LookupNamespace("/", "listed.txt"); item.LocalMutation {
		t.Fatalf("listing row = %+v, want no local provenance", item)
	}
}

func TestUpdateModePreservesLocalMutationAndFreshUntil(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	dc := New(10 * time.Second)
	dc.now = func() time.Time { return now }

	// Listing-derived row: LocalMutation=false and TTL deadline set.
	dc.Put("/d", []fs.DirEntryInfo{
		{Name: "listed.txt", Size: 10, Rev: 1, Mode: 0o644, HasMode: true},
	})
	if !dc.UpdateMode("/d", "listed.txt", 0o755, time.Time{}) {
		t.Fatal("UpdateMode on cached listing row returned false")
	}
	item, kind := dc.LookupNamespace("/d", "listed.txt")
	if kind != fs.LookupPositive || item.Mode != 0o755 || !item.HasMode {
		t.Fatalf("after UpdateMode: item=%+v kind=%v, want mode 0755", item, kind)
	}
	if item.LocalMutation {
		t.Fatalf("UpdateMode promoted listing row to LocalMutation=true: %+v", item)
	}
	if item.FreshUntil.IsZero() {
		t.Fatalf("UpdateMode cleared FreshUntil on listing row: %+v", item)
	}
	// Advancing clock past TTL must still expire the listing row.
	now = now.Add(11 * time.Second)
	if _, kind := dc.LookupNamespace("/d", "listed.txt"); kind != fs.LookupNone {
		t.Fatalf("listing row survived past TTL after UpdateMode: kind=%v", kind)
	}

	// LocalMutation row keeps LocalMutation=true and no deadline.
	dc.Upsert("/d", fs.DirEntryInfo{Name: "local.txt", Size: 5, Mode: 0o644, HasMode: true, LocalMutation: true})
	if !dc.UpdateMode("/d", "local.txt", 0o700, time.Time{}) {
		t.Fatal("UpdateMode on local row returned false")
	}
	now = now.Add(time.Hour)
	item, kind = dc.LookupNamespace("/d", "local.txt")
	if kind != fs.LookupPositive || !item.LocalMutation || item.Mode != 0o700 || !item.FreshUntil.IsZero() {
		t.Fatalf("local row after UpdateMode = (%+v, %v), want LocalMutation=true mode=0700 no deadline", item, kind)
	}

	// Absent entry returns false and does not create a positive row.
	if dc.UpdateMode("/d", "absent.txt", 0o755, time.Time{}) {
		t.Fatal("UpdateMode on absent entry returned true")
	}
	if _, kind := dc.LookupNamespace("/d", "absent.txt"); kind == fs.LookupPositive {
		t.Fatalf("UpdateMode created row for absent entry: kind=%v", kind)
	}
}
