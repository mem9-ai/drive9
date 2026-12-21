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

func TestUpdateModeDoesNotTurnExpiredListingRowIntoCompleteMiss(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	dc := New(10 * time.Second)
	dc.now = func() time.Time { return now }

	dc.Put("/d", []fs.DirEntryInfo{
		{Name: "a.txt", Size: 10, Rev: 1, Mode: 0o644, HasMode: true},
		{Name: "b.txt", Size: 20, Rev: 1, Mode: 0o644, HasMode: true},
	})

	// Start a listing request while a.txt is cached (inFlight > 0).
	req := dc.BeginRequest("/d")

	// Chmod a.txt (mode-only stamp; does not extend FreshUntil).
	if !dc.UpdateMode("/d", "a.txt", 0o755, time.Time{}) {
		t.Fatal("UpdateMode on cached a.txt returned false")
	}

	// Advance clock past a.txt's original TTL so prune removes a.txt before the
	// older listing response arrives.
	now = now.Add(11 * time.Second)

	served := dc.PutListing("/d", []fs.DirEntryInfo{
		{Name: "a.txt", Size: 10, Rev: 1, Mode: 0o644, HasMode: true},
		{Name: "b.txt", Size: 20, Rev: 1, Mode: 0o644, HasMode: true},
	}, req)
	// a.txt must still appear in the served listing reply, must NOT be
	// installed with the stale 0644 mode, and Lookup must NOT report a false
	// LookupCompleteMiss (ENOENT).
	sawServedA := false
	for _, item := range served {
		if item.Name == "a.txt" {
			sawServedA = true
		}
	}
	if !sawServedA {
		t.Fatalf("served listing omitted live a.txt: %+v", served)
	}
	if item, kind := dc.LookupNamespace("/d", "a.txt"); kind == fs.LookupPositive || kind == fs.LookupCompleteMiss {
		t.Fatalf("LookupNamespace(/d, a.txt) = (%+v, %v), want partial/none miss (not stale positive or false complete-miss)", item, kind)
	}

	// Contrast: a genuine local Remove during an in-flight listing STILL keeps
	// the listing complete so the deleted name is reported absent.
	dc.Put("/rm", []fs.DirEntryInfo{
		{Name: "gone.txt", Size: 5, Rev: 1, Mode: 0o644, HasMode: true},
		{Name: "stay.txt", Size: 5, Rev: 1, Mode: 0o644, HasMode: true},
	})
	reqRm := dc.BeginRequest("/rm")
	dc.Remove("/rm", "gone.txt")
	dc.PutListing("/rm", []fs.DirEntryInfo{
		{Name: "gone.txt", Size: 5, Rev: 1, Mode: 0o644, HasMode: true},
		{Name: "stay.txt", Size: 5, Rev: 1, Mode: 0o644, HasMode: true},
	}, reqRm)
	if _, kind := dc.LookupNamespace("/rm", "gone.txt"); kind != fs.LookupCompleteMiss {
		t.Fatalf("LookupNamespace(/rm, gone.txt) after Remove = %v, want LookupCompleteMiss", kind)
	}

	// If a newer listing L2 supersedes L1 after an expired mode-stamped row,
	// L1 (staleInstall=true) must NOT serve the obsolete item from L1.
	dc.Put("/stale", []fs.DirEntryInfo{
		{Name: "a.txt", Size: 10, Rev: 1, Mode: 0o644, HasMode: true},
	})
	reqL1 := dc.BeginRequest("/stale")
	if !dc.UpdateMode("/stale", "a.txt", 0o755, time.Time{}) {
		t.Fatal("UpdateMode(/stale, a.txt) returned false")
	}
	now = now.Add(11 * time.Second)
	reqL2 := dc.BeginRequest("/stale")
	dc.PutListing("/stale", nil, reqL2)
	servedL1 := dc.PutListing("/stale", []fs.DirEntryInfo{
		{Name: "a.txt", Size: 10, Rev: 1, Mode: 0o644, HasMode: true},
	}, reqL1)
	if len(servedL1) != 0 {
		t.Fatalf("stale listing L1 served obsolete expired mode-stamped row after newer empty listing L2: %+v", servedL1)
	}
}
