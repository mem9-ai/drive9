package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestOpenPublishedReadRangeInlineSeed(t *testing.T) {
	for _, tc := range []struct {
		name, contentRange, body, validator, want string
		status                                    int
		length, size                              int64
	}{
		{"prefix", "bytes 0-1/4", "ab", `"v1"`, "ab", 206, 2, 4},
		{"complete", "", "abcd", `"v1"`, "abcd", 200, 4, 4},
		{"range ignored", "", "abcd", `"v1"`, "", 200, 2, 4},
		{"wrong total", "bytes 0-1/6", "ab", `"v1"`, "", 206, 2, 4},
		{"short", "bytes 0-1/4", "a", `"v1"`, "", 206, 2, 4},
		{"oversize", "bytes 0-1/4", "abc", `"v1"`, "", 206, 2, 4},
		{"unversioned", "bytes 0-1/4", "ab", "", "", 206, 2, 4},
		{"empty", "bytes */0", "", `"v1"`, "", 416, 0, 0},
		{"nonempty rejected range", "bytes */4", "", `"v1"`, "", 416, 2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var driveGets atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := driveGets.Add(1)
				w.Header().Set("X-Dat9-Resource-ID", "published_L1")
				w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
				w.Header().Set("X-Dat9-Revision", "1")
				w.Header().Set("ETag", tc.validator)
				if call == 1 {
					if r.Header.Get(legacyReadContextHeader) != "" ||
						r.Header.Get("Range") != fmt.Sprintf("bytes=0-%d", max(0, tc.length-1)) {
						t.Errorf("initial request headers: %v", r.Header)
					}
					w.Header().Set("Content-Range", tc.contentRange)
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
					return
				}
				if r.Header.Get(legacyReadContextHeader) != "" || r.Header.Get("If-Match") != tc.validator ||
					r.Header.Get("Range") != "bytes=2-3" {
					t.Errorf("pinned request headers: %v", r.Header)
				}
				w.Header().Set("Content-Range", "bytes 2-3/4")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "cd")
			}))
			defer s.Close()
			read, seed, err := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID).OpenPublishedReadRange(t.Context(), "/tool", "published_L1", tc.size, tc.length)
			if tc.name == "wrong total" || tc.validator == "" || tc.status == http.StatusRequestedRangeNotSatisfiable && tc.size > 0 {
				if err == nil || read != nil || driveGets.Load() != 1 {
					t.Fatalf("invalid range opened: read=%v, err=%v, gets=%d", read, err, driveGets.Load())
				}
				return
			}
			if err != nil || read == nil || string(seed.Inline) != tc.want || driveGets.Load() != 1 {
				t.Fatalf("open: read=%v, inline=%q, err=%v, gets=%d", read, seed.Inline, err, driveGets.Load())
			}
			if tc.size > 0 {
				dst := make([]byte, 2)
				if n, err := read.ReadAt(t.Context(), dst, 2); n != 2 || err != nil || string(dst) != "cd" {
					t.Fatalf("pinned read after open: n=%d, data=%q, err=%v", n, dst, err)
				}
			}
		})
	}
}

func TestPublishedReadRangeSeedsBoundedExtentPage(t *testing.T) {
	const expiry = "2026-12-10T12:00:00Z"
	var driveGets atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := driveGets.Add(1)
		token, tag := r.Header.Get(legacyReadContextHeader), r.Header.Get("If-Match")
		start := int64(0)
		wantRange := "bytes=0-3"
		if call > 1 {
			// Continuations after rebinding still select the original object.
			start, wantRange = 4, "bytes=4-7"
		}
		if r.Header.Get("X-Dat9-Extent-Read-Plan") != "1" || r.Header.Get("Range") != wantRange ||
			(call == 1 && (token != "" || tag != "")) || (call > 1 && (token != "" || tag != `"L1"`)) {
			t.Errorf("plan request %d: %v", call, r.Header)
		}
		w.Header().Set("X-Dat9-Resource-ID", "published_L1")
		w.Header().Set("X-Dat9-Content-Layout", string(ContentLayoutExtent))
		w.Header().Set("ETag", `"L1"`)
		w.Header().Set("X-Dat9-Revision", "1")
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
		w.WriteHeader(http.StatusPartialContent)
		switch call {
		case 3:
			_, _ = io.WriteString(w, strings.Repeat(" ", maxPublishedExtentPlanBytes+1))
		case 4:
			_, _ = io.WriteString(w, `{"size":8,"blocks":[{"file_offset":4,"length":4,"url":"http://person:credential@object.test/block"}]}`)
		default:
			_ = json.NewEncoder(w).Encode(ExtentReadPlan{Size: 8, URLExpiresAt: expiry, Blocks: []ExtentReadPlanBlock{
				{FileOffset: start, Length: 4, URL: "http://object.test/selected-L1"},
			}})
		}
	}))
	defer s.Close()

	read, seed, err := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID).OpenPublishedReadRange(t.Context(), "/tool", "published_L1", 8, 4)
	if err != nil || read == nil || !read.IsExtent() || seed.Plan == nil || seed.Plan.URLExpiresAt != expiry {
		t.Fatalf("open extent seed=%+v, err=%v", seed, err)
	}
	plan, err := read.GetExtentReadPlanBounded(t.Context(), 4, 7)
	if err != nil || plan.Blocks[0].FileOffset != 4 || !strings.HasSuffix(plan.Blocks[0].URL, "/selected-L1") {
		t.Fatalf("pinned continuation=%+v, err=%v", plan, err)
	}
	if _, err := read.GetExtentReadPlanBounded(t.Context(), 4, 7); !errors.Is(err, ErrExtentReadPlanTooLarge) {
		t.Fatalf("oversize plan error=%v", err)
	}
	if _, err := read.GetExtentReadPlanBounded(t.Context(), 4, 7); err == nil {
		t.Fatal("accepted an object URL with user credentials")
	}
}

func TestPublishedReadRedirectUsesOnlyObjectRange(t *testing.T) {
	const expiry = "2026-12-10T12:00:00Z"
	var driveGets, objectGets atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/object" {
			if r.Header.Get("Authorization") != "" || r.Header.Get(legacyReadContextHeader) != "" ||
				r.Header.Get("If-Match") != "" || r.Header.Get("Range") != "bytes=2-3" {
				t.Errorf("object request headers: %v", r.Header)
			}
			if objectGets.Add(1) == 1 {
				w.Header().Set("Content-Range", "bytes 2-3/4")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "cd")
			} else {
				w.WriteHeader(http.StatusForbidden)
			}
			return
		}
		driveGets.Add(1)
		w.Header().Set("X-Dat9-Resource-ID", "published_L1")
		w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
		w.Header().Set("ETag", `"L1"`)
		w.Header().Set("X-Dat9-Revision", "1")
		w.Header().Set("X-FS-URL-Expires-At", expiry)
		w.Header().Set("Location", "http://"+r.Host+"/object")
		w.WriteHeader(http.StatusFound)
	}))
	defer s.Close()

	read, seed, err := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID).OpenPublishedReadRange(t.Context(), "/tool", "published_L1", 4, 1)
	if err != nil || seed.Redirect == nil || seed.Redirect.URLExpiresAt != expiry || objectGets.Load() != 0 {
		t.Fatalf("redirect seed = %+v, %v; object GETs=%d", seed.Redirect, err, objectGets.Load())
	}
	dst := make([]byte, 2)
	if n, err := read.ReadAtRedirect(t.Context(), dst, 2, seed.Redirect); n != 2 || err != nil || string(dst) != "cd" {
		t.Fatalf("object read: n=%d data=%q err=%v", n, dst, err)
	}
	anotherRead := *read
	if _, err := anotherRead.ReadAtRedirect(t.Context(), dst, 2, seed.Redirect); err == nil || objectGets.Load() != 1 {
		t.Fatalf("mismatched redirect: %v, object GETs=%d", err, objectGets.Load())
	}
	if _, err := read.ReadAtRedirect(t.Context(), dst, 2, seed.Redirect); !IsPresignExpired(err) {
		t.Fatalf("expired object result=%v", err)
	}
	if driveGets.Load() != 1 || objectGets.Load() != 2 {
		t.Fatalf("GETs: Drive9=%d object=%d", driveGets.Load(), objectGets.Load())
	}
}

func TestOpenPublishedReadRangeEmptyRequiresSelectedFS(t *testing.T) {
	for _, fsID := range []string{"", "tnt_01arz3ndektsv4rrffq69g5faw"} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Dat9-Resource-ID", "published_L1")
			w.Header().Set("X-Dat9-Revision", "1")
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Content-Range", "bytes */0")
			if fsID != "" {
				w.Header().Set("X-Drive9-Published-FS-ID", fsID)
			}
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		}))
		t.Cleanup(s.Close)
		read, _, err := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID).OpenPublishedReadRange(t.Context(), "/empty", "published_L1", 0, 0)
		if read != nil || !errors.Is(err, ErrInvalidViewRequest) {
			t.Fatalf("fsID=%q read=%v err=%v", fsID, read, err)
		}
	}
}
