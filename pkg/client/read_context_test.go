package client

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPublishedExtentPlanUsesExplicitFS(t *testing.T) {
	const path = "/deps/go/bin/go"
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != testPublishedPrefix+path || r.Header.Get("Authorization") != "Bearer C" || r.Header.Get(legacyReadContextHeader) != "" {
			t.Errorf("unexpected read %s", r.URL)
		}
		version := 1
		w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Dat9-Revision", "7")
		w.Header().Set("ETag", strconv.Quote("1"))
		plan := ExtentReadPlan{Size: 8, Revision: 7}
		block := ExtentReadPlanBlock{Length: 4, URL: fmt.Sprintf("http://%s/objects/version-%d", r.Host, version)}
		switch r.Header.Get("Range") {
		case "bytes=0-0":
			block.Length = 1
		case "bytes=0-":
			plan.NextOffset = 4
		case "bytes=4-":
			block.FileOffset = 4
		default:
			t.Errorf("unexpected range %q", r.Header.Get("Range"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		plan.Blocks = []ExtentReadPlanBlock{block}
		w.Header().Set("X-Dat9-Resource-ID", fmt.Sprintf("published_%d", version))
		w.Header().Set("X-Dat9-Content-Layout", "extent")
		w.WriteHeader(http.StatusPartialContent)
		_ = json.NewEncoder(w).Encode(plan)
	}))
	defer s.Close()

	ctx := context.Background()
	c := publishedClientForTest(t, s.URL, "C", testSmallDirFSID)
	page, err := c.GetExtentReadPlan(ctx, path, 0, -1)
	if err != nil || page == nil || page.NextOffset != 4 {
		t.Fatalf("published plan without handle = %+v, %v", page, err)
	}
	read, err := c.OpenPublishedRead(ctx, path, "published_1")
	if err != nil {
		t.Fatal(err)
	}
	first, err := read.GetExtentReadPlan(ctx, 0, -1)
	if err != nil || first == nil || first.NextOffset != 4 || len(first.Blocks) != 1 || !strings.HasSuffix(first.Blocks[0].URL, "/version-1") {
		t.Fatalf("first page = %+v, %v", first, err)
	}
	next, err := read.GetExtentReadPlan(ctx, first.NextOffset, -1)
	if err != nil || next == nil || next.NextOffset != 0 || len(next.Blocks) != 1 || !strings.HasSuffix(next.Blocks[0].URL, "/version-1") {
		t.Fatalf("continuation on explicit FS ID = %+v, %v", next, err)
	}
	page, err = c.GetExtentReadPlan(ctx, path, first.NextOffset, -1)
	if err != nil || page == nil || len(page.Blocks) != 1 || page.Blocks[0].FileOffset != 4 {
		t.Fatalf("published continuation without handle = %+v, %v", page, err)
	}
}

func TestPublishedExtentStreamAndDownloadKeepSelection(t *testing.T) {
	const path = "/deps/go/bin/go"
	versions := map[int32]string{1: "aaaabbbbcccc", 2: "DDDDEEEEFFFF"}
	for _, mode := range []string{"stream", "range", "parallel", "unread-open"} {
		t.Run(mode, func(t *testing.T) {
			var refreshed, continued atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				token := r.Header.Get(legacyReadContextHeader)
				if strings.HasPrefix(r.URL.Path, "/object/") {
					if token != "" || r.Header.Get("Authorization") != "" || r.Header.Get("If-Match") != "" || r.Header.Get("Range") == "" {
						t.Errorf("invalid object GET headers: %v", r.Header)
					}
					if strings.HasSuffix(r.URL.Path, "/expired") {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					version, err := strconv.ParseInt(strings.TrimPrefix(r.URL.Path, "/object/"), 10, 32)
					if err != nil {
						t.Errorf("bad object URL: %s", r.URL.Path)
						w.WriteHeader(http.StatusNotFound)
						return
					}
					http.ServeContent(w, r, "block", time.Time{}, strings.NewReader(versions[int32(version)]))
					return
				}
				consumer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
				fsID, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/v1/published-fs/"), "/")
				if token != "" || r.URL.Path != "/v1/published-fs/"+fsID+"/v1/fs"+path || (consumer != "B" && consumer != "C") || r.Header.Get("X-Dat9-Extent-Read-Plan") != "1" {
					t.Errorf("unexpected read: %s for %q", r.URL, consumer)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				start, end := int64(0), int64(11)
				if spec, ok := strings.CutPrefix(r.Header.Get("Range"), "bytes="); ok {
					lo, hi, _ := strings.Cut(spec, "-")
					start, _ = strconv.ParseInt(lo, 10, 64)
					if hi != "" {
						end, _ = strconv.ParseInt(hi, 10, 64)
					}
				}
				selected := int32(1)
				if fsID == "tnt_01arz3ndektsv4rrffq69g5faw" {
					selected = 2
				} else if fsID != testSmallDirFSID {
					t.Errorf("invalid FS ID %s", fsID)
				}
				w.Header().Set("X-Drive9-Published-FS-ID", fsID)
				first := r.Header.Get("If-Match") == ""
				objectPath := fmt.Sprintf("/object/%d", selected)
				if consumer == "C" && selected == 1 {
					if (mode != "unread-open" && first) || (mode == "unread-open" && start == 5 && !refreshed.Load()) {
						objectPath += "/expired"
					}
					if !first {
						if start == 4 || start >= 8 {
							continued.Store(true)
						}
						if start == 0 || (mode == "unread-open" && start == 5) {
							refreshed.Store(true)
						}
					}
				}
				etag := fmt.Sprintf(`"%d"`, selected)
				if !first && r.Header.Get("If-Match") != etag {
					t.Errorf("read did not keep the selected ETag: %q", r.Header.Get("If-Match"))
				}
				w.Header().Set("X-Dat9-Resource-ID", fmt.Sprintf("published_%d", selected))
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Dat9-Revision", "7")
				w.Header().Set("ETag", etag)
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				next := min((start/4+1)*4, end+1)
				plan := ExtentReadPlan{Size: 12, Blocks: []ExtentReadPlanBlock{{
					FileOffset: start, Length: next - start, BlockOffset: start,
					URL: "http://" + r.Host + objectPath,
				}}}
				if next <= end {
					plan.NextOffset = next
				}
				w.WriteHeader(http.StatusPartialContent)
				_ = json.NewEncoder(w).Encode(plan)
			}))
			defer server.Close()

			ctx := context.Background()
			c := publishedClientForTest(t, server.URL, "C", testSmallDirFSID)
			var got []byte
			var err error
			want := versions[1]
			switch mode {
			case "stream":
				got, err = c.ReadCtx(ctx, path)
			case "range":
				got, err = c.ReadAtCtx(ctx, path, 0, 10)
				want = want[:10]
			case "parallel":
				dest := filepath.Join(t.TempDir(), "go")
				var summary *DownloadSummary
				summary, err = c.DownloadToFileWithSummary(ctx, path, dest, downloadParallelThreshold)
				if err == nil && (summary == nil || summary.Mode != "parallel_extent_blocks") {
					t.Fatalf("unexpected summary: %+v", summary)
				}
				if err == nil {
					got, err = os.ReadFile(dest)
				}
			case "unread-open":
				var file *PublishedRead
				file, err = c.OpenPublishedRead(ctx, path, "published_1")
				if err == nil {
					got = make([]byte, 7)
					_, err = file.ReadAt(ctx, got, 5)
				}
				want = want[5:]
			}
			if err != nil || sha256.Sum256(got) != sha256.Sum256([]byte(want)) {
				t.Fatalf("old selection = %q, %v, want %q", got, err, want)
			}
			if !continued.Load() || !refreshed.Load() {
				t.Fatalf("continued = %v, renewed = %v", continued.Load(), refreshed.Load())
			}
			for _, want := range []struct {
				consumer string
				version  int32
			}{{"B", 1}, {"C", 2}} {
				fsID := testSmallDirFSID
				if want.version == 2 {
					fsID = "tnt_01arz3ndektsv4rrffq69g5faw"
				}
				data, err := publishedClientForTest(t, server.URL, want.consumer, fsID).ReadCtx(ctx, path)
				if err != nil || sha256.Sum256(data) != sha256.Sum256([]byte(versions[want.version])) {
					t.Fatalf("fresh read on %s = %q, %v", want.consumer, data, err)
				}
			}
		})
	}
}

func TestPublishedSingleReauthorization(t *testing.T) {
	for _, mode := range []string{"success", "revision", "denied again", "deleted"} {
		t.Run(mode, func(t *testing.T) {
			var gets, objects atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Range") != "bytes=2-5" {
					t.Errorf("wrong range %q", r.Header.Get("Range"))
				}
				if r.URL.Path == "/object" {
					if r.Header.Get("Authorization") != "" || r.Header.Get("If-Match") != "" {
						t.Error("Drive credentials or validator reached object storage")
					}
					if objects.Add(1) == 1 || mode == "denied again" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					http.ServeContent(w, r, "object", time.Time{}, strings.NewReader("abcdefgh"))
					return
				}
				n := gets.Add(1)
				if n > 2 || n == 2 && r.Header.Get("If-Match") != `"opaque"` {
					t.Errorf("unexpected reauthorization %d", n)
				}
				if n == 2 && mode == "deleted" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
				w.Header().Set("X-Dat9-Resource-ID", "resource")
				w.Header().Set("X-Dat9-Revision", "1")
				if n == 2 && mode == "revision" {
					w.Header().Set("X-Dat9-Revision", "2")
				}
				w.Header().Set("ETag", `"opaque"`)
				w.Header().Set("Location", "http://"+r.Host+"/object")
				w.Header().Set("X-FS-URL-Expires-At", time.Now().UTC().Add(time.Minute).Format(time.RFC3339))
				w.WriteHeader(http.StatusFound)
			}))
			defer s.Close()
			c := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID)
			data, err := c.ReadAtCtx(t.Context(), "/file", 2, 4)
			if gets.Load() != 2 || mode == "success" && (err != nil || string(data) != "cdef") ||
				mode != "success" && err == nil || (mode == "revision" || mode == "deleted") && objects.Load() != 1 {
				t.Fatalf("gets=%d objects=%d data=%q err=%v", gets.Load(), objects.Load(), data, err)
			}
		})
	}
}

func TestPublishedExtentRefreshCannotReplaceData(t *testing.T) {
	for _, mode := range []string{"hole", "split hole", "split forbidden", "valid"} {
		t.Run(mode, func(t *testing.T) {
			var calls, objects atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/block" {
					if objects.Add(1) == 1 || mode == "split forbidden" && r.Header.Get("Range") == "bytes=2-3" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					http.ServeContent(w, r, "block", time.Time{}, strings.NewReader("abcd"))
					return
				}
				n := calls.Add(1)
				if n > 2 || n == 2 && r.Header.Get("If-Match") != `"v1"` {
					t.Errorf("unexpected request %d, If-Match=%q", n, r.Header.Get("If-Match"))
				}
				w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
				w.Header().Set("X-Dat9-Resource-ID", "resource")
				w.Header().Set("X-Dat9-Revision", "1")
				w.Header().Set("ETag", `"v1"`)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				w.WriteHeader(http.StatusPartialContent)
				url := "http://" + r.Host + "/block"
				plan := ExtentReadPlan{Size: 4, URLExpiresAt: time.Now().UTC().Add(time.Minute).Format(time.RFC3339),
					Blocks: []ExtentReadPlanBlock{{Length: 4, URL: url}}}
				if n > 1 {
					switch mode {
					case "hole":
						plan.Blocks = []ExtentReadPlanBlock{{Length: 4, Zero: true}}
					case "split hole", "split forbidden":
						last := ExtentReadPlanBlock{FileOffset: 2, Length: 2, BlockOffset: 2, URL: url}
						if mode == "split hole" {
							last.Zero, last.URL = true, ""
						}
						plan.Blocks = []ExtentReadPlanBlock{{Length: 2, URL: url}, last}
					}
				}
				_ = json.NewEncoder(w).Encode(plan)
			}))
			defer s.Close()
			c := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID)
			got, err := c.ReadAtCtx(t.Context(), "/tool", 0, 4)
			if calls.Load() != 2 || mode == "valid" && (err != nil || string(got) != "abcd") ||
				mode != "valid" && err == nil {
				t.Fatalf("refresh: calls=%d objects=%d bytes=%q err=%v", calls.Load(), objects.Load(), got, err)
			}
		})
	}
}

func TestPublishedByteBounds(t *testing.T) {
	for _, tc := range []struct {
		name, span, payload string
		status              int
		chunked, whole      bool
		want                string
	}{
		{"exact", "bytes 0-7/8", "abcdefgh", 206, false, false, "abcdefgh"},
		{"early end", "bytes 0-3/8", "abcd", 206, false, false, ""},
		{"clipped EOF", "bytes 0-3/4", "abcd", 206, false, false, "abcd"},
		{"truncated", "bytes 0-7/8", "abcd", 206, true, false, ""},
		{"length conflict", "bytes 0-7/8", "abcdefghi", 206, false, false, ""},
		{"in-file 416", "bytes */8", "", 416, false, false, ""},
		{"bad 416", "", "", 416, false, false, ""},
		{"no total", "", "abcd", 200, true, true, ""},
		{"ignored range", "", "abcdefghi", 200, false, false, "abcdefgh"},
		{"full GET partial response", "bytes 0-3/8", "abcd", 206, false, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
				w.Header().Set("X-Dat9-Resource-ID", "resource")
				w.Header().Set("X-Dat9-Revision", "5")
				w.Header().Set("ETag", `"opaque"`)
				if tc.span != "" {
					w.Header().Set("Content-Range", tc.span)
				}
				w.WriteHeader(tc.status)
				if tc.chunked {
					w.(http.Flusher).Flush()
				}
				_, _ = io.WriteString(w, tc.payload)
			}))
			defer s.Close()
			c := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID)
			var got []byte
			var err error
			if tc.whole {
				got, err = c.ReadCtx(t.Context(), "/tool")
			} else {
				got, err = c.ReadAtCtx(t.Context(), "/tool", 0, 8)
			}
			if tc.want == "" && err == nil || tc.want != "" && (err != nil || string(got) != tc.want) {
				t.Fatalf("read %q, err=%v, want %q or error for invalid data", got, err, tc.want)
			}
		})
	}
}

func TestPublishedExtentContinuationPinsSizeAndRevision(t *testing.T) {
	for _, fault := range []string{"changed size", "changed revision", "missing revision", "wrong media", "trailing JSON"} {
		t.Run(fault, func(t *testing.T) {
			var pages atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				page := pages.Add(1)
				w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
				w.Header().Set("X-Dat9-Resource-ID", "published_x")
				w.Header().Set("X-Dat9-Revision", "7")
				w.Header().Set("ETag", `"opaque"`)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				plan := ExtentReadPlan{Size: 8, NextOffset: 4, Blocks: []ExtentReadPlanBlock{{Length: 4, Zero: true}}}
				if page > 1 {
					if page != 2 || r.Header.Get("If-Match") != `"opaque"` {
						t.Errorf("unexpected continuation %d", page)
					}
					plan.NextOffset = 0
					plan.Blocks[0].FileOffset = 4
					switch fault {
					case "changed size":
						plan.Size = 6
						plan.Blocks[0].Length = 2
					case "changed revision":
						w.Header().Set("X-Dat9-Revision", "8")
					case "missing revision":
						w.Header().Del("X-Dat9-Revision")
					case "wrong media":
						w.Header().Set("Content-Type", "application/octet-stream")
					}
				}
				w.WriteHeader(206)
				_ = json.NewEncoder(w).Encode(plan)
				if fault == "trailing JSON" && page == 2 {
					_, _ = io.WriteString(w, "{}")
				}
			}))
			defer s.Close()
			c := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID)
			if got, err := c.ReadCtx(t.Context(), "/tool"); err == nil || pages.Load() != 2 {
				t.Fatalf("stream read %d bytes from %d pages, err=%v", len(got), pages.Load(), err)
			}
			pages.Store(0)
			if err := c.DownloadToFile(t.Context(), "/tool", filepath.Join(t.TempDir(), "output"), downloadParallelThreshold); err == nil || pages.Load() != 2 {
				t.Fatalf("parallel download: pages=%d err=%v", pages.Load(), err)
			}
		})
	}
}

func TestPublishedReadRejectsChangedFileOrValidator(t *testing.T) {
	for _, outcome := range []string{"changed identity", "changed validator", "changed total", "failed precondition"} {
		t.Run(outcome, func(t *testing.T) {
			var reads atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				headers := w.Header()
				headers.Set("X-Dat9-Resource-ID", "published_file1")
				headers.Set("X-Dat9-Revision", "7")
				headers.Set("ETag", `"validator"`)
				headers.Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
				if reads.Add(1) == 1 {
					w.Header().Set("Content-Range", "bytes 0-0/4")
					w.WriteHeader(http.StatusPartialContent)
					_, _ = io.WriteString(w, "a")
					return
				}
				if r.Header.Get("If-Match") != strconv.Quote("validator") || r.Header.Get(legacyReadContextHeader) != "" {
					t.Errorf("read failed to reuse the context")
				}
				switch outcome {
				case "changed identity":
					headers.Set("X-Dat9-Resource-ID", "published_file2")
				case "changed validator":
					headers.Set("ETag", strconv.Quote("different"))
				case "failed precondition":
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				if outcome == "changed total" {
					w.Header().Set("Content-Range", "bytes 2-3/9")
				} else {
					w.Header().Set("Content-Range", "bytes 2-3/4")
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "zz")
			}))
			defer s.Close()
			ctx := context.Background()
			read, err := publishedClientForTest(t, s.URL, "C", testSmallDirFSID).OpenPublishedRead(ctx, "/deps/go/bin/go", "published_file1")
			if err != nil {
				t.Fatal(err)
			}
			n, err := read.ReadAt(ctx, make([]byte, 2), 2)
			if n != 0 || !errors.Is(err, ErrReadContext) || reads.Load() != 2 {
				t.Fatalf("invalid continuation returned %d bytes, %v in %d requests", n, err, reads.Load())
			}
		})
	}
}
