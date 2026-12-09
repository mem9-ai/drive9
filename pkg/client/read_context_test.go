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

func TestPublishedExtentPlanRequiresReadHandle(t *testing.T) {
	const path = "/deps/go/bin/go"
	var switched atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/fs"+path || r.Header.Get("Authorization") != "Bearer C" {
			t.Errorf("unexpected published read: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		version, token := 1, "C-1"
		switch r.Header.Get(readContextHeader) {
		case "new":
			if switched.Load() {
				version, token = 2, "C-2"
			}
		case "C-1":
			token = "C-1-reissued"
		default:
			t.Errorf("unexpected context %q", r.Header.Get(readContextHeader))
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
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
		w.Header().Set(readContextHeader, token)
		w.Header().Set("X-Dat9-Resource-ID", fmt.Sprintf("bound_%d", version))
		w.Header().Set("X-Dat9-Content-Layout", "extent")
		w.WriteHeader(http.StatusPartialContent)
		_ = json.NewEncoder(w).Encode(plan)
	}))
	defer s.Close()

	ctx := context.Background()
	c := New(s.URL, "C")
	page, err := c.GetExtentReadPlan(ctx, path, 0, -1)
	if page != nil || !errors.Is(err, ErrReadContext) {
		t.Fatalf("published plan without handle = %+v, %v", page, err)
	}
	read, err := c.OpenPublishedRead(ctx, path, "bound_1")
	if err != nil {
		t.Fatal(err)
	}
	first, err := read.GetExtentReadPlan(ctx, 0, -1)
	if err != nil || first == nil || first.NextOffset != 4 || len(first.Blocks) != 1 || !strings.HasSuffix(first.Blocks[0].URL, "/version-1") {
		t.Fatalf("first page = %+v, %v", first, err)
	}
	switched.Store(true)
	next, err := read.GetExtentReadPlan(ctx, first.NextOffset, -1)
	if err != nil || next == nil || next.NextOffset != 0 || len(next.Blocks) != 1 || !strings.HasSuffix(next.Blocks[0].URL, "/version-1") {
		t.Fatalf("continuation after switch = %+v, %v", next, err)
	}
	page, err = c.GetExtentReadPlan(ctx, path, first.NextOffset, -1)
	if page != nil || !errors.Is(err, ErrReadContext) {
		t.Fatalf("published continuation without handle = %+v, %v", page, err)
	}
}

func TestPublishedExtentStreamAndDownloadKeepSelection(t *testing.T) {
	const path = "/deps/go/bin/go"
	versions := map[int32]string{1: "aaaabbbbcccc", 2: "DDDDEEEEFFFF"}
	for _, mode := range []string{"stream", "range", "parallel", "unread-open"} {
		t.Run(mode, func(t *testing.T) {
			var switched, refreshed, continued atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				token := r.Header.Get(readContextHeader)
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
				if r.URL.Path != "/v1/fs"+path || (consumer != "B" && consumer != "C") || r.Header.Get("X-Dat9-Extent-Read-Plan") != "1" {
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
				if token == "new" && consumer == "C" && switched.Load() {
					selected = 2
				} else if token != "new" {
					switch token {
					case consumer + "-1":
					case consumer + "-2":
						selected = 2
					default:
						t.Errorf("read changed context to %q", token)
						w.WriteHeader(http.StatusPreconditionFailed)
						return
					}
				}
				objectPath := fmt.Sprintf("/object/%d", selected)
				if consumer == "C" && selected == 1 {
					if (mode != "unread-open" && token == "new") || (mode == "unread-open" && start == 5 && !refreshed.Load()) {
						objectPath += "/expired"
					}
					if token != "new" {
						if start == 4 || start >= 8 {
							continued.Store(true)
						}
						if start == 0 || (mode == "unread-open" && start == 5) {
							refreshed.Store(true)
						}
					}
					if mode != "unread-open" {
						switched.Store(true)
					}
				}
				etag := fmt.Sprintf(`"%d"`, selected)
				if token != "new" && r.Header.Get("If-Match") != etag {
					t.Errorf("read did not keep the selected ETag: %q", r.Header.Get("If-Match"))
				}
				replyToken := fmt.Sprintf("%s-%d", consumer, selected)
				if token != "new" {
					replyToken += "-reissued"
				}
				w.Header().Set(readContextHeader, replyToken)
				w.Header().Set("X-Dat9-Resource-ID", fmt.Sprintf("bound_%d", selected))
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
			c := New(server.URL, "C")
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
				file, err = c.OpenPublishedRead(ctx, path, "bound_1")
				if err == nil {
					switched.Store(true)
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
				data, err := New(server.URL, want.consumer).ReadCtx(ctx, path)
				if err != nil || sha256.Sum256(data) != sha256.Sum256([]byte(versions[want.version])) {
					t.Fatalf("fresh read on %s = %q, %v", want.consumer, data, err)
				}
			}
		})
	}
}

func TestPublishedReadRejectsChangedFileOrExpiredContext(t *testing.T) {
	for _, outcome := range []string{"changed identity", "missing context", "expired context"} {
		t.Run(outcome, func(t *testing.T) {
			var reads atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				headers := w.Header()
				headers.Set("X-Dat9-Resource-ID", "bound_file1")
				headers.Set("X-Dat9-Revision", "7")
				headers.Set("ETag", `"validator"`)
				headers.Set(readContextHeader, "opaque-context")
				if reads.Add(1) == 1 {
					w.Header().Set("Content-Range", "bytes 0-0/4")
					w.WriteHeader(http.StatusPartialContent)
					_, _ = io.WriteString(w, "a")
					return
				}
				if r.Header.Get(readContextHeader) != "opaque-context" {
					t.Errorf("read failed to reuse the context")
				}
				switch outcome {
				case "changed identity":
					headers.Set("X-Dat9-Resource-ID", "bound_file2")
				case "missing context":
					headers.Del(readContextHeader)
				case "expired context":
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				w.Header().Set("Content-Range", "bytes 2-3/4")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "zz")
			}))
			defer s.Close()
			ctx := context.Background()
			read, err := New(s.URL, "C").OpenPublishedRead(ctx, "/deps/go/bin/go", "bound_file1")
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
