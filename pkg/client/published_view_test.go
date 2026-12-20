package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPublishedFSOpaqueResourceIdentity(t *testing.T) {
	const fsID = "tenant-A"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead || r.URL.Path != "/v1/published-fs/"+fsID+"/v1/fs/file" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("X-Drive9-Published-FS-ID", fsID)
		w.Header().Set("X-Dat9-Resource-ID", "opaque-1")
		w.Header().Set("Content-Length", "3")
		w.Header().Set("X-Dat9-IsDir", "false")
	}))
	defer srv.Close()
	c, err := New(srv.URL, "consumer").WithPublishedFS(fsID)
	if err != nil {
		t.Fatal(err)
	}
	st, err := c.StatCtx(t.Context(), "/file")
	if err != nil {
		t.Fatal(err)
	}
	if st.ResourceID != "opaque-1" || st.PublishedFSID != fsID {
		t.Fatalf("stat=%+v", st)
	}
}

func TestPublishedSyntheticRootRequiresResourceIdentity(t *testing.T) {
	const fsID = "tenant-A"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Drive9-Published-FS-ID", fsID)
		w.Header().Set("X-Dat9-IsDir", "true")
		// Deliberately no X-Dat9-Resource-ID: the synthetic root HEAD must
		// not be accepted as an identity-bearing published response.
	}))
	defer srv.Close()
	c, err := New(srv.URL, "consumer").WithPublishedFS(fsID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.StatCtx(context.Background(), "/"); err == nil ||
		!strings.Contains(err.Error(), "missing published file identity") {
		t.Fatalf("synthetic root without resource id error = %v", err)
	}
}

func TestPublishedFSClient(t *testing.T) {
	const id = "tnt_01j00000000000000000000001"
	const prefix = "/deploy/v1/published-fs/" + id + "/v1/fs"
	var requests []string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		if r.Header.Get("Authorization") != "Bearer consumer" || r.Header.Get(legacyReadContextHeader) != "" {
			t.Errorf("invalid request credential/context for %s", r.URL.Path)
		}
		if !strings.HasPrefix(r.URL.Path, prefix) {
			t.Errorf("unexpected legacy request %q", r.URL)
			w.WriteHeader(500)
			return
		}
		w.Header().Set("X-Drive9-Published-FS-ID", id)
		w.Header().Set("X-Dat9-Resource-ID", "published_f")
		w.Header().Set("X-Dat9-Revision", "9")
		w.Header().Set("ETag", `"f"`)
		switch path := strings.TrimPrefix(r.URL.Path, prefix); {
		case path == "/gone":
			w.Header().Del("X-Drive9-Published-FS-ID")
			w.WriteHeader(404)
		case path == "/missing":
			w.Header().Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
			w.WriteHeader(404)
		case path == "/wrong":
			w.Header().Set("X-Drive9-Published-FS-ID", "wrong")
		case r.Method == http.MethodHead:
			w.Header().Set("X-Dat9-IsDir", "true")
		case r.URL.Query().Has("lookup"):
			next, name := "opaque+/cursor", "first"
			if r.URL.Query().Get("after") == next {
				next, name = "", "second"
			}
			if r.URL.Query().Get("limit") != "128" {
				t.Errorf("missing page size: %s", r.URL)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entry":   FileInfo{Name: "dir", ResourceID: "published_d", IsDir: true, HasMode: true, Mode: 0o555},
				"entries": []FileInfo{{Name: name, ResourceID: "published_f", HasMode: true, Mode: 0o444, Size: 1, Revision: 9}},
				"next":    next,
			})
		case path == ":batch-stat":
			_, _ = io.WriteString(w, `{"results":[{"path":"/dir/first","status":200,"mode":292,"resource_id":"published_f","revision":9,"size":1}]}`)
		case path == ":batch-read-small":
			var req struct {
				Paths []string `json:"paths"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.Join(req.Paths, ",") != "/dir/first,/dir/second" {
				t.Errorf("bad batch paths %v, %v", req.Paths, err)
			}
			_, _ = io.WriteString(w, `{"results":[{"path":"/dir/first","status":200,"revision":9,"size":1,"data":"YQ=="},{"path":"/dir/second","status":200,"revision":9,"size":1,"data":"Yg=="}]}`)
		case path == "/a b":
			char, span := "a", "bytes 0-0/2"
			if r.Header.Get("Range") == "bytes=1-1" {
				char, span = "b", "bytes 1-1/2"
				if r.Header.Get("If-Match") != `"f"` {
					t.Errorf("missing fixed ETag on continuation")
				}
			}
			w.Header().Set("Content-Range", span)
			w.WriteHeader(206)
			_, _ = fmt.Fprint(w, char)
		default:
			t.Errorf("unexpected request %s", r.URL)
			w.WriteHeader(500)
		}
	})
	server := httptest.NewServer(handler)
	defer server.Close()
	cl, err := New(server.URL+"/deploy", "consumer").WithPublishedFS(id)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	root, err := cl.StatCtx(ctx, "/")
	if err != nil || !root.IsDir {
		t.Fatalf("root stat = %+v, %v", root, err)
	}
	if _, err := cl.StatCtx(ctx, "/wrong"); err == nil {
		t.Fatal("accepted wrong published FS ID header")
	}
	for path, proof := range map[string]bool{"/missing": true, "/gone": false} {
		_, err := cl.StatCtx(ctx, path)
		se, ok := err.(*StatusError)
		if !ok || se.StatusCode != 404 || (se.PublishedPathMiss != nil) != proof {
			t.Fatalf("%s: status/proof = %+v", path, err)
		}
	}
	first, err := cl.LookupPublished(ctx, "/dir")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := cl.CompletePublishedLookup(ctx, "/dir", first, nil)
	if err != nil || !rows.Complete || len(rows.Entries) != 2 {
		t.Fatalf("pages %+v %v", rows, err)
	}
	batch, err := cl.ReadPublishedSmallBatch(ctx, rows.FSID, "/dir", rows.Entries, 1, 2)
	if err != nil || len(batch) != 2 || !batch[0].Complete || !batch[1].Complete || string(batch[0].Data)+string(batch[1].Data) != "ab" {
		t.Fatalf("batch %+v %v", batch, err)
	}
	stats, err := cl.BatchStatCtx(ctx, []string{"/dir/first"})
	if err != nil || len(stats) != 1 || !stats[0].OK() || stats[0].ResourceID != "published_f" {
		t.Fatalf("batch stat = %+v, %v", stats, err)
	}
	other, err := cl.WithPublishedFS("tnt_01j00000000000000000000002")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.CompletePublishedLookup(ctx, "/dir", first, nil); err != ErrPublishedViewChanged {
		t.Fatalf("foreign first page = %v", err)
	}
	if _, err := cl.CompletePublishedLookup(ctx, "/different", first, nil); err != ErrPublishedViewChanged {
		t.Fatalf("other directory first page = %v", err)
	}
	read, seed, err := cl.OpenPublishedReadRange(ctx, "/a b", "published_f", 2, 1)
	if err != nil || string(seed.Inline) != "a" {
		t.Fatalf("seed = %+v %v", seed, err)
	}
	dst := make([]byte, 1)
	if n, err := read.ReadAt(ctx, dst, 1); n != 1 || err != nil || string(dst) != "b" {
		t.Fatalf("read %d %q %v", n, dst, err)
	}
	if err := cl.WriteCtx(ctx, "/should-not-dispatch", nil); err == nil {
		t.Fatal("accepted write")
	}
	if len(requests) != 10 {
		t.Fatalf("requests %v", requests)
	}
}

func TestPublishedFSObjectRangeEOF(t *testing.T) {
	const id = "tnt_01j00000000000000000000001"
	for _, tc := range []struct{ name, span, body, want string }{
		{"exact", "bytes 2-5/8", "cdef", "cdef"},
		{"EOF", "bytes 2-3/4", "cd", "cd"},
		{"not EOF", "bytes 2-3/8", "cd", ""},
		{"unknown EOF", "bytes 2-3/*", "cd", ""},
		{"wrong start", "bytes 1-3/4", "bcd", ""},
		{"short body", "bytes 2-3/4", "c", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Range") != "bytes=2-5" || r.Header.Get("Authorization") != "" {
					t.Errorf("bad object request range or leaked credentials")
				}
				w.Header().Set("Content-Range", tc.span)
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer obj.Close()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Drive9-Published-FS-ID", id)
				w.Header().Set("X-Dat9-Resource-ID", "published_f")
				w.Header().Set("X-Dat9-Revision", "9")
				w.Header().Set("ETag", "\"f\"")
				w.Header().Set("Location", obj.URL+"/file")
				w.WriteHeader(http.StatusFound)
			}))
			defer server.Close()
			cl, err := New(server.URL, "consumer").WithPublishedFS(id)
			if err != nil {
				t.Fatal(err)
			}
			data, err := cl.ReadAtCtx(t.Context(), "/file", 2, 4)
			if tc.want == "" && err == nil || tc.want != "" && (err != nil || string(data) != tc.want) {
				t.Fatalf("read = %q, %v, want %q", data, err, tc.want)
			}
			if tc.name == "EOF" {
				fd, err := cl.OpenPublishedRead(t.Context(), "/file", "published_f")
				if err != nil {
					t.Fatal(err)
				}
				if n, err := fd.ReadAt(t.Context(), make([]byte, 4), 2); err == nil {
					t.Fatalf("pinned short read succeeded with %d bytes", n)
				}
			}
		})
	}
}
