package client

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// TestPublishedSingleReplay follows the FS TestPublishedSingleRedirect
// exchange. Only the object endpoint and signature clock are local.
func TestPublishedSingleReplay(t *testing.T) {
	var wire struct {
		Method, Path string
		Responses    []struct {
			RequestRange, IfMatch, Body string
			Status                      int
			Headers                     http.Header
		}
		Object struct {
			RequestRange, ContentRange, Body string
			Status                           int
		}
	}
	raw, err := os.ReadFile("testdata/fs-single.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Responses) != 2 || wire.Responses[0].Status != 302 || wire.Responses[1].Status != 416 || wire.Object.Status != 206 {
		t.Fatal("unexpected Single capture")
	}
	var gets, objects atomic.Int32
	object := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		objects.Add(1)
		if r.Method != http.MethodGet || r.URL.RequestURI() != "/single" || r.Header.Get("Range") != wire.Object.RequestRange {
			t.Errorf("wrong object request: %s %s", r.Method, r.URL)
		}
		for _, name := range []string{"Authorization", "Cookie", "X-Dat9-Actor", "X-Dat9-Extent-Read-Plan", "If-Match", "X-TiDBCloud-Public-Key", "X-TiDBCloud-Private-Key", legacyReadContextHeader} {
			if r.Header.Get(name) != "" {
				t.Errorf("object received %s", name)
			}
		}
		w.Header().Set("Content-Range", wire.Object.ContentRange)
		w.WriteHeader(wire.Object.Status)
		_, _ = io.WriteString(w, wire.Object.Body)
	}))
	defer object.Close()
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := gets.Add(1) - 1
		if i >= int32(len(wire.Responses)) {
			t.Error("unexpected extra gateway request")
			w.WriteHeader(500)
			return
		}
		res := wire.Responses[i]
		if r.Method != wire.Method || r.URL.RequestURI() != wire.Path || r.Header.Get("Range") != res.RequestRange ||
			r.Header.Get("If-Match") != res.IfMatch || r.Header.Get("Authorization") != "Bearer consumer" ||
			r.Header.Get("X-Dat9-Actor") != "reader" || r.Header.Get("X-Dat9-Extent-Read-Plan") != "1" {
			t.Errorf("unexpected gateway request %d", i)
		}
		for k, values := range res.Headers.Clone() {
			w.Header()[k] = values
		}
		if res.Status == http.StatusFound {
			w.Header().Set("Location", object.URL+"/single")
			w.Header().Set("X-FS-URL-Expires-At", time.Now().UTC().Add(10*time.Minute).Format(time.RFC3339))
		}
		w.WriteHeader(res.Status)
		_, _ = io.WriteString(w, res.Body)
	}))
	defer gateway.Close()

	c := publishedClientForTest(t, gateway.URL, "consumer", "version-a")
	c.SetActor("reader")
	data, err := c.ReadAtCtx(t.Context(), "/fixture", 2, 4)
	if err != nil || string(data) != "cdef" {
		t.Fatalf("ReadAt = %q, %v", data, err)
	}
	first := wire.Responses[0].Headers
	pin := readSelection{fixed: true, resourceID: first.Get("X-Dat9-Resource-ID"), etag: first.Get("ETag"), revision: 1, size: 8}
	resp, _, err := c.requestFileRead(t.Context(), "/fixture", "bytes=8-", &pin)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 416 || resp.Header.Get("Content-Range") != "bytes */8" || resp.Header.Get("Location") != "" ||
		gets.Load() != 2 || objects.Load() != 1 {
		t.Fatalf("EOF: HTTP %d, gateway=%d objects=%d", resp.StatusCode, gets.Load(), objects.Load())
	}
}
