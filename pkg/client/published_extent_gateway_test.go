package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPublishedExtentReplay(t *testing.T) {
	var wire struct {
		Method, Path string
		Responses    []struct {
			RequestRange   string
			RequestHeaders map[string]string
			Status         int
			Headers        http.Header
			Body           string
		}
		Objects []struct {
			Status             int
			ContentRange, Body string
		}
	}
	raw, err := os.ReadFile("testdata/fs-extent.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Responses) != 4 || len(wire.Objects) != 2 {
		t.Fatal("incomplete extent capture")
	}
	var calls, objects atomic.Int32
	object := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(objects.Add(1)) - 1
		if i >= len(wire.Objects) {
			t.Error("extra object read")
			w.WriteHeader(500)
			return
		}
		res := wire.Objects[i]
		if r.URL.RequestURI() != "/block" || r.Method != http.MethodGet || r.Header.Get("Range") != wire.Responses[i+1].RequestRange {
			t.Errorf("object %d: unexpected path or range", i)
		}
		for _, name := range []string{"Authorization", "X-Dat9-Actor", "Cookie", "If-Match", "X-Dat9-Extent-Read-Plan", legacyReadContextHeader} {
			if r.Header.Get(name) != "" {
				t.Errorf("object received %s", name)
			}
		}
		w.Header().Set("Content-Range", res.ContentRange)
		w.WriteHeader(res.Status)
		_, _ = io.WriteString(w, res.Body)
	}))
	defer object.Close()

	const optIn = "X-Dat9-Extent-Read-Plan"
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(calls.Add(1)) - 1
		if i >= len(wire.Responses) {
			t.Error("extra gateway read")
			w.WriteHeader(500)
			return
		}
		res := wire.Responses[i]
		if r.Method != wire.Method || r.URL.RequestURI() != wire.Path || r.Header.Get(optIn) != res.RequestHeaders[optIn] ||
			r.Header.Get("Range") != res.RequestRange || r.Header.Get("Authorization") != "Bearer consumer" {
			t.Errorf("unexpected extent request %d", i)
		}
		for k, values := range res.Headers.Clone() {
			w.Header()[k] = values
		}
		body := res.Body
		if res.RequestHeaders[optIn] == "1" && res.Status == 206 {
			var plan ExtentReadPlan
			if err := json.Unmarshal([]byte(body), &plan); err != nil || plan.Size != 8 || len(plan.Blocks) != 1 || plan.URLExpiresAt == "" {
				t.Errorf("invalid extent fixture %d", i)
				w.WriteHeader(500)
				return
			}
			body = strings.Replace(body, "https://objects.example.invalid/block", object.URL+"/block", 1)
			body = strings.Replace(body, plan.URLExpiresAt, time.Now().UTC().Add(10*time.Minute).Format(time.RFC3339), 1)
		}
		w.WriteHeader(res.Status)
		_, _ = io.WriteString(w, body)
	}))
	defer gateway.Close()

	c := publishedClientForTest(t, gateway.URL, "consumer", "version-a")
	c.SetActor("reader")
	req, err := c.newFSRequest(t.Context(), http.MethodGet, "/fixture", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=0-7")
	resp, err := c.do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != 206 || resp.Header.Get("Content-Type") != "application/octet-stream" ||
		resp.Header.Get("Content-Range") != "bytes 0-7/8" || string(data) != "abcdefgh" || objects.Load() != 0 {
		t.Fatalf("raw read = %q, %v", data, err)
	}
	for i, want := range []string{"abcdefgh", "cdef"} {
		got, err := c.ReadAtCtx(t.Context(), "/fixture", int64(2*i), int64(len(want)))
		if err != nil || string(got) != want || objects.Load() != int32(i+1) {
			t.Fatalf("plan %d: data=%q objects=%d err=%v", i, got, objects.Load(), err)
		}
	}
	_, err = c.GetExtentReadPlan(t.Context(), "/fixture", 8, -1)
	var status *StatusError
	if !errors.As(err, &status) || status.StatusCode != 416 || calls.Load() != 4 || objects.Load() != 2 {
		t.Fatalf("EOF: calls=%d objects=%d err=%v", calls.Load(), objects.Load(), err)
	}
}
