package client

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStatPublishedPathMissProofHeaders(t *testing.T) {
	const (
		code       = "X-Drive9-Error-Code"
		fsIDHeader = "X-Drive9-Published-FS-ID"
		id         = "tnt_01arz3ndektsv4rrffq69g5fav"
	)
	for _, tc := range []struct {
		name, header string
		values       []string
		status       int
		path         string
		wantProof    bool
	}{
		{name: "complete", wantProof: true},
		{name: "no code", header: code},
		{name: "no FS ID", header: fsIDHeader},
		{name: "wrong code", header: code, values: []string{"NOT_FOUND"}},
		{name: "mismatched FS ID", header: fsIDHeader, values: []string{"invalid"}},
		{name: "duplicate code", header: code, values: []string{"PUBLISHED_PATH_NOT_FOUND", "PUBLISHED_PATH_NOT_FOUND"}},
		{name: "duplicate FS ID", header: fsIDHeader, values: []string{id, id}},
		{name: "temporary failure", status: http.StatusServiceUnavailable},
		{name: "directory-only", path: "/deps/go/missing/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers := make(http.Header)
			headers.Set(code, "PUBLISHED_PATH_NOT_FOUND")
			headers.Set(fsIDHeader, id)
			if tc.header != "" {
				headers.Del(tc.header)
				for _, value := range tc.values {
					headers.Add(tc.header, value)
				}
			}
			status, path := tc.status, tc.path
			if status == 0 {
				status = http.StatusNotFound
			}
			if path == "" {
				path = "/deps/go/missing"
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodHead {
					t.Errorf("unexpected method %s", r.Method)
				}
				for name, values := range headers {
					for _, value := range values {
						w.Header().Add(name, value)
					}
				}
				w.WriteHeader(status)
			}))
			t.Cleanup(srv.Close)

			_, err := publishedClientForTest(t, srv.URL, "owner", id).StatCtx(t.Context(), path)
			var se *StatusError
			if !errors.As(err, &se) || se.StatusCode != status ||
				IsNotFound(err) != (status == http.StatusNotFound) {
				t.Fatalf("StatCtx error = %v, want HTTP %d StatusError", err, status)
			}
			if proof := se.PublishedPathMiss; tc.wantProof {
				if proof == nil || proof.FSID != id {
					t.Fatalf("proof = %+v, want %s", proof, id)
				}
			} else if proof != nil {
				t.Fatalf("unexpected proof %+v", proof)
			}
		})
	}
}

func TestPublishedPathMissProofIsScopedToMatchingClient(t *testing.T) {
	const (
		code       = "X-Drive9-Error-Code"
		fsIDHeader = "X-Drive9-Published-FS-ID"
		id         = "tnt_01arz3ndektsv4rrffq69g5fav"
	)
	for _, tc := range []struct {
		name      string
		published bool
		headerID  string
		wantProof bool
	}{
		{name: "main rejects unexpected proof", published: false, headerID: id},
		{name: "published rejects mismatched FS ID", published: true, headerID: "tnt_01arz3ndektsv4rrffq69g5faw"},
		{name: "published accepts matching FS ID", published: true, headerID: id, wantProof: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(code, "PUBLISHED_PATH_NOT_FOUND")
				w.Header().Set(fsIDHeader, tc.headerID)
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":"path not found","code":"PUBLISHED_PATH_NOT_FOUND"}`))
			}))
			t.Cleanup(srv.Close)

			var cl *Client
			if tc.published {
				cl = publishedClientForTest(t, srv.URL, "owner", id)
			} else {
				cl = New(srv.URL, "owner")
			}
			methods := map[string]func(*Client) error{
				"list":          func(c *Client) error { _, err := c.ListCtx(t.Context(), "/missing"); return err },
				"read":          func(c *Client) error { _, err := c.ReadCtx(t.Context(), "/missing"); return err },
				"read-at":       func(c *Client) error { _, err := c.ReadAtCtx(t.Context(), "/missing", 0, 4); return err },
				"stat-metadata": func(c *Client) error { _, err := c.StatMetadataCtx(t.Context(), "/missing"); return err },
			}
			for name, call := range methods {
				err := call(cl)
				var se *StatusError
				if !errors.As(err, &se) || se.StatusCode != http.StatusNotFound {
					t.Fatalf("%s error = %v, want 404 StatusError", name, err)
				}
				if tc.wantProof {
					if se.PublishedPathMiss == nil || se.PublishedPathMiss.FSID != id {
						t.Fatalf("%s proof = %+v, want %s", name, se.PublishedPathMiss, id)
					}
				} else if se.PublishedPathMiss != nil {
					t.Fatalf("%s unexpected proof = %+v", name, se.PublishedPathMiss)
				}
			}
		})
	}
}
