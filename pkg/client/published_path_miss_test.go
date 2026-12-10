package client

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStatPublishedPathMissProofHeaders(t *testing.T) {
	const (
		code  = "X-Drive9-Error-Code"
		layer = "X-Drive9-Published-Layer-ID"
		etag  = "X-Drive9-Binding-ETag"
		id    = "layer_01arz3ndektsv4rrffq69g5fav"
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
		{name: "no layer", header: layer},
		{name: "no etag", header: etag},
		{name: "wrong code", header: code, values: []string{"NOT_FOUND"}},
		{name: "bad layer id", header: layer, values: []string{"invalid"}},
		{name: "weak etag", header: etag, values: []string{`W/"binding-1"`}},
		{name: "multiple etags in one field", header: etag, values: []string{`"binding-1", "binding-2"`}},
		{name: "duplicate code", header: code, values: []string{"PUBLISHED_PATH_NOT_FOUND", "PUBLISHED_PATH_NOT_FOUND"}},
		{name: "duplicate layer", header: layer, values: []string{id, id}},
		{name: "duplicate etag", header: etag, values: []string{`"binding-1"`, `"binding-1"`}},
		{name: "temporary failure", status: http.StatusServiceUnavailable},
		{name: "directory-only", path: "/deps/go/missing/"},
		{name: "redirected HEAD", path: "/deps/go/redirect"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers := make(http.Header)
			headers.Set(code, "PUBLISHED_PATH_NOT_FOUND")
			headers.Set(layer, id)
			headers.Set(etag, `"binding-1"`)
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
				if r.URL.Path == "/v1/fs/deps/go/redirect" {
					http.Redirect(w, r, "/v1/fs/deps/go/missing", http.StatusFound)
					return
				}
				for name, values := range headers {
					for _, value := range values {
						w.Header().Add(name, value)
					}
				}
				w.WriteHeader(status)
			}))
			t.Cleanup(srv.Close)

			_, err := New(srv.URL, "owner").StatCtx(t.Context(), path)
			var se *StatusError
			if !errors.As(err, &se) || se.StatusCode != status ||
				IsNotFound(err) != (status == http.StatusNotFound) {
				t.Fatalf("StatCtx error = %v, want HTTP %d StatusError", err, status)
			}
			if proof := se.PublishedPathMiss; tc.wantProof {
				if proof == nil || proof.LayerID != id || proof.BindingETag != `"binding-1"` {
					t.Fatalf("proof = %+v, want %s with its quoted ETag", proof, id)
				}
			} else if proof != nil {
				t.Fatalf("unexpected proof %+v", proof)
			}
		})
	}
}
