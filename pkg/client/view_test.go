package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
	"github.com/stretchr/testify/require"
)

func TestWithViewThreeSetRoutingPaginationAndRedirectIsolation(t *testing.T) {
	const lid = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	ctx := context.Background()

	objSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Empty(t, r.Header.Get("Authorization"), "redirected S3 GET must scrub Authorization")
		require.Empty(t, r.Header.Get(viewprotocol.FenceHeader), "redirected S3 GET must scrub X-FS-Layer-Fence")
		_, _ = w.Write([]byte("s3-bytes"))
	}))
	defer objSrv.Close()

	var seenControlFence string
	var seenViewPaths []string
	var seenViewFences []string

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/status":
			seenControlFence = r.Header.Get(viewprotocol.FenceHeader)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "inline_threshold": 50000})
		case "/v1/layers/" + lid + "/renew-mount":
			seenControlFence = r.Header.Get(viewprotocol.FenceHeader)
			_ = json.NewEncoder(w).Encode(LayerMountLease{LayerID: lid, MountID: "m1", Fence: 3, MountLeaseTTLMS: 60000})
		case "/v1/views/" + lid + "/v1/fs/grep":
			seenViewPaths = append(seenViewPaths, r.URL.Path)
			seenViewFences = append(seenViewFences, r.Header.Get(viewprotocol.FenceHeader))
			_, _ = w.Write([]byte("literal-grep"))
		case "/v1/views/" + lid + "/v1/fs/find":
			seenViewPaths = append(seenViewPaths, r.URL.Path)
			_, _ = w.Write([]byte("literal-find"))
		case "/v1/views/" + lid + "/v1/fs/big.bin":
			w.Header().Set("Location", objSrv.URL+"/bucket/big.bin?X-Amz-Signature=placeholder")
			w.WriteHeader(http.StatusFound)
		case "/v1/views/" + lid + "/v1/fs/rebound.bin":
			w.Header().Set("Location", "/v1/fs/main-secret.txt")
			w.WriteHeader(http.StatusFound)
		case "/v1/views/" + lid + "/v1/fs/dir/":
			if r.URL.Query().Get("cursor") == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entries":     []FileInfo{{Name: "a.txt", Size: 1}},
					"next_cursor": "cur-2",
				})
			} else {
				require.Equal(t, "cur-2", r.URL.Query().Get("cursor"))
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entries": []FileInfo{{Name: "b.txt", Size: 2}},
				})
			}
		default:
			t.Fatalf("unexpected request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
	}))
	defer apiSrv.Close()

	base := New(apiSrv.URL, "test-token-placeholder")
	_, err := base.WithView(ViewBinding{LayerID: "work-a"})
	require.ErrorIs(t, err, viewprotocol.ErrInvalidLayerID)
	_, err = base.WithView(ViewBinding{LayerID: lid, Fence: 2})
	require.ErrorIs(t, err, viewprotocol.ErrInvalidFence)

	vc, err := base.WithView(ViewBinding{LayerID: lid, Fence: 3})
	require.NoError(t, err)

	// Set A: /v1/status and /v1/layers/* pass through without /v1/views prefix and without X-FS-Layer-Fence.
	vc.Warm(ctx)
	require.Empty(t, seenControlFence)
	lease, err := vc.RenewLayerMount(ctx, lid, LayerMountRenewRequest{MountID: "m1", Fence: 3})
	require.NoError(t, err)
	require.Equal(t, int64(3), lease.Fence)
	require.Empty(t, seenControlFence)

	// Set B: literal filenames /grep and /find rewrite to /v1/views/{lid} with X-FS-Layer-Fence: 3.
	bGrep, err := vc.ReadCtx(ctx, "/grep")
	require.NoError(t, err)
	require.Equal(t, "literal-grep", string(bGrep))
	bFind, err := vc.ReadCtx(ctx, "/find")
	require.NoError(t, err)
	require.Equal(t, "literal-find", string(bFind))
	require.Equal(t, []string{"3"}, seenViewFences)

	// Paginated ListCtx follows next_cursor transparently.
	entries, err := vc.ListCtx(ctx, "/dir/")
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, "a.txt", entries[0].Name)
	require.Equal(t, "b.txt", entries[1].Name)

	// S3 redirect isolated & rebounds to /v1/* blocked!
	s3Data, err := vc.ReadCtx(ctx, "/big.bin")
	require.NoError(t, err)
	require.Equal(t, "s3-bytes", string(s3Data))

	_, err = vc.ReadCtx(ctx, "/rebound.bin")
	require.ErrorIs(t, err, viewprotocol.ErrInvalidViewRedirect)

	// Set C: ?grep, ?find, SQL, SetMetadata(Description), BatchWrite(>100) rejected locally before network!
	_, err = vc.Grep("q", "/", 10)
	require.ErrorIs(t, err, viewprotocol.ErrUnsupportedInLayerView)
	_, err = vc.Find("/", url.Values{})
	require.ErrorIs(t, err, viewprotocol.ErrUnsupportedInLayerView)
	_, err = vc.SQL("SELECT 1")
	require.ErrorIs(t, err, viewprotocol.ErrUnsupportedInLayerView)
	desc := "nope"
	err = vc.SetMetadataCtx(ctx, "/grep", SetMetadataOptions{Description: &desc})
	require.ErrorIs(t, err, viewprotocol.ErrUnsupportedInLayerView)

	tooMany := make([]BatchWriteItem, MaxLayerViewBatchWriteItems+1)
	for i := range tooMany {
		tooMany[i] = BatchWriteItem{Path: "/a.txt", Data: []byte("x")}
	}
	_, err = vc.BatchWriteCtx(ctx, tooMany)
	require.Error(t, err)

	// WriteGuard MUST block GET /v1/uploads/{id}/resume (mints presigned PUT URLs),
	// while still permitting read-only GET /v1/uploads?path=...
	guardErr := errors.New("self-fenced write guard")
	guardedVC, err := base.WithView(ViewBinding{
		LayerID:    lid,
		Fence:      3,
		WriteGuard: func() error { return guardErr },
	})
	require.NoError(t, err)
	resumeReq, err := http.NewRequestWithContext(ctx, http.MethodGet, apiSrv.URL+"/v1/uploads/up-123/resume", nil)
	require.NoError(t, err)
	_, err = guardedVC.rewriteRequestForView(resumeReq)
	require.ErrorIs(t, err, guardErr)

	for _, path := range []string{"/v1/fs:batch-stat", "/v1/fs:batch-read-small", "/v1/fs:batch-write"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiSrv.URL+path, nil)
		require.NoError(t, err)
		out, err := guardedVC.rewriteRequestForView(req)
		if path == "/v1/fs:batch-write" {
			require.ErrorIs(t, err, guardErr)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, "/v1/views/"+lid+path, out.URL.Path)
	}

	listUpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, apiSrv.URL+"/v1/uploads?path=%2Fdir%2Fa.txt", nil)
	require.NoError(t, err)
	rewrittenListUp, err := guardedVC.rewriteRequestForView(listUpReq)
	require.NoError(t, err)
	require.Equal(t, "/v1/views/"+lid+"/v1/uploads", rewrittenListUp.URL.Path)
}

type failingReadCloser struct{}

func (failingReadCloser) Read([]byte) (int, error) {
	return 0, errors.New("body read failed")
}

func (failingReadCloser) Close() error {
	return nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestViewDeploymentPrefixAndPageLimits(t *testing.T) {
	const lid = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	for _, prefix := range []string{"/deploy%20prod", "/%E6%B5%8B%E8%AF%95"} {
		t.Run(prefix, func(t *testing.T) {
			var limits []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.EscapedPath() != prefix+"/v1/views/"+lid+"/v1/fs/dir/" {
					t.Errorf("wrong deployment path %q", r.URL.EscapedPath())
				}
				limits = append(limits, r.URL.Query().Get("limit"))
				page := struct {
					Entries []FileInfo `json:"entries"`
					Cursor  string     `json:"next_cursor,omitempty"`
				}{Entries: make([]FileInfo, 1)}
				if r.URL.Query().Get("cursor") == "" {
					page.Entries = make([]FileInfo, 1000)
					page.Cursor = "next"
				}
				_ = json.NewEncoder(w).Encode(page)
			}))
			defer server.Close()
			v, err := New(server.URL+prefix, "").WithView(ViewBinding{LayerID: lid})
			require.NoError(t, err)
			got, err := v.ListWithOptionsCtx(context.Background(), "/dir/", ListOptions{Limit: 1001})
			require.NoError(t, err)
			require.Len(t, got.Entries, 1001)
			require.Equal(t, []string{"1000", "1"}, limits)
		})
	}
}

func TestWatchViewEventsReportsUnsupportedOnce(t *testing.T) {
	const lid = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	base := New(srv.URL, "")
	layer, err := base.WithView(ViewBinding{LayerID: lid})
	require.NoError(t, err)
	published, err := base.WithPublishedFS("A")
	require.NoError(t, err)
	for name, v := range map[string]*Client{"layer": layer, "published": published} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			v.WatchEventsWithLifecycle(ctx, "", nil, EventLifecycle{OnDisconnected: func(err error) {
				calls++
				cancel()
				if !errors.Is(err, viewprotocol.ErrUnsupportedInLayerView) {
					t.Errorf("unexpected disconnect: %v", err)
				}
			}})
			require.Equal(t, 1, calls)
			require.ErrorIs(t, v.streamEvents(t.Context(), 0, "", nil, nil), viewprotocol.ErrUnsupportedInLayerView)
		})
	}
	require.Zero(t, requests.Load())
}

func TestLayerRejectsAppendAndDescriptionsBeforeIO(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unexpected request", http.StatusBadRequest)
	}))
	defer srv.Close()
	c, err := New(srv.URL, "").WithView(ViewBinding{LayerID: "layer_01j8z4r9w3m5n7p9q2s4t6v8xz", Fence: 3})
	require.NoError(t, err)
	ctx := context.Background()
	for _, size := range []int64{0, 1, 8 << 20} {
		require.ErrorIs(t, c.AppendStream(ctx, "/file", strings.NewReader(""), size, nil), viewprotocol.ErrUnsupportedInLayerView)
		_, err := c.WriteStreamWithSummary(ctx, "/file", strings.NewReader(""), size, nil, WithDescription("desc"))
		require.ErrorIs(t, err, viewprotocol.ErrUnsupportedInLayerView)
	}
	err = c.WriteStreamConditionalWithOptions(ctx, "/file", strings.NewReader("x"), 1, nil, 0, WithDescription("desc"), WithContentLayout(ContentLayoutExtent))
	require.ErrorIs(t, err, viewprotocol.ErrUnsupportedInLayerView)
	sw := c.NewStreamWriterWithDescription(ctx, "/file", 1, "desc")
	require.ErrorIs(t, sw.WritePart(ctx, 1, []byte("x")), viewprotocol.ErrUnsupportedInLayerView)
	require.Zero(t, requests.Load())
}

// TestListViewWalkRejectsRepeatedCursor pins the layer-view arm against a
// gateway that keeps handing back the same next_cursor, which would otherwise
// walk forever.
func TestListViewWalkRejectsRepeatedCursor(t *testing.T) {
	const lid = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) > 5 {
			t.Errorf("walk did not stop after %d requests", requests.Load())
			w.WriteHeader(http.StatusTeapot)
			return
		}
		if r.URL.Path != "/v1/views/"+lid+"/v1/fs/dir/" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"entries":     []FileInfo{{Name: "a.txt", Size: 1}},
			"next_cursor": "cur-2",
		})
	}))
	defer srv.Close()

	c, err := New(srv.URL, "").WithView(ViewBinding{LayerID: lid, Fence: 3})
	if err != nil {
		t.Fatalf("WithView error = %v", err)
	}

	_, err = c.ListCtx(context.Background(), "/dir/")
	if err == nil || !strings.Contains(err.Error(), "repeated the cursor") {
		t.Fatalf("ListCtx error = %v, want a repeated-cursor error", err)
	}
}

// TestListViewBoundIsPerResponse pins the layer-view bound: three pages that
// each fit within MaxResponseBytes still complete when together they exceed it.
func TestListViewBoundIsPerResponse(t *testing.T) {
	const lid = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	pages := []string{
		`{"entries":[{"name":"p1"}],"next_cursor":"c2"}`,
		`{"entries":[{"name":"p2","size":1}],"next_cursor":"c3"}`,
		`{"entries":[{"name":"p3"}]}`,
	}
	const bound = 64
	total := 0
	for _, page := range pages {
		if len(page) > bound {
			t.Fatalf("page %q is %d bytes, above the %d-byte bound", page, len(page), bound)
		}
		total += len(page)
	}
	if total <= bound {
		t.Fatalf("pages total %d bytes, want above the bound", total)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch cursor := r.URL.Query().Get("cursor"); cursor {
		case "":
			_, _ = w.Write([]byte(pages[0]))
		case "c2":
			_, _ = w.Write([]byte(pages[1]))
		case "c3":
			_, _ = w.Write([]byte(pages[2]))
		default:
			t.Errorf("unexpected cursor %q", cursor)
			http.Error(w, "unexpected cursor", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	c, err := New(srv.URL, "").WithView(ViewBinding{LayerID: lid, Fence: 3})
	if err != nil {
		t.Fatalf("WithView error = %v", err)
	}

	result, err := c.ListWithOptionsCtx(context.Background(), "/dir/", ListOptions{MaxResponseBytes: bound})
	if err != nil {
		t.Fatalf("ListWithOptionsCtx error = %v", err)
	}
	if len(result.Entries) != 3 {
		t.Fatalf("entries = %+v, want all three pages", result.Entries)
	}
	if result.ResponseBytes != int64(total) {
		t.Fatalf("ResponseBytes = %d, want %d", result.ResponseBytes, total)
	}
}

func TestWithPublishedFSFromLayerDropsViewBinding(t *testing.T) {
	const lid = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	base := New("http://127.0.0.1:1", "key")
	layer, err := base.WithView(ViewBinding{LayerID: lid, Fence: 1})
	require.NoError(t, err)
	require.Equal(t, lid, layer.ViewBinding().LayerID)

	published, err := layer.WithPublishedFS("A")
	require.NoError(t, err)
	require.Equal(t, ViewBinding{}, published.ViewBinding())
}

func TestDeleteFileIfMatchCtxRejectsNonMainViews(t *testing.T) {
	const lid = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	base := New("http://127.0.0.1:1", "key")
	layer, err := base.WithView(ViewBinding{LayerID: lid, Fence: 1})
	require.NoError(t, err)
	published, err := base.WithPublishedFS("A")
	require.NoError(t, err)

	for name, c := range map[string]*Client{"layer": layer, "published": published} {
		err := c.DeleteFileIfMatchCtx(context.Background(), "/file", "res-1")
		if !errors.Is(err, viewprotocol.ErrUnsupportedInLayerView) {
			t.Fatalf("%s DeleteFileIfMatchCtx error = %v, want ErrUnsupportedInLayerView", name, err)
		}
	}
	if err := base.DeleteFileIfMatchCtx(context.Background(), "/file", ""); err == nil || errors.Is(err, viewprotocol.ErrUnsupportedInLayerView) {
		t.Fatalf("main empty-ID error = %v, want untyped identity error", err)
	}
}
