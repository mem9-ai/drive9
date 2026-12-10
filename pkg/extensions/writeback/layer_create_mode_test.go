package writeback

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
)

const modeTestLayerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"

func TestLayerExclusiveCreateKeepsModeAcrossTwoWrites(t *testing.T) {
	for _, mode := range []uint32{0o755, 0o000, 0o4755} {
		t.Run(fmt.Sprintf("%04o", mode), func(t *testing.T) {
			var mu sync.Mutex
			var rev int64
			var remoteMode uint32
			var image []byte
			var chmods int
			var expectedRevs []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/status" {
					fmt.Fprint(w, `{}`)
					return
				}
				if r.URL.Path != "/v1/views/"+modeTestLayerID+"/v1/fs/file" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					http.NotFound(w, r)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("create") && rev == 0:
					rev, remoteMode = 1, 0o644
					fmt.Fprint(w, `{"revision":1}`)
				case r.Method == http.MethodPost && r.URL.Query().Has("chmod"):
					var req struct{ Mode uint32 }
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Errorf("decode chmod: %v", err)
						http.Error(w, "bad body", http.StatusBadRequest)
						return
					}
					chmods++
					remoteMode = req.Mode // A permission change leaves the content revision alone.
				case r.Method == http.MethodPut:
					expected := r.Header.Get("X-Dat9-Expected-Revision")
					expectedRevs = append(expectedRevs, expected)
					if expected != strconv.FormatInt(rev, 10) {
						http.Error(w, "revision mismatch", http.StatusConflict)
						return
					}
					var err error
					image, err = io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read PUT: %v", err)
						http.Error(w, "bad body", http.StatusBadRequest)
						return
					}
					rev++
					fmt.Fprintf(w, `{"revision":%d}`, rev)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					http.Error(w, "unexpected request", http.StatusBadRequest)
				}
			}))
			t.Cleanup(srv.Close)
			cl, err := newTestClient(srv.URL).WithView(client.ViewBinding{LayerID: modeTestLayerID, Fence: 1})
			if err != nil {
				t.Fatal(err)
			}
			wb, err := New(Options{Policy: PolicyWriteSync, Client: cl})
			if err != nil {
				t.Fatal(err)
			}
			terminal, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			chain, err := fs.NewChain(wb, terminal)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			res, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/file", Mode: mode, HasMode: true,
				Flags: syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY, Kernel: &gofuse.CreateIn{}})
			if err != nil {
				t.Fatal(err)
			}
			if res.Attr == nil || res.Attr.Mode != mode {
				t.Fatalf("create attr = %+v, want mode %04o", res.Attr, mode)
			}
			if err := res.Handle.Write(ctx, 0, []byte("one")); err != nil {
				t.Fatal(err)
			}
			if err := res.Handle.Write(ctx, 3, []byte("two")); err != nil {
				t.Fatal(err)
			}
			attr, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: res.Handle, Size: -1, Mtime: time.Now()})
			if err != nil || attr.Attr == nil || attr.Attr.Mode != mode {
				t.Errorf("local attr = %+v, err = %v, want mode %04o", attr.Attr, err, mode)
			}
			if err := res.Handle.Release(ctx); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(expectedRevs, []string{"1", "2"}) || rev != 3 || string(image) != "onetwo" {
				t.Errorf("PUT bases = %v, revision = %d, image = %q", expectedRevs, rev, image)
			}
			if chmods != 1 || remoteMode != mode&0o777 {
				t.Errorf("chmod calls = %d, remote mode = %04o, want one call and %04o", chmods, remoteMode, mode&0o777)
			}
		})
	}
}

func TestLayerWriteSyncRetriesNewerDeferredChmodWithoutRewritingContent(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/file", nil)
	started, unblock := make(chan struct{}), make(chan struct{})
	var unblockOnce sync.Once
	var chmods atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1/views/"+modeTestLayerID)
		if r.URL.Query().Has("chmod") {
			switch chmods.Add(1) {
			case 1:
				close(started)
				<-unblock
			case 2:
				http.Error(w, "transient chmod failure", http.StatusInternalServerError)
				return
			}
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { unblockOnce.Do(func() { close(unblock) }); srv.Close() })
	cl, err := newTestClient(srv.URL).WithView(client.ViewBinding{LayerID: modeTestLayerID, Fence: 1})
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteSync, Client: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chain, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}
	h := open(t, chain, "/file")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	setMode := func(mode uint32) {
		t.Helper()
		if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: h, Mode: mode, HasMode: true, Size: -1}); err != nil {
			t.Fatal(err)
		}
	}
	setMode(0o600)
	written := make(chan error, 1)
	go func() { written <- h.Write(ctx, 0, []byte("data")) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first chmod never started")
	}
	setMode(0)
	unblockOnce.Do(func() { close(unblock) })
	select {
	case err := <-written:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("write did not finish")
	}
	if err := h.Flush(ctx); err == nil {
		t.Fatal("flush did not report the newer chmod's remote failure")
	}
	if err := h.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	n, ok := b.Node("/file")
	if !ok || string(n.Data) != "data" || n.Mode&0o777 != 0 {
		t.Fatalf("file = %+v, want data with mode 0000", n)
	}
	if puts := b.Requests()["PUT /v1/fs/file"]; puts != 1 || chmods.Load() != 3 {
		t.Fatalf("PUTs = %d, chmods = %d, want 1 and 3", puts, chmods.Load())
	}
}
