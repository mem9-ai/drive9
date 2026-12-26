package remote

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

const publishedTestDriveID = "drive_a"

func publishedTestView() client.V2MetaView {
	return client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: publishedTestDriveID}
}

type publishedReply struct {
	status  int
	body    any
	headers []string
}

func okPublishedReply(body any) publishedReply {
	return publishedReply{status: http.StatusOK, body: body, headers: []string{publishedTestDriveID}}
}

func errPublishedReply(status int, code string, errno int, headers ...string) publishedReply {
	return publishedReply{
		status:  status,
		body:    client.V2MetaErrorResponse{Code: code, Errno: errno, Message: code},
		headers: headers,
	}
}

func validPublishedCapabilities() client.V2MetaCapabilitiesResponse {
	return client.V2MetaCapabilitiesResponse{
		DriveID:        publishedTestDriveID,
		View:           publishedTestView(),
		BaseRootPath:   "/",
		SupportedViews: []string{"published"},
		RootID:         "root",
		ReadOnly:       true,
		PseudoRoots:    []string{},
		EventSeq:       7,
		Capabilities: client.V2MetaCapabilities{
			InlineThreshold:     64,
			MaxInlineBytes:      128,
			MaxBlockSize:        32,
			ChunkWindowSize:     64,
			MaxReadPlanBlocks:   8,
			MaxBatchReadItems:   8,
			MaxBatchReadBytes:   1 << 20,
			MaxBatchCreateItems: 8,
			LookupRelPath:       true,
		},
	}
}

func publishedTestAttr(nodeID string, kind client.V2MetaKind, revision, size int64, mode uint32) client.V2MetaAttr {
	nlink := uint32(1)
	if kind == client.V2MetaKindDir {
		nlink = 2
	}
	attr := client.V2MetaAttr{
		NodeID:   nodeID,
		Kind:     kind,
		Revision: revision,
		Size:     size,
		Mode:     mode,
		Nlink:    nlink,
		MtimeMs:  1700000000000,
		CtimeMs:  1700000000000,
	}
	if kind == client.V2MetaKindFile {
		attr.StorageType = "db9"
		attr.ContentLayout = "single"
	}
	return attr
}

func validPublishedRoot() client.V2MetaGetAttrResponse {
	return client.V2MetaGetAttrResponse{
		Attr: publishedTestAttr("root", client.V2MetaKindDir, 1, 0, 0o755),
	}
}

type publishedProbeServer struct {
	t       *testing.T
	driveID string
	srv     *httptest.Server

	mu          sync.Mutex
	capsReply   func() publishedReply
	nodeReply   func(string) (publishedReply, bool)
	readHandler func(http.ResponseWriter, *http.Request) bool

	capsHits atomic.Int32
	rootHits atomic.Int32
	sseHits  atomic.Int32
}

func newPublishedProbeServer(t *testing.T) *publishedProbeServer {
	t.Helper()
	s := &publishedProbeServer{t: t, driveID: publishedTestDriveID}
	s.capsReply = func() publishedReply {
		return okPublishedReply(validPublishedCapabilities())
	}
	s.nodeReply = func(nodeID string) (publishedReply, bool) {
		if nodeID == "root" {
			return okPublishedReply(validPublishedRoot()), true
		}
		return publishedReply{}, false
	}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *publishedProbeServer) setCapsReply(fn func() publishedReply) {
	s.mu.Lock()
	s.capsReply = fn
	s.mu.Unlock()
}

func (s *publishedProbeServer) setNodeReply(fn func(string) (publishedReply, bool)) {
	s.mu.Lock()
	s.nodeReply = fn
	s.mu.Unlock()
}

func (s *publishedProbeServer) setReadHandler(fn func(http.ResponseWriter, *http.Request) bool) {
	s.mu.Lock()
	s.readHandler = fn
	s.mu.Unlock()
}

func (s *publishedProbeServer) assertView(view client.V2MetaView) {
	s.t.Helper()
	if view.Kind != client.V2MetaViewPublished || view.DriveID != s.driveID || view.LayerID != "" {
		s.t.Errorf("published request view = %+v, want kind=published drive_id=%s without layer_id", view, s.driveID)
	}
}

func (s *publishedProbeServer) writeReply(w http.ResponseWriter, reply publishedReply) {
	for _, value := range reply.headers {
		w.Header().Add(client.V2MetaPublishedFSIDHeader, value)
	}
	if reply.body == nil {
		w.WriteHeader(reply.status)
		return
	}
	writeJSON(w, reply.status, reply.body)
}

func (s *publishedProbeServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v1/events":
		s.sseHits.Add(1)
		w.WriteHeader(http.StatusOK)
	case "/v2/meta/capabilities":
		s.capsHits.Add(1)
		if r.Method != http.MethodGet || r.URL.Query().Get("view") != "published" ||
			r.URL.Query().Get("drive_id") != s.driveID || r.URL.Query().Get("layer_id") != "" {
			s.t.Errorf("capabilities query = %q, want view=published&drive_id=%s", r.URL.RawQuery, s.driveID)
		}
		s.mu.Lock()
		fn := s.capsReply
		s.mu.Unlock()
		s.writeReply(w, fn())
	case "/v2/meta/getattr":
		var req client.V2MetaGetAttrRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			s.t.Errorf("decode getattr: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.assertView(req.View)
		if req.NodeID == "root" {
			s.rootHits.Add(1)
		}
		s.mu.Lock()
		fn := s.nodeReply
		s.mu.Unlock()
		if reply, ok := fn(req.NodeID); ok {
			s.writeReply(w, reply)
			return
		}
		s.t.Errorf("unexpected getattr node %q", req.NodeID)
		s.writeReply(w, errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, s.driveID))
	default:
		s.mu.Lock()
		fn := s.readHandler
		s.mu.Unlock()
		if fn != nil && fn(w, r) {
			return
		}
		s.t.Errorf("unexpected published request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *publishedProbeServer) newRemote(t *testing.T, mutate func(*Config)) *FS {
	t.Helper()
	cfg := Config{
		Client: client.New(s.srv.URL, "published-key"),
		View:   publishedTestView(),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	rfs, err := New(cfg)
	if err != nil {
		t.Fatalf("remote.New: %v", err)
	}
	t.Cleanup(func() { _ = rfs.Stop(context.Background()) })
	return rfs
}

func (s *publishedProbeServer) startVerified(t *testing.T, mutate func(*Config)) *FS {
	t.Helper()
	rfs := s.newRemote(t, mutate)
	if rfs.publishedVerified.Load() {
		t.Fatal("new published target must start unverified")
	}
	if err := rfs.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !rfs.publishedVerified.Load() {
		t.Fatal("publishedVerified is false after valid capabilities and root probes")
	}
	if got := s.sseHits.Load(); got != 0 {
		t.Fatalf("published remote opened %d SSE connections, want 0", got)
	}
	return rfs
}

func TestPublishedRemoteConfigValidation(t *testing.T) {
	cl := client.New("http://127.0.0.1:1", "key")
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{name: "missing drive id", cfg: Config{Client: cl, View: client.V2MetaView{Kind: client.V2MetaViewPublished}}},
		{name: "layer id rejected", cfg: Config{Client: cl, View: client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: publishedTestDriveID, LayerID: "layer_1"}}},
		{name: "subdirectory remote root", cfg: Config{Client: cl, View: publishedTestView(), RemoteRoot: "/sub"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.cfg); err == nil {
				t.Fatal("New succeeded, want config validation error")
			}
		})
	}

	rfs, err := New(Config{Client: cl, View: publishedTestView(), ReadOnly: false, Exclusive: false})
	if err != nil {
		t.Fatalf("New valid published: %v", err)
	}
	if !rfs.cfg.ReadOnly || !rfs.cfg.Exclusive {
		t.Fatalf("published config = ReadOnly:%v Exclusive:%v, want both true", rfs.cfg.ReadOnly, rfs.cfg.Exclusive)
	}
	if rfs.publishedVerified.Load() {
		t.Fatal("new published target started verified")
	}
}

func TestPublishedRemoteWireProofAndReads(t *testing.T) {
	const (
		dirID  = "d1"
		fileID = "f1"
		linkID = "l1"
	)
	dirAttr := publishedTestAttr(dirID, client.V2MetaKindDir, 2, 0, 0o755)
	fileAttr := publishedTestAttr(fileID, client.V2MetaKindFile, 2, 5, 0o644)
	linkAttr := publishedTestAttr(linkID, client.V2MetaKindSymlink, 1, 6, 0o777)

	s := newPublishedProbeServer(t)
	s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/v2/meta/lookup":
			var req client.V2MetaLookupRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return false
			}
			s.assertView(req.View)
			switch {
			case req.ParentID == "root" && req.Name == "dir":
				s.writeReply(w, okPublishedReply(client.V2MetaLookupResponse{Attr: dirAttr}))
			case req.ParentID == dirID && req.Name == "f1":
				s.writeReply(w, okPublishedReply(client.V2MetaLookupResponse{Attr: fileAttr}))
			case req.ParentID == dirID && req.Name == "ln":
				s.writeReply(w, okPublishedReply(client.V2MetaLookupResponse{Attr: linkAttr}))
			default:
				s.writeReply(w, errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, s.driveID))
			}
			return true
		case "/v2/meta/readdir":
			var req client.V2MetaReadDirRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return false
			}
			s.assertView(req.View)
			s.writeReply(w, okPublishedReply(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{
				{Name: "f1", NodeID: fileID, Kind: client.V2MetaKindFile, Attr: &fileAttr},
				{Name: "ln", NodeID: linkID, Kind: client.V2MetaKindSymlink, Attr: &linkAttr},
			}}))
			return true
		case "/v2/meta/readlink":
			var req client.V2MetaReadLinkRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return false
			}
			s.assertView(req.View)
			s.writeReply(w, okPublishedReply(client.V2MetaReadLinkResponse{Target: "target"}))
			return true
		case "/v2/meta/read-plan":
			var req client.V2MetaReadPlanRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return false
			}
			s.assertView(req.View)
			s.writeReply(w, okPublishedReply(client.V2MetaReadPlanResponse{
				Attr:             fileAttr,
				InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("hello")),
			}))
			return true
		case "/v2/meta/batch-read":
			var req client.V2MetaBatchReadRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return false
			}
			s.assertView(req.View)
			updated := publishedTestAttr(fileID, client.V2MetaKindFile, 3, 5, 0o600)
			extra := publishedTestAttr("extra", client.V2MetaKindFile, 9, 3, 0o644)
			items := []client.V2MetaBatchItem{{
				NodeID:           fileID,
				Status:           client.V2MetaBatchStatusOK,
				InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("hello")),
				Revision:         3,
				Attr:             &updated,
			}}
			for _, id := range req.NodeIDs {
				if id == "missing" {
					items = append(items, client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusNotFound})
				}
			}
			items = append(items, client.V2MetaBatchItem{NodeID: "extra", Status: client.V2MetaBatchStatusNotInline, Attr: &extra})
			s.writeReply(w, okPublishedReply(client.V2MetaBatchReadResponse{Items: items}))
			return true
		default:
			return false
		}
	})

	var readOnlyCallback atomic.Int32
	rfs := s.newRemote(t, func(cfg *Config) {
		cfg.OnReadOnly = func() { readOnlyCallback.Add(1) }
	})
	if !rfs.cfg.ReadOnly || !rfs.cfg.Exclusive {
		t.Fatalf("published config = ReadOnly:%v Exclusive:%v, want both true", rfs.cfg.ReadOnly, rfs.cfg.Exclusive)
	}
	if rfs.publishedVerified.Load() {
		t.Fatal("new published target must start unverified")
	}
	ctx := context.Background()
	if err := rfs.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !rfs.publishedVerified.Load() {
		t.Fatal("publishedVerified is false after Start")
	}

	dir, err := rfs.Lookup(ctx, inofs.RootIno, "dir")
	if err != nil || dir.Kind != inofs.KindDir {
		t.Fatalf("Lookup(dir) = (%+v, %v)", dir, err)
	}
	file, err := rfs.Lookup(ctx, dir.Ino, "f1")
	if err != nil || file.Kind != inofs.KindRegular || file.Size != 5 || file.Revision != 2 {
		t.Fatalf("Lookup(f1) = (%+v, %v)", file, err)
	}
	link, err := rfs.Lookup(ctx, dir.Ino, "ln")
	if err != nil || link.Kind != inofs.KindSymlink {
		t.Fatalf("Lookup(ln) = (%+v, %v)", link, err)
	}

	s.setNodeReply(func(nodeID string) (publishedReply, bool) {
		switch nodeID {
		case "root":
			return okPublishedReply(validPublishedRoot()), true
		case fileID:
			return okPublishedReply(client.V2MetaGetAttrResponse{Attr: fileAttr}), true
		default:
			return publishedReply{}, false
		}
	})
	gotAttr, err := rfs.GetAttr(ctx, file.Ino)
	if err != nil || gotAttr.Revision != fileAttr.Revision || gotAttr.Size != fileAttr.Size {
		t.Fatalf("GetAttr(f1) = (%+v, %v)", gotAttr, err)
	}
	entries, err := rfs.ReadDir(ctx, dir.Ino)
	if err != nil || len(entries) != 2 {
		t.Fatalf("ReadDir(dir) = (%+v, %v), want 2 entries", entries, err)
	}
	target, err := rfs.ReadLink(ctx, link.Ino)
	if err != nil || target != "target" {
		t.Fatalf("ReadLink = (%q, %v)", target, err)
	}
	buf := make([]byte, 5)
	n, err := rfs.ReadAt(ctx, file.Ino, 0, buf)
	if err != nil || n != 5 || string(buf) != "hello" {
		t.Fatalf("ReadAt = (%d, %q, %v), want hello", n, buf[:n], err)
	}
	if rfs.readPlans == nil {
		t.Fatal("read plan cache is nil")
	}
	if _, ok := rfs.readPlans.get(file.Ino, 0); !ok {
		t.Fatal("read-plan was not cached after ReadAt")
	}

	missingAttr := rfs.nodes.intern(client.V2MetaAttr{
		NodeID:   "missing",
		Kind:     client.V2MetaKindFile,
		Revision: 1,
		Size:     1,
		Mode:     0o644,
	}, 0)
	countBefore := rfs.nodes.count()
	batch, err := rfs.BatchRead(ctx, []uint64{file.Ino, missingAttr.Ino})
	if err != nil || len(batch) != 1 || string(batch[file.Ino]) != "hello" {
		t.Fatalf("BatchRead = (%v, %v), want only f1 data", batch, err)
	}
	meta, ok := rfs.nodes.metaOf(file.Ino)
	if !ok || meta.revision != 3 || meta.mode != 0o600 || meta.size != 5 {
		t.Fatalf("batch Attr did not refresh f1 metadata: %+v", meta)
	}
	if _, ok := rfs.nodes.inoOf("extra"); ok {
		t.Fatal("BatchRead allocated an inode for an unrequested Attr")
	}
	if rfs.nodes.count() != countBefore {
		t.Fatalf("BatchRead changed node count from %d to %d", countBefore, rfs.nodes.count())
	}
	if _, ok := rfs.readPlans.get(file.Ino, 0); ok {
		t.Fatal("BatchRead revision refresh did not invalidate the cached read plan")
	}

	if _, _, err := rfs.Create(ctx, inofs.RootIno, "x", 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("published Create = %v, want ErrReadOnly", err)
	}
	if _, err := rfs.Mkdir(ctx, inofs.RootIno, "x", 0o755); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("published Mkdir = %v, want ErrReadOnly", err)
	}
	if _, err := rfs.WriteAt(ctx, file.Ino, 0, []byte("x")); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("published WriteAt = %v, want ErrReadOnly", err)
	}
	if readOnlyCallback.Load() != 0 {
		t.Fatalf("published operations triggered OnReadOnly %d times", readOnlyCallback.Load())
	}
	if s.sseHits.Load() != 0 {
		t.Fatalf("published remote opened %d SSE connections", s.sseHits.Load())
	}
}

func TestPublishedRemoteStartValidationAndRetry(t *testing.T) {
	ctx := context.Background()

	t.Run("per-target verification state", func(t *testing.T) {
		s := newPublishedProbeServer(t)
		first := s.newRemote(t, nil)
		second := s.newRemote(t, nil)
		if first.publishedVerified.Load() || second.publishedVerified.Load() {
			t.Fatal("new targets must start unverified")
		}
		if err := first.Start(ctx); err != nil {
			t.Fatalf("first Start: %v", err)
		}
		if !first.publishedVerified.Load() || second.publishedVerified.Load() {
			t.Fatal("publishedVerified must be per target")
		}
		if err := second.Start(ctx); err != nil {
			t.Fatalf("second Start: %v", err)
		}
		if !second.publishedVerified.Load() {
			t.Fatal("second target did not verify")
		}
	})

	t.Run("fresh probes even with configured capabilities", func(t *testing.T) {
		s := newPublishedProbeServer(t)
		preloaded := validPublishedCapabilities()
		rfs := s.newRemote(t, func(cfg *Config) { cfg.Capabilities = &preloaded })
		if err := rfs.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if s.capsHits.Load() != 1 || s.rootHits.Load() != 1 {
			t.Fatalf("published Start probes = caps:%d root:%d, want 1/1", s.capsHits.Load(), s.rootHits.Load())
		}
		if !rfs.publishedVerified.Load() {
			t.Fatal("publishedVerified is false after fresh probes")
		}
	})

	capsMutations := []struct {
		name   string
		mutate func(*publishedReply)
	}{
		{"drive_id mismatch", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.DriveID = "other" })},
		{"view kind mismatch", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.View.Kind = client.V2MetaViewMain })},
		{"view drive mismatch", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.View.DriveID = "other" })},
		{"base root", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.BaseRootPath = "/sub" })},
		{"root id", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.RootID = "other" })},
		{"read only false", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.ReadOnly = false })},
		{"supported views", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.SupportedViews = []string{"main"} })},
		{"pseudo roots", mutatePublishedCaps(func(c *client.V2MetaCapabilitiesResponse) { c.PseudoRoots = []string{"/"} })},
		{"header missing", func(r *publishedReply) { r.headers = nil }},
		{"header duplicate", func(r *publishedReply) { r.headers = []string{publishedTestDriveID, publishedTestDriveID} }},
		{"header wrong", func(r *publishedReply) { r.headers = []string{"other"} }},
	}
	for _, tc := range capsMutations {
		t.Run("caps/"+tc.name, func(t *testing.T) {
			s := newPublishedProbeServer(t)
			reply := okPublishedReply(validPublishedCapabilities())
			tc.mutate(&reply)
			s.setCapsReply(func() publishedReply { return reply })
			rfs := s.newRemote(t, nil)
			err := rfs.Start(ctx)
			if err == nil {
				t.Fatal("Start succeeded with invalid capabilities")
			}
			if errors.Is(err, inofs.ErrNotFound) || inofs.ToErrno(err) != syscall.EIO {
				t.Fatalf("Start err = %v (errno %v), want protocol EIO", err, inofs.ToErrno(err))
			}
			if rfs.publishedVerified.Load() {
				t.Fatal("invalid capabilities set publishedVerified")
			}
		})
	}
	for _, tc := range []struct {
		name  string
		reply publishedReply
	}{
		{"caps/path not found", errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, publishedTestDriveID)},
		{"caps/fs not found", errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedFSNotFound, 2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newPublishedProbeServer(t)
			reply := tc.reply
			s.setCapsReply(func() publishedReply { return reply })
			rfs := s.newRemote(t, nil)
			err := rfs.Start(ctx)
			if err == nil || errors.Is(err, inofs.ErrNotFound) || inofs.ToErrno(err) != syscall.EIO {
				t.Fatalf("Start err = %v (errno %v), want protocol EIO", err, inofs.ToErrno(err))
			}
			if rfs.publishedVerified.Load() {
				t.Fatal("failed capabilities probe set publishedVerified")
			}
		})
	}

	rootMutations := []struct {
		name  string
		reply func() publishedReply
	}{
		{"file kind", func() publishedReply {
			return okPublishedReply(client.V2MetaGetAttrResponse{Attr: publishedTestAttr("root", client.V2MetaKindFile, 1, 0, 0o644)})
		}},
		{"node id", func() publishedReply {
			return okPublishedReply(client.V2MetaGetAttrResponse{Attr: publishedTestAttr("other", client.V2MetaKindDir, 1, 0, 0o755)})
		}},
		{"virtual root", func() publishedReply {
			attr := publishedTestAttr("root", client.V2MetaKindDir, 1, 0, 0o755)
			attr.Virtual = true
			return okPublishedReply(client.V2MetaGetAttrResponse{Attr: attr})
		}},
		{"header missing", func() publishedReply {
			return publishedReply{status: http.StatusOK, body: validPublishedRoot()}
		}},
		{"header duplicate", func() publishedReply {
			return publishedReply{status: http.StatusOK, body: validPublishedRoot(), headers: []string{publishedTestDriveID, publishedTestDriveID}}
		}},
		{"header wrong", func() publishedReply {
			return publishedReply{status: http.StatusOK, body: validPublishedRoot(), headers: []string{"other"}}
		}},
		{"path not found", func() publishedReply {
			return errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, publishedTestDriveID)
		}},
		{"fs not found", func() publishedReply {
			return errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedFSNotFound, 2)
		}},
	}
	for _, tc := range rootMutations {
		t.Run("root/"+tc.name, func(t *testing.T) {
			s := newPublishedProbeServer(t)
			reply := tc.reply()
			s.setNodeReply(func(nodeID string) (publishedReply, bool) {
				if nodeID == "root" {
					return reply, true
				}
				return publishedReply{}, false
			})
			rfs := s.newRemote(t, func(cfg *Config) {
				cfg.OnPublishedRoot = func(inofs.Attr, time.Time) { t.Error("invalid probe seeded the cache") }
			})
			err := rfs.Start(ctx)
			if err == nil {
				t.Fatal("Start succeeded with invalid root probe")
			}
			if errors.Is(err, inofs.ErrNotFound) || inofs.ToErrno(err) != syscall.EIO {
				t.Fatalf("Start err = %v (errno %v), want protocol EIO", err, inofs.ToErrno(err))
			}
			if rfs.publishedVerified.Load() {
				t.Fatal("invalid root probe set publishedVerified")
			}
		})
	}

	t.Run("canceled root probe leaves no cached attributes", func(t *testing.T) {
		s := newPublishedProbeServer(t)
		probeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		s.setNodeReply(func(string) (publishedReply, bool) {
			cancel()
			return okPublishedReply(validPublishedRoot()), true
		})
		rfs := s.newRemote(t, func(cfg *Config) {
			cfg.OnPublishedRoot = func(inofs.Attr, time.Time) { t.Error("canceled probe seeded the cache") }
		})
		if err := rfs.Start(probeCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start = %v, want cancellation", err)
		}
	})

	t.Run("transient caps failure retries", func(t *testing.T) {
		s := newPublishedProbeServer(t)
		var capsCalls atomic.Int32
		s.setCapsReply(func() publishedReply {
			if capsCalls.Add(1) == 1 {
				return publishedReply{status: http.StatusTooManyRequests, body: client.V2MetaErrorResponse{Message: "slow down"}}
			}
			return okPublishedReply(validPublishedCapabilities())
		})
		rfs := s.newRemote(t, nil)
		err := rfs.Start(ctx)
		if !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("first Start = %v, want ErrAgain", err)
		}
		if rfs.publishedVerified.Load() {
			t.Fatal("transient failure set publishedVerified")
		}
		if err := rfs.Start(ctx); err != nil {
			t.Fatalf("retry Start: %v", err)
		}
		if capsCalls.Load() != 2 || s.capsHits.Load() != 2 {
			t.Fatalf("caps probes = %d/%d, want 2/2", capsCalls.Load(), s.capsHits.Load())
		}
		if !rfs.publishedVerified.Load() {
			t.Fatal("retry did not verify target")
		}
	})
}

func mutatePublishedCaps(mutate func(*client.V2MetaCapabilitiesResponse)) func(*publishedReply) {
	return func(reply *publishedReply) {
		caps := reply.body.(client.V2MetaCapabilitiesResponse)
		mutate(&caps)
		reply.body = caps
	}
}

func TestPublishedRemote200ProofRequired(t *testing.T) {
	ctx := context.Background()
	variants := []struct {
		name    string
		headers []string
	}{
		{"missing", nil},
		{"duplicate", []string{publishedTestDriveID, publishedTestDriveID}},
		{"wrong", []string{"other"}},
	}
	endpoints := []string{"lookup", "getattr", "readdir", "readlink", "read-plan", "batch-read"}

	for _, endpoint := range endpoints {
		for _, variant := range variants {
			t.Run(endpoint+"/"+variant.name, func(t *testing.T) {
				s := newPublishedProbeServer(t)
				fileAttr := publishedTestAttr("n_new", client.V2MetaKindFile, 9, 4, 0o600)
				updatedAttr := publishedTestAttr("f1", client.V2MetaKindFile, 9, 4, 0o600)
				s.setNodeReply(func(nodeID string) (publishedReply, bool) {
					switch nodeID {
					case "root":
						return okPublishedReply(validPublishedRoot()), true
					case "f1":
						return publishedReply{status: http.StatusOK, body: client.V2MetaGetAttrResponse{Attr: updatedAttr}, headers: variant.headers}, true
					default:
						return publishedReply{}, false
					}
				})
				s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
					switch r.URL.Path {
					case "/v2/meta/lookup":
						var req client.V2MetaLookupRequest
						if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
							return false
						}
						s.assertView(req.View)
						s.writeReply(w, publishedReply{status: http.StatusOK, body: client.V2MetaLookupResponse{Attr: fileAttr}, headers: variant.headers})
						return true
					case "/v2/meta/readdir":
						var req client.V2MetaReadDirRequest
						if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
							return false
						}
						s.assertView(req.View)
						s.writeReply(w, publishedReply{status: http.StatusOK, body: client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{
							Name: "new", NodeID: "n_new", Kind: client.V2MetaKindFile, Attr: &fileAttr,
						}}}, headers: variant.headers})
						return true
					case "/v2/meta/readlink":
						var req client.V2MetaReadLinkRequest
						if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
							return false
						}
						s.assertView(req.View)
						s.writeReply(w, publishedReply{status: http.StatusOK, body: client.V2MetaReadLinkResponse{Target: "target"}, headers: variant.headers})
						return true
					case "/v2/meta/read-plan":
						var req client.V2MetaReadPlanRequest
						if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
							return false
						}
						s.assertView(req.View)
						s.writeReply(w, publishedReply{status: http.StatusOK, body: client.V2MetaReadPlanResponse{
							Attr:             updatedAttr,
							InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("data")),
						}, headers: variant.headers})
						return true
					case "/v2/meta/batch-read":
						var req client.V2MetaBatchReadRequest
						if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
							return false
						}
						s.assertView(req.View)
						s.writeReply(w, publishedReply{status: http.StatusOK, body: client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{{
							NodeID:           "f1",
							Status:           client.V2MetaBatchStatusOK,
							InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("data")),
							Revision:         9,
							Attr:             &updatedAttr,
						}}}, headers: variant.headers})
						return true
					default:
						return false
					}
				})

				rfs := s.startVerified(t, nil)
				dir := rfs.nodes.intern(publishedTestAttr("d1", client.V2MetaKindDir, 1, 0, 0o755), 0)
				file := rfs.nodes.intern(publishedTestAttr("f1", client.V2MetaKindFile, 2, 4, 0o644), 0)
				sym := rfs.nodes.intern(publishedTestAttr("l1", client.V2MetaKindSymlink, 1, 6, 0o777), 0)

				var err error
				switch endpoint {
				case "lookup":
					_, err = rfs.Lookup(ctx, inofs.RootIno, "f")
				case "getattr":
					_, err = rfs.GetAttr(ctx, file.Ino)
				case "readdir":
					_, err = rfs.ReadDir(ctx, dir.Ino)
				case "readlink":
					_, err = rfs.ReadLink(ctx, sym.Ino)
				case "read-plan":
					buf := make([]byte, 1)
					_, err = rfs.ReadAt(ctx, file.Ino, 0, buf)
				case "batch-read":
					_, err = rfs.BatchRead(ctx, []uint64{file.Ino})
				}
				if err == nil {
					t.Fatalf("%s succeeded with invalid 200 proof header", endpoint)
				}
				if errors.Is(err, inofs.ErrNotFound) || inofs.ToErrno(err) != syscall.EIO {
					t.Fatalf("%s err = %v (errno %v), want protocol EIO", endpoint, err, inofs.ToErrno(err))
				}
				if _, ok := rfs.nodes.inoOf("n_new"); ok {
					t.Fatalf("%s interned an inode before validating response proof", endpoint)
				}
				if meta, ok := rfs.nodes.metaOf(file.Ino); !ok || meta.revision != 2 {
					t.Fatalf("%s updated node table before validating response proof: %+v", endpoint, meta)
				}
				if _, ok := rfs.readPlans.get(file.Ino, 0); ok {
					t.Fatalf("%s cached a read plan before validating response proof", endpoint)
				}
			})
		}
	}
}

func TestPublishedRemotePathMissProof(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name         string
		reply        publishedReply
		wantNotFound bool
	}{
		{"matching proof", errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, publishedTestDriveID), true},
		{"missing proof", errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2), false},
		{"duplicate proof", errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, publishedTestDriveID, publishedTestDriveID), false},
		{"wrong proof", errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, "other"), false},
		{"fs not found", errPublishedReply(http.StatusNotFound, client.V2MetaErrCodePublishedFSNotFound, 2), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newPublishedProbeServer(t)
			reply := tc.reply
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/v2/meta/lookup" {
					return false
				}
				var req client.V2MetaLookupRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					return false
				}
				s.assertView(req.View)
				s.writeReply(w, reply)
				return true
			})
			rfs := s.startVerified(t, nil)
			_, err := rfs.Lookup(ctx, inofs.RootIno, "missing")
			if tc.wantNotFound {
				if !errors.Is(err, inofs.ErrNotFound) {
					t.Fatalf("Lookup err = %v, want ErrNotFound", err)
				}
			} else if err == nil || errors.Is(err, inofs.ErrNotFound) || inofs.ToErrno(err) != syscall.EIO {
				t.Fatalf("Lookup err = %v (errno %v), want protocol EIO", err, inofs.ToErrno(err))
			}
			if rfs.nodes.count() != 1 {
				t.Fatalf("failed lookup changed node count to %d, want root only", rfs.nodes.count())
			}
		})
	}
}

func publishedTestMetaErr(status int, code string, errno int, headers ...string) *client.V2MetaError {
	return &client.V2MetaError{
		StatusCode:    status,
		Code:          code,
		Errno:         errno,
		Message:       code,
		PublishedFSID: headers,
	}
}

func TestPublishedRemoteErrorClassifierMatrix(t *testing.T) {
	rfs, err := New(Config{Client: client.New("http://127.0.0.1:1", ""), View: publishedTestView()})
	if err != nil {
		t.Fatalf("remote.New: %v", err)
	}
	tests := []struct {
		name         string
		verified     bool
		err          error
		wantErrno    syscall.Errno
		wantNotFound bool
		wantIs       []error
	}{
		{"unverified bare 400", false, publishedTestMetaErr(400, "", 0), syscall.EIO, false, nil},
		{"unverified bare 404", false, publishedTestMetaErr(404, "", 0), syscall.EIO, false, nil},
		{"unverified bare 501", false, publishedTestMetaErr(501, "", 0), syscall.EIO, false, nil},
		{"unverified fs not found", false, publishedTestMetaErr(404, client.V2MetaErrCodePublishedFSNotFound, 2), syscall.EIO, false, nil},
		{"unverified path not found", false, publishedTestMetaErr(404, client.V2MetaErrCodePublishedPathNotFound, 2, publishedTestDriveID), syscall.EIO, false, nil},
		{"unverified unavailable", false, publishedTestMetaErr(503, client.V2MetaErrCodePublishedFSUnavailable, 11), syscall.EAGAIN, false, []error{inofs.ErrAgain}},
		{"unverified rate limited", false, publishedTestMetaErr(429, "", 0), syscall.EAGAIN, false, []error{inofs.ErrAgain}},
		{"unverified unauthorized", false, publishedTestMetaErr(401, client.V2MetaErrCodeUnauthorized, 13), syscall.EACCES, false, []error{inofs.ErrAccess}},
		{"unverified read only", false, publishedTestMetaErr(403, client.V2MetaErrCodeReadOnly, 30), syscall.EROFS, false, []error{inofs.ErrReadOnly}},
		{"unverified access denied", false, publishedTestMetaErr(403, client.V2MetaErrCodeAccessDenied, 13), syscall.EACCES, false, []error{inofs.ErrAccess}},
		{"unverified timeout", false, publishedTestMetaErr(504, client.V2MetaErrCodeTimeout, 110), syscall.ETIMEDOUT, false, []error{context.DeadlineExceeded}},
		{"verified path miss", true, publishedTestMetaErr(404, client.V2MetaErrCodePublishedPathNotFound, 2, publishedTestDriveID), syscall.ENOENT, true, []error{inofs.ErrNotFound}},
		{"verified path miss missing header", true, publishedTestMetaErr(404, client.V2MetaErrCodePublishedPathNotFound, 2), syscall.EIO, false, nil},
		{"verified path miss duplicate header", true, publishedTestMetaErr(404, client.V2MetaErrCodePublishedPathNotFound, 2, publishedTestDriveID, publishedTestDriveID), syscall.EIO, false, nil},
		{"verified path miss wrong header", true, publishedTestMetaErr(404, client.V2MetaErrCodePublishedPathNotFound, 2, "other"), syscall.EIO, false, nil},
		{"verified fs not found", true, publishedTestMetaErr(404, client.V2MetaErrCodePublishedFSNotFound, 2), syscall.EIO, false, nil},
		{"verified invalid argument", true, publishedTestMetaErr(400, client.V2MetaErrCodeInvalidArgument, 22), syscall.EINVAL, false, []error{inofs.ErrInvalid}},
		{"verified name too long", true, publishedTestMetaErr(400, client.V2MetaErrCodeNameTooLong, 36), syscall.ENAMETOOLONG, false, []error{inofs.ErrNameTooLong}},
		{"verified not a directory", true, publishedTestMetaErr(409, client.V2MetaErrCodeNotADirectory, 20), syscall.ENOTDIR, false, []error{inofs.ErrNotDir}},
		{"verified is a directory", true, publishedTestMetaErr(409, client.V2MetaErrCodeIsADirectory, 21), syscall.EISDIR, false, []error{inofs.ErrIsDir}},
		{"verified revision conflict", true, publishedTestMetaErr(409, client.V2MetaErrCodeRevisionConflict, 11), syscall.EAGAIN, false, []error{inofs.ErrAgain}},
		{"verified range", true, publishedTestMetaErr(416, client.V2MetaErrCodeRangeNotSatisfiable, 22, publishedTestDriveID), syscall.ERANGE, false, []error{inofs.ErrRange}},
		{"verified range missing header", true, publishedTestMetaErr(416, client.V2MetaErrCodeRangeNotSatisfiable, 22), syscall.EIO, false, nil},
		{"verified invalid argument wrong errno", true, publishedTestMetaErr(400, client.V2MetaErrCodeInvalidArgument, 99), syscall.EIO, false, nil},
		{"verified unlisted conflict", true, publishedTestMetaErr(409, client.V2MetaErrCodeLayoutConflict, 22), syscall.EIO, false, nil},
		{"verified read only", true, publishedTestMetaErr(403, client.V2MetaErrCodeReadOnly, 30), syscall.EROFS, false, []error{inofs.ErrReadOnly}},
		{"verified access denied", true, publishedTestMetaErr(403, client.V2MetaErrCodeAccessDenied, 13), syscall.EACCES, false, []error{inofs.ErrAccess}},
		{"verified unauthorized", true, publishedTestMetaErr(401, client.V2MetaErrCodeUnauthorized, 13), syscall.EACCES, false, []error{inofs.ErrAccess}},
		{"verified unavailable", true, publishedTestMetaErr(503, client.V2MetaErrCodePublishedFSUnavailable, 11), syscall.EAGAIN, false, []error{inofs.ErrAgain}},
		{"verified rate limited", true, publishedTestMetaErr(429, "", 0), syscall.EAGAIN, false, []error{inofs.ErrAgain}},
		{"verified internal", true, publishedTestMetaErr(500, client.V2MetaErrCodeInternal, 5), syscall.EAGAIN, false, []error{inofs.ErrAgain}},
		{"verified canceled", true, publishedTestMetaErr(499, client.V2MetaErrCodeCanceled, 125), syscall.ECANCELED, false, []error{context.Canceled}},
		{"verified timeout", true, publishedTestMetaErr(504, client.V2MetaErrCodeTimeout, 110), syscall.ETIMEDOUT, false, []error{context.DeadlineExceeded}},
		{"context canceled", true, context.Canceled, syscall.ECANCELED, false, []error{context.Canceled}},
		{"context deadline", true, context.DeadlineExceeded, syscall.ETIMEDOUT, false, []error{context.DeadlineExceeded}},
		{"network timeout", true, &net.DNSError{Err: "timeout", IsTimeout: true}, syscall.ETIMEDOUT, false, []error{context.DeadlineExceeded}},
		{"network failure", true, &net.DNSError{Err: "dns"}, syscall.EAGAIN, false, []error{inofs.ErrAgain}},
		{"protocol decode", true, &client.V2MetaProtocolError{Endpoint: "/v2/meta/getattr", Err: errors.New("bad json")}, syscall.EIO, false, nil},
		{"unknown error", true, errors.New("boom"), syscall.EIO, false, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rfs.publishedVerified.Store(tc.verified)
			got := rfs.mapError(tc.err)
			if got == nil {
				t.Fatal("mapError returned nil")
			}
			if errno := inofs.ToErrno(got); errno != tc.wantErrno {
				t.Fatalf("ToErrno(%v) = %v, want %v", got, errno, tc.wantErrno)
			}
			if errors.Is(got, inofs.ErrNotFound) != tc.wantNotFound {
				t.Fatalf("errors.Is(%v, ErrNotFound) = %v, want %v", got, errors.Is(got, inofs.ErrNotFound), tc.wantNotFound)
			}
			for _, target := range tc.wantIs {
				if !errors.Is(got, target) {
					t.Fatalf("errors.Is(%v, %v) = false, want true", got, target)
				}
			}
			var pe *client.PublishedError
			if !errors.As(got, &pe) {
				t.Fatalf("mapped error %T lost PublishedError provenance", got)
			}
		})
	}
}

func TestPublishedRemoteBatchReadProofAndAttrRefresh(t *testing.T) {
	ctx := context.Background()
	initialAttr := publishedTestAttr("f1", client.V2MetaKindFile, 2, 3, 0o644)
	updatedAttr := publishedTestAttr("f1", client.V2MetaKindFile, 7, 4, 0o600)
	extraAttr := publishedTestAttr("extra", client.V2MetaKindFile, 9, 1, 0o644)
	var badHeader atomic.Bool

	s := newPublishedProbeServer(t)
	s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/v2/meta/read-plan":
			var req client.V2MetaReadPlanRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return false
			}
			s.assertView(req.View)
			s.writeReply(w, okPublishedReply(client.V2MetaReadPlanResponse{
				Attr:             initialAttr,
				InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("old")),
			}))
			return true
		case "/v2/meta/batch-read":
			var req client.V2MetaBatchReadRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return false
			}
			s.assertView(req.View)
			headers := []string{publishedTestDriveID}
			if badHeader.Load() {
				headers = nil
			}
			s.writeReply(w, publishedReply{
				status: http.StatusOK,
				body: client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{
					{NodeID: "f1", Status: client.V2MetaBatchStatusOK, InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("new!")), Revision: 7, Attr: &updatedAttr},
					{NodeID: "missing", Status: client.V2MetaBatchStatusNotFound},
					{NodeID: "extra", Status: client.V2MetaBatchStatusNotInline, Attr: &extraAttr},
				}},
				headers: headers,
			})
			return true
		default:
			return false
		}
	})

	rfs := s.startVerified(t, nil)
	f1 := rfs.nodes.intern(initialAttr, 0).Ino
	missing := rfs.nodes.intern(publishedTestAttr("missing", client.V2MetaKindFile, 1, 1, 0o644), 0).Ino
	countBefore := rfs.nodes.count()

	buf := make([]byte, 3)
	if n, err := rfs.ReadAt(ctx, f1, 0, buf); err != nil || n != 3 || string(buf) != "old" {
		t.Fatalf("prime ReadAt = (%d, %q, %v)", n, buf, err)
	}
	if _, ok := rfs.readPlans.get(f1, 0); !ok {
		t.Fatal("prime ReadAt did not cache the read plan")
	}

	badHeader.Store(false)
	data, err := rfs.BatchRead(ctx, []uint64{f1, missing})
	if err != nil {
		t.Fatalf("BatchRead = %v", err)
	}
	if got := string(data[f1]); got != "new!" {
		t.Fatalf("BatchRead f1 = %q, want new!", got)
	}
	meta, ok := rfs.nodes.metaOf(f1)
	if !ok || meta.revision != 7 || meta.mode != 0o600 || meta.size != 4 {
		t.Fatalf("BatchRead Attr refresh = %+v, want rev=7 mode=0600 size=4", meta)
	}
	if _, ok := rfs.nodes.inoOf("extra"); ok {
		t.Fatal("BatchRead allocated an inode for an unrequested Attr")
	}
	if rfs.nodes.count() != countBefore {
		t.Fatalf("BatchRead changed node count from %d to %d", countBefore, rfs.nodes.count())
	}
	if _, ok := rfs.readPlans.get(f1, 0); ok {
		t.Fatal("BatchRead Attr revision did not invalidate the cached read plan")
	}

	badHeader.Store(true)
	data, err = rfs.BatchRead(ctx, []uint64{f1, missing})
	if err == nil || errors.Is(err, inofs.ErrNotFound) || inofs.ToErrno(err) != syscall.EIO {
		t.Fatalf("BatchRead without proof = (%v, %v), want protocol EIO", data, err)
	}
	if len(data) != 0 {
		t.Fatalf("BatchRead consumed data without proof: %v", data)
	}
	if meta, ok := rfs.nodes.metaOf(f1); !ok || meta.revision != 7 {
		t.Fatalf("unproved BatchRead changed node metadata: %+v", meta)
	}
}
