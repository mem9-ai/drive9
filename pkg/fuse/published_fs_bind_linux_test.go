//go:build linux

package fuse

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fuse/adapter"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/remote"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

type publishedKernelNode struct {
	attr     client.V2MetaAttr
	data     []byte
	children map[string]string
}

type publishedKernelTree struct {
	nodes map[string]*publishedKernelNode
}

func newPublishedKernelTree() *publishedKernelTree {
	t := &publishedKernelTree{nodes: make(map[string]*publishedKernelNode)}
	t.nodes["root"] = &publishedKernelNode{
		attr:     client.V2MetaAttr{NodeID: "root", Kind: client.V2MetaKindDir, Mode: 0o755, Nlink: 2, Revision: 1, StorageType: "db9", ContentLayout: "single"},
		children: make(map[string]string),
	}
	return t
}

func (t *publishedKernelTree) addDir(parent, name, id string) {
	n := &publishedKernelNode{
		attr:     client.V2MetaAttr{NodeID: id, Kind: client.V2MetaKindDir, Mode: 0o755, Nlink: 2, Revision: 1, StorageType: "db9", ContentLayout: "single"},
		children: make(map[string]string),
	}
	t.nodes[id] = n
	t.nodes[parent].children[name] = id
}

func (t *publishedKernelTree) addFile(parent, name, id, data string) {
	n := &publishedKernelNode{
		attr: client.V2MetaAttr{NodeID: id, Kind: client.V2MetaKindFile, Mode: 0o644, Nlink: 1, Revision: 1, StorageType: "db9", ContentLayout: "single", Size: int64(len(data))},
		data: []byte(data),
	}
	t.nodes[id] = n
	t.nodes[parent].children[name] = id
}

type publishedKernelMock struct {
	base              *v2MockMetaServer
	srv               *httptest.Server
	mu                sync.Mutex
	published         map[string]*publishedKernelTree
	publishedReads    atomic.Int32
	publishedBatches  []client.V2MetaBatchReadRequest
	expirePlans       atomic.Bool
	publishedCaps     atomic.Int32
	publishedGetAttrs atomic.Int32
	mutations         atomic.Int32

	interruptDirTID     atomic.Int32
	gateReadPlanOn      atomic.Bool
	gateReadPlanEntered chan struct{}
	gateReadPlanRelease chan struct{}
	gateReadPlanOnce    sync.Once
}

func newPublishedKernelMock(t *testing.T) *publishedKernelMock {
	t.Helper()
	m := &publishedKernelMock{
		base:                newV2MockMetaServer(t),
		published:           make(map[string]*publishedKernelTree),
		gateReadPlanEntered: make(chan struct{}),
		gateReadPlanRelease: make(chan struct{}),
	}
	m.seedMainLocked()
	a := newPublishedKernelTree()
	a.addFile("root", "tool.txt", "a_tool", "published-A")
	a.addFile("root", "a-only.txt", "a_only", "A-only")
	a.addDir("root", "nested", "a_nested")
	a.addFile("a_nested", "inside.txt", "a_inside", "A-inside")
	b := newPublishedKernelTree()
	b.addFile("root", "tool.txt", "b_tool", "published-B")
	b.addFile("root", "b-only.txt", "b_only", "B-only")
	m.published["drive_a"] = a
	m.published["drive_b"] = b
	m.srv = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *publishedKernelMock) seedMainLocked() {
	m.base.mu.Lock()
	defer m.base.mu.Unlock()
	nowMs := time.Now().UnixMilli()
	root := m.base.nodes["root"]
	root.mode = 0o700
	root.nlink = 7
	addDir := func(parent, name, id string) {
		m.base.nodes[id] = &v2TestNode{
			id: id, kind: client.V2MetaKindDir, mode: 0o755, nlink: 2, revision: 1,
			storageType: "db9", contentLayout: "single", mtimeMs: nowMs, ctimeMs: nowMs,
			children: make(map[string]string),
		}
		m.base.nodes[parent].children[name] = id
	}
	addFile := func(parent, name, id, data string) {
		m.base.nodes[id] = &v2TestNode{
			id: id, kind: client.V2MetaKindFile, mode: 0o644, nlink: 1, revision: 1,
			storageType: "db9", contentLayout: "single", mtimeMs: nowMs, ctimeMs: nowMs,
			data: []byte(data),
		}
		if parent != "" {
			m.base.nodes[parent].children[name] = id
		}
	}
	addDir("root", "docs", "m_docs")
	addDir("root", "deps", "m_deps")
	addFile("m_docs", "note.txt", "m_note", "main-note")
	addFile("m_deps", "alpha.txt", "m_alpha", "main-alpha")
	addDir("m_deps", "go", "m_go")
	addFile("m_go", "old.txt", "m_old", "main-old")
}

func (m *publishedKernelMock) mainData(id string) string {
	m.base.mu.Lock()
	defer m.base.mu.Unlock()
	if n := m.base.nodes[id]; n != nil {
		return string(n.data)
	}
	return ""
}

func (m *publishedKernelMock) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/fs/" && r.Method == http.MethodGet {
		writeV2TestJSON(w, http.StatusOK, struct {
			Entries []client.FileInfo `json:"entries"`
		}{Entries: []client.FileInfo{}})
		return
	}
	if r.URL.Path == "/v1/tokens" && r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"tokens":[]}`)
		return
	}
	if r.URL.Path == "/v2/meta/capabilities" && r.URL.Query().Get("view") == string(client.V2MetaViewPublished) {
		m.handlePublishedCapabilities(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v2/meta/") && r.Method == http.MethodPost {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeV2TestErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "read request body")
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		var peek struct {
			View   client.V2MetaView `json:"view"`
			NodeID string            `json:"node_id"`
		}
		_ = json.Unmarshal(body, &peek)
		if peek.View.Kind == client.V2MetaViewPublished {
			m.handlePublished(w, r, peek.View.DriveID, body)
			return
		}
		if r.URL.Path == "/v2/meta/read-plan" && m.gateReadPlanOn.Load() && peek.NodeID == "m_note" {
			m.gateReadPlanOnce.Do(func() { close(m.gateReadPlanEntered) })
			select {
			case <-m.gateReadPlanRelease:
			case <-r.Context().Done():
				return
			}
		}
	}
	m.base.serveHTTP(w, r)
}

func writePublishedKernelErr(w http.ResponseWriter, status int, code string, errno int, driveID string, proof bool) {
	if proof {
		w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
	}
	writeV2TestErr(w, status, code, errno, "published kernel fixture error")
}

func (m *publishedKernelMock) handlePublishedCapabilities(w http.ResponseWriter, r *http.Request) {
	m.publishedCaps.Add(1)
	driveID := r.URL.Query().Get("drive_id")
	if driveID == "" {
		writePublishedKernelErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, driveID, false)
		return
	}
	m.mu.Lock()
	_, ok := m.published[driveID]
	m.mu.Unlock()
	if !ok {
		writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedFSNotFound, 2, driveID, false)
		return
	}
	w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
	writeV2TestJSON(w, http.StatusOK, client.V2MetaCapabilitiesResponse{
		DriveID:        driveID,
		View:           client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: driveID},
		BaseRootPath:   "/",
		SupportedViews: []string{string(client.V2MetaViewPublished)},
		RootID:         "root",
		ReadOnly:       true,
		PseudoRoots:    []string{},
		EventSeq:       1,
		Capabilities: client.V2MetaCapabilities{
			InlineThreshold:     64 << 10,
			MaxInlineBytes:      4 << 20,
			MaxBlockSize:        4 << 20,
			ChunkWindowSize:     64 << 20,
			MaxReadPlanBlocks:   512,
			MaxBatchReadItems:   128,
			MaxBatchReadBytes:   4 << 20,
			MaxBatchCreateItems: 64,
			MaxBatchCreateBytes: 4 << 20,
			CopyRange:           true,
		},
	})
}

func publishedKernelAttr(n *publishedKernelNode) client.V2MetaAttr {
	attr := n.attr
	attr.Size = int64(len(n.data))
	if attr.Kind == client.V2MetaKindDir {
		attr.Size = 0
	}
	return attr
}

func (m *publishedKernelMock) handlePublished(w http.ResponseWriter, r *http.Request, driveID string, body []byte) {
	m.mu.Lock()
	tree := m.published[driveID]
	m.mu.Unlock()
	if tree == nil {
		writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedFSNotFound, 2, driveID, false)
		return
	}
	switch r.URL.Path {
	case "/v2/meta/lookup":
		var req client.V2MetaLookupRequest
		if json.Unmarshal(body, &req) != nil {
			writePublishedKernelErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, driveID, false)
			return
		}
		parent := tree.nodes[req.ParentID]
		if parent == nil || parent.attr.Kind != client.V2MetaKindDir {
			writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, driveID, true)
			return
		}
		child := tree.nodes[parent.children[req.Name]]
		if child == nil {
			writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, driveID, true)
			return
		}
		w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaLookupResponse{Attr: publishedKernelAttr(child)})
	case "/v2/meta/getattr":
		m.publishedGetAttrs.Add(1)
		var req client.V2MetaGetAttrRequest
		if json.Unmarshal(body, &req) != nil {
			writePublishedKernelErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, driveID, false)
			return
		}
		n := tree.nodes[req.NodeID]
		if n == nil {
			writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, driveID, true)
			return
		}
		w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaGetAttrResponse{Attr: publishedKernelAttr(n)})
	case "/v2/meta/readdir":
		var req client.V2MetaReadDirRequest
		if json.Unmarshal(body, &req) != nil {
			writePublishedKernelErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, driveID, false)
			return
		}
		if tid := m.interruptDirTID.Swap(0); tid != 0 {
			// Interrupt the thread blocked in openat only after its HTTP request arrives.
			if err := unix.Tgkill(os.Getpid(), int(tid), unix.SIGURG); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
				http.Error(w, "FUSE interrupt did not cancel readdir", http.StatusInternalServerError)
			}
			return
		}
		dir := tree.nodes[req.DirID]
		if dir == nil || dir.attr.Kind != client.V2MetaKindDir {
			writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, driveID, true)
			return
		}
		names := make([]string, 0, len(dir.children))
		for name := range dir.children {
			names = append(names, name)
		}
		sort.Strings(names)
		start := 0
		if req.Cursor != "" {
			var err error
			start, err = strconv.Atoi(req.Cursor)
			if err != nil || start < 0 || start > len(names) {
				writePublishedKernelErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, driveID, false)
				return
			}
		}
		end := len(names)
		if req.Limit > 0 && start+req.Limit < end {
			end = start + req.Limit
		}
		entries := make([]client.V2MetaDirEntry, 0, end-start)
		for _, name := range names[start:end] {
			n := tree.nodes[dir.children[name]]
			if n == nil {
				continue
			}
			attr := publishedKernelAttr(n)
			entries = append(entries, client.V2MetaDirEntry{Name: name, NodeID: n.attr.NodeID, Kind: n.attr.Kind, Attr: &attr})
		}
		next := ""
		if end < len(names) {
			next = strconv.Itoa(end)
		}
		w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaReadDirResponse{Entries: entries, NextCursor: next})
	case "/v2/meta/read-plan":
		m.publishedReads.Add(1)
		var expiry int64
		if m.expirePlans.Load() {
			expiry = 1
		}
		var req client.V2MetaReadPlanRequest
		if json.Unmarshal(body, &req) != nil {
			writePublishedKernelErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, driveID, false)
			return
		}
		n := tree.nodes[req.NodeID]
		if n == nil || n.attr.Kind != client.V2MetaKindFile {
			writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, driveID, true)
			return
		}
		size := int64(len(n.data))
		if req.Offset < 0 || (req.Offset >= size && size > 0) || req.Offset > size {
			writePublishedKernelErr(w, http.StatusRequestedRangeNotSatisfiable, client.V2MetaErrCodeRangeNotSatisfiable, 22, driveID, true)
			return
		}
		end := size
		if req.Length > 0 && req.Offset+req.Length < end {
			end = req.Offset + req.Length
		}
		w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaReadPlanResponse{
			ExpiresAtMs:      expiry,
			Attr:             publishedKernelAttr(n),
			InlineDataBase64: base64.StdEncoding.EncodeToString(n.data[req.Offset:end]),
			Extents:          []client.V2MetaReadExtent{},
		})
	case "/v2/meta/batch-read":
		var req client.V2MetaBatchReadRequest
		if json.Unmarshal(body, &req) != nil {
			writePublishedKernelErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, driveID, false)
			return
		}
		m.mu.Lock()
		m.publishedBatches = append(m.publishedBatches, req)
		m.mu.Unlock()
		items := make([]client.V2MetaBatchItem, len(req.NodeIDs))
		for i, id := range req.NodeIDs {
			n := tree.nodes[id]
			if n == nil || n.attr.Kind != client.V2MetaKindFile {
				items[i] = client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusNotFound}
				continue
			}
			attr := publishedKernelAttr(n)
			items[i] = client.V2MetaBatchItem{
				NodeID:           id,
				Status:           client.V2MetaBatchStatusOK,
				InlineDataBase64: base64.StdEncoding.EncodeToString(n.data),
				Revision:         n.attr.Revision,
				Attr:             &attr,
			}
		}
		w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaBatchReadResponse{Items: items})
	case "/v2/meta/readlink":
		writePublishedKernelErr(w, http.StatusNotFound, client.V2MetaErrCodePublishedPathNotFound, 2, driveID, true)
	default:
		m.mutations.Add(1)
		writePublishedKernelErr(w, http.StatusForbidden, client.V2MetaErrCodeReadOnly, 30, driveID, false)
	}
}

type publishedKernelRawFS struct {
	*viewRequestFS
	readdirPlusCalls atomic.Int32
}

func (f *publishedKernelRawFS) ReadDirPlus(cancel <-chan struct{}, in *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	f.readdirPlusCalls.Add(1)
	return f.viewRequestFS.ReadDirPlus(cancel, in, out)
}

type publishedKernelStack struct {
	budget *membudget.Budget
	raw    *publishedKernelRawFS
	mock   *publishedKernelMock
	cfg    MountConfig
	mp     string
	close  func()
	ctrl   *mountControlServer
	server *gofuse.Server
}

func newPublishedKernelStack(
	t *testing.T,
	mutate func(shortDir string, cfg *MountConfig),
) *publishedKernelStack {
	t.Helper()
	shortDir, mp := newShortFuseTestEnv(t)
	mock := newPublishedKernelMock(t)
	uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
	cfg := MountConfig{
		Server:                 mock.srv.URL,
		APIKey:                 "owner-key",
		MountPoint:             mp,
		RemoteRoot:             "/",
		CacheDir:               filepath.Join(shortDir, "cache"),
		Exclusive:              true,
		SyncMode:               "strict",
		WritePolicy:            "write-sync",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: uid, GID: gid},
	}
	if mutate != nil {
		mutate(shortDir, &cfg)
	}
	return mountPublishedKernelStack(t, mock, cfg)
}

func mountPublishedKernelStack(t *testing.T, mock *publishedKernelMock, cfg MountConfig) *publishedKernelStack {
	t.Helper()
	mp := cfg.MountPoint
	cfg.startup = newMountStartupState(cfg.ReadOnly)
	actorID := fmt.Sprintf("published-kernel-%d", time.Now().UnixNano())
	base := client.New(cfg.Server, cfg.APIKey)
	base.SetActor(actorID)
	mv, err := prepareMountView(context.Background(), cfg, base, actorID)
	if err != nil {
		t.Fatalf("prepareMountView: %v", err)
	}
	stack := &publishedKernelStack{budget: mv.memoryBudget, mock: mock, cfg: cfg, mp: mp}
	var serveDone chan struct{}
	stack.close = sync.OnceFunc(func() {
		mv.ready.Store(false)
		if stack.server != nil {
			if err := stack.server.Unmount(); err != nil {
				t.Errorf("unmount %s: %v", mp, err)
			}
			if serveDone != nil {
				select {
				case <-serveDone:
				case <-time.After(10 * time.Second):
					t.Errorf("FUSE server for %s did not stop", mp)
				}
			}
		}
		if stack.ctrl != nil {
			stack.ctrl.Close()
		}
		if err := mv.close(context.Background()); err != nil {
			t.Errorf("close mount view: %v", err)
		}
	})
	t.Cleanup(stack.close)

	mountCfg := cfg
	mountCfg.ReadOnly = mv.startup.readOnly.Initial()
	opts := newGoFuseMountOptions(mountCfg)
	opts.FsName = "drive9-" + actorID
	opts.DirectMountStrict = os.Geteuid() == 0
	stack.raw = &publishedKernelRawFS{viewRequestFS: mv.switcher.adapter}
	server, err := gofuse.NewServer(stack.raw, mp, opts)
	if err != nil {
		if os.Getenv("DRIVE9_REQUIRE_KERNEL_FUSE") == "1" {
			t.Fatal(err)
		}
		t.Skipf("cannot mount Linux FUSE: %v", err)
	}
	stack.server = server
	mv.server.Store(server)
	mv.ready.Store(true)
	f := mv.switcher.currentRuntime().runtimeFS()
	startCtx, startCancel := context.WithTimeout(context.Background(), 20*time.Second)
	f.Init2(startCtx)
	startCancel()
	if err := f.StartErr(); err != nil {
		t.Fatalf("runtime start: %v", err)
	}
	serveDone = make(chan struct{})
	go func() {
		defer close(serveDone)
		server.Serve()
	}()
	if err := server.WaitMount(); err != nil {
		t.Fatalf("wait mount: %v", err)
	}
	ctrl, err := startMountViewControlServer(mp, mv.switcher)
	if err != nil {
		t.Fatalf("start control server: %v", err)
	}
	stack.ctrl = ctrl
	return stack
}

func (s *publishedKernelStack) requestBind(path, fsid string) error {
	_, err := mountcontrol.RequestFSBindings(context.Background(), s.ctrl.SocketPath(), s.mp, &mountcontrol.FSBindingUpdate{Path: path, FSID: fsid})
	return err
}

func (s *publishedKernelStack) requestUnbind(path, fsid string) error {
	_, err := mountcontrol.RequestFSBindings(context.Background(), s.ctrl.SocketPath(), s.mp, &mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: fsid})
	return err
}

func (s *publishedKernelStack) bindEventually(path, fsid string) error {
	deadline := time.Now().Add(3 * time.Second)
	var last error
	for {
		last = s.requestBind(path, fsid)
		if last == nil {
			return nil
		}
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(last, &bindingErr) || bindingErr.Kind != "busy" || time.Now().After(deadline) {
			return last
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func requirePublishedKernelFuse(t *testing.T) {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); err != nil {
		if os.Getenv("DRIVE9_REQUIRE_KERNEL_FUSE") == "1" {
			t.Fatal(err)
		}
		t.Skipf("Linux FUSE unavailable: %v", err)
	}
}

func assertKernelFile(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Fatalf("ReadFile(%s) = %q, %v; want %q", path, got, err, want)
	}
}

func assertKernelReadOnly(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, syscall.EROFS) {
		t.Fatalf("error = %v, want EROFS", err)
	}
}

// Use fresh stacks for Router and kernel reads so neither can seed the other.
func testPublishedDemandKernel(t *testing.T, kernel bool) {
	t.Helper()
	s := newPublishedKernelStack(t, func(_ string, c *MountConfig) {
		c.ReadDirPrefetch = false
		c.PrefetchMaxFiles = 32
		c.PrefetchMaxFileBytes = 50000
		c.PrefetchMaxBytes = 1 << 20
		c.CacheSize = 4 << 20
		c.MemoryBudget = 32 << 20
	})
	tree := newPublishedKernelTree()
	name := func(i int) string { return fmt.Sprintf("n%03d", i) }
	payload := func(i int) string { return strings.Repeat(name(i)+"----", 128) }
	for i := 1; i <= 96; i++ {
		tree.addFile("root", name(i), name(i), payload(i))
	}
	s.mock.mu.Lock()
	s.mock.published["drive_a"] = tree
	s.mock.mu.Unlock()
	if err := s.requestBind("/bundle", "drive_a"); err != nil {
		t.Fatal(err)
	}
	r := s.raw.currentTarget().fs.(*v2RuntimeFS).publishedFS
	target := r.ActiveTarget()
	ctx := t.Context()
	dir := filepath.Join(s.mp, "bundle")
	var entries []inofs.DirEntry
	if kernel {
		files, err := os.ReadDir(dir)
		if err != nil || len(files) != 96 {
			t.Fatal("kernel listing", len(files), err)
		}
		for i, f := range files {
			if f.Name() != name(i+1) {
				t.Fatalf("entry %d: %q", i, f.Name())
			}
		}
	} else {
		root, err := r.Lookup(ctx, inofs.RootIno, "bundle")
		if err != nil {
			t.Fatal(err)
		}
		entries, err = r.ReadDir(ctx, root.Ino)
		if err != nil || len(entries) != 96 {
			t.Fatal("router listing", len(entries), err)
		}
	}
	check := func(phase string, want int) {
		t.Helper()
		s.mock.mu.Lock()
		defer s.mock.mu.Unlock()
		if got := len(s.mock.publishedBatches); got != want || s.mock.publishedReads.Load() != 0 {
			t.Errorf("%s: batches=%d want=%d read-plan=%d", phase, got, want, s.mock.publishedReads.Load())
		}
	}
	check("list", 0)
	for i := 1; i <= 96; i++ {
		want := (i + 31) / 32
		buf := make([]byte, 1024)
		var n int
		var err error
		if kernel {
			f, openErr := os.Open(filepath.Join(dir, name(i)))
			if openErr != nil {
				t.Fatal(openErr)
			}
			check("kernel open", want)
			n, err = f.ReadAt(buf, 0)
			check("kernel read", want)
			if closeErr := f.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
		} else {
			f, openErr := r.Open(ctx, entries[i-1].Ino, 0)
			if openErr != nil {
				t.Fatal(openErr)
			}
			check("router open", want)
			n, err = f.ReadAt(ctx, 0, buf)
			check("router read", want)
			if closeErr := f.Release(ctx); closeErr != nil {
				t.Fatal(closeErr)
			}
		}
		if err != nil || n != len(buf) || string(buf) != payload(i) {
			t.Fatalf("file %d n=%d err=%v", i, n, err)
		}
		check("close", want)
		if i == 1 {
			if err := s.requestBind("/bundle", "drive_a"); err != nil {
				t.Fatal(err)
			}
			if target == nil || r.ActiveTarget() != target {
				t.Fatal("idempotent bind replaced target")
			}
			check("idempotent bind", 1)
		}
	}
	s.mock.mu.Lock()
	defer s.mock.mu.Unlock()
	for i, req := range s.mock.publishedBatches {
		if req.View != (client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: "drive_a"}) || len(req.NodeIDs) != 32 {
			t.Fatalf("batch %d: %+v", i, req)
		}
		for j, id := range req.NodeIDs {
			if id != name(32*i+j+1) {
				t.Fatalf("batch %d member %d: %s", i, j, id)
			}
		}
	}
}

func TestInodePublishedFSBindKernel(t *testing.T) {
	requirePublishedKernelFuse(t)

	t.Run("demand through router", func(t *testing.T) { testPublishedDemandKernel(t, false) })
	t.Run("demand through kernel", func(t *testing.T) { testPublishedDemandKernel(t, true) })

	t.Run("exchange keeps outside inode writable", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		outside := filepath.Join(stack.mp, "outside")
		inside := filepath.Join(stack.mp, "deps/go/pipe")
		// POSIX handles FIFO exchanges locally even when remote rejects exchange.
		for _, path := range []string{outside, inside} {
			if err := unix.Mkfifo(path, 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := unix.Renameat2(unix.AT_FDCWD, outside, unix.AT_FDCWD, inside, unix.RENAME_EXCHANGE); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(outside, 0640); err != nil {
			t.Fatal(err)
		}
		if err := stack.requestBind("/deps/go", "drive_a"); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(outside, 0600); err != nil {
			t.Fatalf("chmod exchanged Main FIFO after bind: %v", err)
		}
	})

	t.Run("memory only after rebind", func(t *testing.T) {
		s := newPublishedKernelStack(t, func(_ string, c *MountConfig) {
			c.DiskReadCacheSize = 16 << 20
			c.MemoryBudget = 32 << 20
		})
		defer func() {
			s.close()
			if got := s.budget.UsedBy(membudget.ClassReadCache); got != 0 {
				t.Errorf("read cache charge after shutdown = %d", got)
			}
		}()
		s.mock.expirePlans.Store(true)
		ctx := t.Context()
		// Read through the mounted router so the kernel page cache cannot mask L1 misses.
		r := s.raw.currentTarget().fs.(*v2RuntimeFS).publishedFS
		open := func(id string) inofs.File {
			t.Helper()
			if err := s.requestBind("/bundle", id); err != nil {
				t.Fatal(err)
			}
			root, err := r.Lookup(ctx, inofs.RootIno, "bundle")
			if err != nil {
				t.Fatal(err)
			}
			attr, err := r.Lookup(ctx, root.Ino, "tool.txt")
			if err != nil {
				t.Fatal(err)
			}
			f, err := r.Open(ctx, attr.Ino, 0)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
		read := func(f inofs.File, want string, calls int32) {
			t.Helper()
			buf := make([]byte, 64)
			n, err := f.ReadAt(ctx, 0, buf)
			if err != nil || string(buf[:n]) != want {
				t.Fatalf("read = %q, %v, want %q", buf[:n], err, want)
			}
			if got := s.mock.publishedReads.Load(); got != calls {
				t.Errorf("read plans = %d, want %d", got, calls)
			}
		}
		a := open("drive_a")
		defer func() { _ = a.Release(ctx) }()
		read(a, "published-A", 1)
		read(a, "published-A", 1)
		if err := s.requestBind("/bundle", "drive_a"); err != nil {
			t.Fatal(err)
		}
		if err := s.requestUnbind("/bundle", "drive_a"); err != nil {
			t.Fatal(err)
		}
		b := open("drive_b")
		defer func() { _ = b.Release(ctx) }()
		read(b, "published-B", 2)
		if got := s.budget.UsedBy(membudget.ClassReadCache); got != int64(len("published-A")+len("published-B")) {
			t.Fatalf("shared L1 charge = %d", got)
		}
		if err := s.budget.Acquire(membudget.ClassWriteCache, s.budget.Limit()); err != nil {
			t.Fatal(err)
		}
		s.budget.Release(membudget.ClassWriteCache, s.budget.Limit())
		if got := s.budget.UsedBy(membudget.ClassReadCache); got != 0 {
			t.Fatalf("remaining L1 charge = %d", got)
		}
		read(a, "published-A", 3)
		read(b, "published-B", 4)
		if _, err := os.Stat(filepath.Join(s.cfg.CacheDir, "published")); !os.IsNotExist(err) {
			t.Errorf("unexpected Published disk cache: %v", err)
		}
	})

	t.Run("lifecycle", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		mp := stack.mp

		// D8: an open writable Main handle under P makes bind busy; a read-only
		// handle does not.
		writable, err := os.OpenFile(filepath.Join(mp, "deps/go/old.txt"), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open writable Main handle: %v", err)
		}
		if err := stack.requestBind("/deps/go", "drive_a"); err == nil {
			t.Fatal("bind succeeded with writable Main handle under P")
		} else {
			var bindingErr *mountcontrol.FSBindingError
			if !errors.As(err, &bindingErr) || bindingErr.Kind != "busy" {
				t.Fatalf("D8 err = %v (%T), want busy", err, err)
			}
		}
		if err := writable.Close(); err != nil {
			t.Fatalf("close writable Main handle: %v", err)
		}

		mainFD, err := os.Open(filepath.Join(mp, "deps/go/old.txt"))
		if err != nil {
			t.Fatalf("open old Main file: %v", err)
		}
		t.Cleanup(func() { _ = mainFD.Close() })
		mainDir, err := os.Open(filepath.Join(mp, "deps/go"))
		if err != nil {
			t.Fatalf("open old Main dir: %v", err)
		}
		t.Cleanup(func() { _ = mainDir.Close() })

		rootGetAttrsBefore := stack.mock.base.rootGetAttrCalls.Load()
		if err := stack.bindEventually("/deps/go", "drive_a"); err != nil {
			t.Fatalf("bind drive_a: %v", err)
		}
		assertKernelFile(t, filepath.Join(mp, "deps/go/tool.txt"), "published-A")
		assertKernelFile(t, filepath.Join(mp, "deps/go/a-only.txt"), "A-only")

		// D9 root is locally synthetic and does not hit Main root GETATTR.
		rootInfo, err := os.Stat(mp)
		if err != nil {
			t.Fatalf("stat mount root: %v", err)
		}
		if rootInfo.Mode().Perm() != 0o755 || rootInfo.Sys().(*syscall.Stat_t).Nlink != 2 {
			t.Fatalf("D9 root mode=%o nlink=%d, want 0755/2", rootInfo.Mode().Perm(), rootInfo.Sys().(*syscall.Stat_t).Nlink)
		}
		if got := stack.mock.base.rootGetAttrCalls.Load(); got != rootGetAttrsBefore {
			t.Fatalf("D9 root issued %d Main root GETATTR calls", got-rootGetAttrsBefore)
		}

		// Published writes fail locally, without reaching the Published handler.
		assertKernelReadOnly(t, os.WriteFile(filepath.Join(mp, "deps/go/tool.txt"), []byte("x"), 0o644))
		assertKernelReadOnly(t, os.WriteFile(filepath.Join(mp, "deps/go/new.txt"), []byte("x"), 0o644))
		if got := stack.mock.mutations.Load(); got != 0 {
			t.Fatalf("Published write reached server %d times", got)
		}

		// Main ordinary subitems stay writable.
		if err := os.WriteFile(filepath.Join(mp, "docs/note.txt"), []byte("updated-main"), 0o644); err != nil {
			t.Fatalf("write Main note.txt: %v", err)
		}
		assertKernelFile(t, filepath.Join(mp, "docs/note.txt"), "updated-main")
		if got := stack.mock.mainData("m_note"); got != "updated-main" {
			t.Fatalf("Main server note.txt = %q, want updated-main", got)
		}

		// The old Main fd still reads Main, while mutations through the old
		// shadowed Main dir handle fail with EROFS.
		buf := make([]byte, 64)
		if n, err := mainFD.ReadAt(buf, 0); !errors.Is(err, io.EOF) || string(buf[:n]) != "main-old" {
			t.Fatalf("old Main fd read = %q, %v", buf[:n], err)
		}
		if fd, err := unix.Openat(int(mainDir.Fd()), "late.txt", unix.O_CREAT|unix.O_WRONLY|unix.O_EXCL|unix.O_CLOEXEC, 0o644); err == nil {
			_ = unix.Close(fd)
			t.Fatal("create through shadowed old Main dir succeeded")
		} else if !errors.Is(err, syscall.EROFS) {
			t.Fatalf("create through shadowed old Main dir = %v, want EROFS", err)
		}

		pubFD, err := os.Open(filepath.Join(mp, "deps/go/tool.txt"))
		if err != nil {
			t.Fatalf("open Published fd: %v", err)
		}
		t.Cleanup(func() { _ = pubFD.Close() })
		pubDirUnbind, err := os.Open(filepath.Join(mp, "deps/go"))
		if err != nil {
			t.Fatalf("open Published dir for unbind: %v", err)
		}
		t.Cleanup(func() { _ = pubDirUnbind.Close() })
		pubDirRebind, err := os.Open(filepath.Join(mp, "deps/go"))
		if err != nil {
			t.Fatalf("open Published dir for rebind: %v", err)
		}
		t.Cleanup(func() { _ = pubDirRebind.Close() })

		if err := stack.requestUnbind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("unbind drive_a: %v", err)
		}
		assertKernelFile(t, filepath.Join(mp, "deps/go/old.txt"), "main-old")
		if _, err := os.Stat(filepath.Join(mp, "deps/go/tool.txt")); !os.IsNotExist(err) {
			t.Fatalf("Published file after unbind stat = %v, want ENOENT", err)
		}
		if n, err := pubFD.ReadAt(buf, 0); !errors.Is(err, io.EOF) || string(buf[:n]) != "published-A" {
			t.Fatalf("old Published fd after unbind = %q, %v", buf[:n], err)
		}
		names, err := pubDirUnbind.Readdirnames(-1)
		if err != nil || !slicesContainsString(names, "a-only.txt") || slicesContainsString(names, "b-only.txt") {
			t.Fatalf("old Published dir after unbind = %v, %v; want A view", names, err)
		}

		fd, err := unix.Openat(int(mainDir.Fd()), "late.txt", unix.O_CREAT|unix.O_WRONLY|unix.O_EXCL|unix.O_CLOEXEC, 0o644)
		if err != nil {
			t.Fatalf("create through old Main dir after unbind: %v", err)
		}
		if _, err := unix.Write(fd, []byte("late")); err != nil {
			_ = unix.Close(fd)
			t.Fatalf("write late.txt after unbind: %v", err)
		}
		if err := unix.Close(fd); err != nil {
			t.Fatalf("close late.txt after unbind: %v", err)
		}
		assertKernelFile(t, filepath.Join(mp, "deps/go/late.txt"), "late")

		if err := stack.requestBind("/deps/go", "drive_b"); err != nil {
			t.Fatalf("bind drive_b: %v", err)
		}
		assertKernelFile(t, filepath.Join(mp, "deps/go/tool.txt"), "published-B")
		assertKernelFile(t, filepath.Join(mp, "deps/go/b-only.txt"), "B-only")
		if n, err := pubFD.ReadAt(buf, 0); !errors.Is(err, io.EOF) || string(buf[:n]) != "published-A" {
			t.Fatalf("old A fd after rebind B = %q, %v", buf[:n], err)
		}
		names, err = pubDirRebind.Readdirnames(-1)
		if err != nil || !slicesContainsString(names, "a-only.txt") || slicesContainsString(names, "b-only.txt") {
			t.Fatalf("old A dir after rebind B = %v, %v; want A view", names, err)
		}
		if err := stack.requestUnbind("/deps/go", "drive_b"); err != nil {
			t.Fatalf("unbind drive_b: %v", err)
		}
	})

	t.Run("deleted source does not fall back", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		oldPath := filepath.Join(stack.mp, "deps/go/old.txt")
		assertKernelFile(t, oldPath, "main-old")
		if err := stack.requestBind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("bind before source deletion: %v", err)
		}
		stack.mock.mu.Lock()
		delete(stack.mock.published, "drive_a")
		stack.mock.mu.Unlock()
		// Delete the source before the first child lookup can cache a listing.
		if _, err := os.Stat(oldPath); !errors.Is(err, syscall.EIO) {
			t.Fatalf("lookup after Published source deletion = %v, want EIO", err)
		}
		if err := stack.requestUnbind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("unbind after source deletion: %v", err)
		}
		assertKernelFile(t, oldPath, "main-old")
	})

	t.Run("readdir stream rewind", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		dir, err := os.Open(filepath.Join(stack.mp, "deps"))
		if err != nil {
			t.Fatalf("open deps: %v", err)
		}
		t.Cleanup(func() { _ = dir.Close() })
		pre := make([]byte, 48)
		if n, err := syscall.ReadDirent(int(dir.Fd()), pre); err != nil || n == 0 {
			t.Fatalf("initial ReadDirent = %d, %v", n, err)
		}
		plusBefore := stack.raw.readdirPlusCalls.Load()
		if plusBefore == 0 {
			t.Fatal("initial getdents did not issue READDIRPLUS")
		}
		if err := stack.requestBind("/deps/new", "drive_a"); err != nil {
			t.Fatalf("bind /deps/new: %v", err)
		}
		names, err := dir.Readdirnames(-1)
		if err != nil || !slicesContainsString(names, "new") {
			t.Fatalf("resumed deps stream = %v, %v; want injected new", names, err)
		}
		if stack.raw.readdirPlusCalls.Load() == plusBefore {
			t.Fatal("resumed getdents did not issue READDIRPLUS")
		}
		assertKernelFile(t, filepath.Join(stack.mp, "deps/new/tool.txt"), "published-A")
	})

	t.Run("admission waits for in-flight lookup/read", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		stack.mock.gateReadPlanOn.Store(true)
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(stack.mock.gateReadPlanRelease) }) }
		t.Cleanup(release)

		readDone := make(chan error, 1)
		go func() {
			data, err := os.ReadFile(filepath.Join(stack.mp, "docs/note.txt"))
			if err == nil && string(data) != "main-note" {
				err = fmt.Errorf("read got %q", data)
			}
			readDone <- err
		}()
		select {
		case <-stack.mock.gateReadPlanEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("Main read-plan did not block")
		}
		bindDone := make(chan error, 1)
		go func() { bindDone <- stack.requestBind("/deps/go", "drive_a") }()
		deadline := time.Now().Add(3 * time.Second)
		for {
			_, err := os.Stat(filepath.Join(stack.mp, "docs/not-cached.txt"))
			if errors.Is(err, syscall.EAGAIN) {
				break
			}
			select {
			case bindErr := <-bindDone:
				t.Fatalf("bind completed while Main read was in flight: %v", bindErr)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("new lookup while bind waits = %v, want EAGAIN", err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		release()
		select {
		case err := <-readDone:
			if err != nil {
				t.Fatalf("Main read: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Main read did not finish")
		}
		select {
		case err := <-bindDone:
			if err != nil {
				t.Fatalf("bind after Main read: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("bind did not finish after Main read")
		}
		assertKernelFile(t, filepath.Join(stack.mp, "deps/go/tool.txt"), "published-A")
	})

	t.Run("first lookup reuses only its own verified root", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		const path = "/.deps"
		check := func(want int32, mode os.FileMode) uint64 {
			t.Helper()
			info, err := os.Stat(filepath.Join(stack.mp, path))
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != mode {
				t.Fatalf("root mode = %o, want %o", info.Mode().Perm(), mode)
			}
			if caps, attrs := stack.mock.publishedCaps.Load(), stack.mock.publishedGetAttrs.Load(); caps != want || attrs != want {
				t.Fatalf("after lookup: capabilities=%d getattr=%d, want %d each", caps, attrs, want)
			}
			return info.Sys().(*syscall.Stat_t).Ino
		}
		setRoot := func(mode uint32) {
			tree := newPublishedKernelTree()
			tree.nodes["root"].attr.Mode = mode
			stack.mock.mu.Lock()
			stack.mock.published["drive_a"] = tree
			stack.mock.mu.Unlock()
		}
		setRoot(0o751)
		if err := stack.requestBind(path, "drive_a"); err != nil {
			t.Fatal(err)
		}
		old := check(1, 0o751)
		setRoot(0o711)
		if err := stack.requestBind(path, "drive_a"); err != nil {
			t.Fatal(err)
		}
		if check(2, 0o751) != old {
			t.Fatal("repeat probe replaced the live target")
		}
		if err := stack.requestUnbind(path, "drive_a"); err != nil {
			t.Fatal(err)
		}
		if err := stack.requestBind(path, "drive_a"); err != nil {
			t.Fatal(err)
		}
		if check(3, 0o711) == old {
			t.Fatal("rebind reused the retired target")
		}
	})

	t.Run("Root.Stat skips unused parent attributes", func(t *testing.T) {
		stack := newPublishedKernelStack(t, func(_ string, cfg *MountConfig) { cfg.AllowOther = true })
		if err := stack.requestBind("/.deps", "drive_a"); err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(filepath.Join(stack.mp, ".deps"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = root.Close() }()
		before := stack.mock.publishedGetAttrs.Load()
		if _, err := root.Stat("nested/inside.txt"); err != nil {
			t.Fatal(err)
		}
		router := stack.raw.currentTarget().fs.(*v2RuntimeFS).publishedFS
		bound, err := router.Lookup(t.Context(), inofs.RootIno, ".deps")
		if err != nil {
			t.Fatal(err)
		}
		nested, err := router.Lookup(t.Context(), bound.Ino, "nested")
		if err != nil {
			t.Fatal(err)
		}
		parent, err := router.Lookup(t.Context(), nested.Ino, "..")
		if err != nil || parent.Ino != bound.Ino || parent.Kind != inofs.KindDir {
			t.Fatalf("nested parent = %+v, %v, want binding root %d", parent, err, bound.Ino)
		}
		if got := stack.mock.publishedGetAttrs.Load() - before; got != 0 {
			t.Fatalf("Stat through a cached parent issued %d extra Published getattr requests", got)
		}
	})

	t.Run("Root.Stat retries interrupted Published OpenDir", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		if err := stack.requestBind("/.deps", "drive_a"); err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(filepath.Join(stack.mp, ".deps"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = root.Close() }()

		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		stack.mock.interruptDirTID.Store(int32(unix.Gettid()))
		info, err := root.Stat("nested/inside.txt")
		if err != nil {
			t.Fatalf("Stat through interrupted parent: %v", err)
		}
		if stack.mock.interruptDirTID.Load() != 0 || info.Size() != int64(len("A-inside")) {
			t.Fatalf("expected interrupted readdir followed by a successful retry, got %v", info)
		}
	})

	t.Run("open ancestor survives SSE reset", func(t *testing.T) {
		stack := newPublishedKernelStack(t, func(_ string, cfg *MountConfig) {
			cfg.Exclusive = false
		})
		base := stack.mock.base
		base.waitSSE(t)
		if err := stack.requestBind("/deps/go", "drive_a"); err != nil {
			t.Fatal(err)
		}
		dir, err := os.Open(filepath.Join(stack.mp, "deps"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dir.Close() }()
		reset := make(chan struct{}, 1)
		v2 := stack.raw.currentTarget().fs.(*v2RuntimeFS)
		unsubscribe := v2.remote.Subscribe(func(ev inofs.CacheEvent) {
			if ev.Kind == inofs.EventResetAll {
				select {
				case reset <- struct{}{}:
				default:
				}
			}
		})
		defer unsubscribe()
		base.pushSSE("reset", client.ResetEvent{Seq: 10, Reason: "replay_gap"})
		select {
		case <-reset:
		case <-time.After(5 * time.Second):
			t.Fatal("missing SSE reset")
		}
		fd, err := unix.Openat(int(dir.Fd()), "go/tool.txt", unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = unix.Close(fd) }()
		var buf [32]byte
		if n, err := unix.Read(fd, buf[:]); err != nil || string(buf[:n]) != "published-A" {
			t.Fatalf("openat after SSE reset: n=%d, err=%v, data=%q", n, err, buf)
		}
	})

	t.Run("external Main ancestor replacement", func(t *testing.T) {
		stack := newPublishedKernelStack(t, func(_ string, cfg *MountConfig) {
			cfg.Exclusive = false
		})
		base := stack.mock.base
		base.waitSSE(t)
		base.pushSSE("heartbeat", client.HeartbeatEvent{Seq: 1})
		if err := stack.requestBind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("bind before ancestor replacement: %v", err)
		}
		ancestor := filepath.Join(stack.mp, "deps")
		assertKernelFile(t, filepath.Join(ancestor, "go/tool.txt"), "published-A")

		base.mu.Lock()
		base.nodes["root"].children["deps"] = "m_alpha"
		base.mu.Unlock()
		base.pushSSE("file_changed", client.ChangeEvent{
			Seq: 2, Op: "rmdir", Actor: "foreign-mount", NodeID: "m_deps", ParentNodeID: "root",
			EventMeta: &client.FSEventMeta{SrcName: "deps"},
		})

		deadline := time.Now().Add(3 * time.Second)
		for {
			info, err := os.Stat(ancestor)
			if err == nil && info.IsDir() && info.Mode().Perm() == 0o555 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("replaced Main ancestor did not become synthetic: %v, %v", info, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		assertKernelFile(t, filepath.Join(ancestor, "go/tool.txt"), "published-A")
		if err := stack.requestUnbind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("unbind after ancestor replacement: %v", err)
		}
		assertKernelFile(t, ancestor, "main-alpha")
	})

	t.Run("startup restore", func(t *testing.T) {
		first := newPublishedKernelStack(t, nil)
		if err := first.requestBind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("bind before remount: %v", err)
		}
		first.close()

		capsBeforeRestore := first.mock.publishedCaps.Load()
		stack := mountPublishedKernelStack(t, first.mock, first.cfg)
		if got := stack.mock.publishedCaps.Load(); got != capsBeforeRestore {
			t.Fatalf("remount probed Published capabilities %d times", got-capsBeforeRestore)
		}
		assertKernelFile(t, filepath.Join(stack.mp, "deps/go/tool.txt"), "published-A")
		if got := stack.mock.publishedCaps.Load(); got != capsBeforeRestore+1 {
			t.Fatalf("first Published access probed capabilities %d times, want 1", got-capsBeforeRestore)
		}
		capsBeforeD7 := stack.mock.publishedCaps.Load()
		if err := stack.requestBind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("D7 bind after startup restore: %v", err)
		}
		if got := stack.mock.publishedCaps.Load(); got != capsBeforeD7+1 {
			t.Fatalf("D7 fresh probe count = %d, want %d", got, capsBeforeD7+1)
		}
		if _, err := os.Stat(filepath.Join(stack.mp, "deps/go/old.txt")); !os.IsNotExist(err) {
			t.Fatalf("shadowed Main file after restore stat = %v, want ENOENT", err)
		}
	})

	t.Run("coding-agent localize and git stack", func(t *testing.T) {
		stack := newPublishedKernelStack(t, func(shortDir string, cfg *MountConfig) {
			localRoot := filepath.Join(shortDir, "local")
			if err := os.MkdirAll(localRoot, 0o755); err != nil {
				t.Fatalf("mkdir local root: %v", err)
			}
			cfg.Profile = "coding-agent"
			cfg.LocalRoot = localRoot
			cfg.EnableGitWorkspaces = true
		})
		localDir := filepath.Join(stack.mp, "deps/go/node_modules")
		if err := os.Mkdir(localDir, 0o755); err != nil {
			t.Fatalf("mkdir local-only node_modules: %v", err)
		}
		localFile := filepath.Join(localDir, "local.txt")
		if err := os.WriteFile(localFile, []byte("local-only"), 0o644); err != nil {
			t.Fatalf("write local-only file: %v", err)
		}
		if err := stack.bindEventually("/deps/go", "drive_a"); err != nil {
			t.Fatalf("bind coding-agent mount: %v", err)
		}
		assertKernelFile(t, filepath.Join(stack.mp, "deps/go/tool.txt"), "published-A")
		assertKernelReadOnly(t, os.WriteFile(filepath.Join(stack.mp, "deps/go/new.txt"), []byte("x"), 0o644))
		if _, err := os.Stat(localFile); !os.IsNotExist(err) {
			t.Fatalf("Main local-only file during bind = %v, want ENOENT", err)
		}
		if err := stack.requestUnbind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("unbind coding-agent mount: %v", err)
		}
		assertKernelFile(t, filepath.Join(stack.mp, "deps/go/old.txt"), "main-old")
		assertKernelFile(t, localFile, "local-only")
		if err := os.WriteFile(filepath.Join(stack.mp, "docs/note.txt"), []byte("coding-main"), 0o644); err != nil {
			t.Fatalf("write Main after coding-agent unbind: %v", err)
		}
		assertKernelFile(t, filepath.Join(stack.mp, "docs/note.txt"), "coding-main")
	})

	t.Run("live binding rejects layer switch", func(t *testing.T) {
		stack := newPublishedKernelStack(t, nil)
		if err := stack.requestBind("/deps/go", "drive_a"); err != nil {
			t.Fatalf("bind drive_a: %v", err)
		}
		status, err := mountcontrol.RequestStatus(context.Background(), stack.ctrl.SocketPath(), 5*time.Second)
		if err != nil {
			t.Fatalf("RequestStatus: %v", err)
		}
		_, err = mountcontrol.RequestSwitch(context.Background(), stack.ctrl.SocketPath(), mountcontrol.SwitchRequest{
			MountID:            status.MountID,
			OperationID:        "published-layer-reject",
			ExpectedGeneration: status.Generation,
			Layer:              "layer_01j00000000000000000000001",
		})
		var switchErr *mountcontrol.SwitchError
		if !errors.As(err, &switchErr) || switchErr.Code != mountcontrol.CodeSwitchUnsupported {
			t.Fatalf("layer switch while bound = %v, want %s", err, mountcontrol.CodeSwitchUnsupported)
		}
	})
}

func slicesContainsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

type failedPublishedGetAttr struct {
	inofs.BaseFS
	err error
}

func (f *failedPublishedGetAttr) GetAttr(context.Context, uint64) (inofs.Attr, error) {
	return inofs.Attr{}, f.err
}

// Exercise the Published remote directly below the adapter so cache hits cannot
// mask canceled RPCs. Only FUSE interrupts should become retryable EINTR.
func TestInodePublishedFSInterruptStatus(t *testing.T) {
	mock := newPublishedKernelMock(t)
	var reject atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reject.Load() {
			writeV2TestErr(w, 499, client.V2MetaErrCodeCanceled, 125, "server canceled")
			return
		}
		mock.serveHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	fs, err := remote.New(remote.Config{
		Client: client.New(srv.URL, "owner-key"),
		View:   client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: "drive_a"},
	})
	if err != nil {
		t.Fatal(err)
	}
	a := adapter.New(fs, adapter.Config{DefaultPermissions: true, DirPageSize: 1})
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Stop(context.Background()) })

	root := gofuse.InHeader{NodeId: inofs.RootIno}
	var entry gofuse.EntryOut
	if st := a.Lookup(nil, &root, "tool.txt", &entry); st != gofuse.OK {
		t.Fatal(st)
	}
	file := gofuse.InHeader{NodeId: entry.NodeId}
	var dir gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: root}, &dir); st != gofuse.OK {
		t.Fatal(st)
	}
	defer a.ReleaseDir(&gofuse.ReleaseIn{Fh: dir.Fh})
	// Skip dot entries and the first page to force the next readdir RPC.
	page := &gofuse.ReadIn{InHeader: root, Fh: dir.Fh, Offset: 3}
	for _, tc := range []struct {
		name   string
		server bool
		want   gofuse.Status
	}{
		{"FUSE interrupt", false, gofuse.EINTR},
		{"HTTP 499", true, gofuse.Status(syscall.ECANCELED)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reject.Store(tc.server)
			cancel := make(chan struct{})
			if !tc.server {
				close(cancel)
			}
			check := func(op string, got gofuse.Status) {
				t.Helper()
				if got != tc.want {
					t.Errorf("%s = %v, want %v", op, got, tc.want)
				}
			}
			check("OpenDir", a.OpenDir(cancel, &gofuse.OpenIn{InHeader: root}, &gofuse.OpenOut{}))
			check("ReadDir", a.ReadDir(cancel, page, gofuse.NewDirEntryList(make([]byte, 4096), page.Offset)))
			check("ReadDirPlus", a.ReadDirPlus(cancel, page, gofuse.NewDirEntryList(make([]byte, 4096), page.Offset)))
			check("Lookup", a.Lookup(cancel, &root, "nested", &gofuse.EntryOut{}))
			check("GetAttr", a.GetAttr(cancel, &gofuse.GetAttrIn{InHeader: file}, &gofuse.AttrOut{}))
			check("Access", a.Access(cancel, &gofuse.AccessIn{InHeader: file, Mask: gofuse.R_OK}))
			_, st := a.Readlink(cancel, &file)
			check("Readlink", st)
			_, st = a.Read(cancel, &gofuse.ReadIn{InHeader: file, Size: 1}, make([]byte, 1))
			check("Read", st)
			check("Lseek", a.Lseek(cancel, &gofuse.LseekIn{InHeader: file, Whence: inofs.SeekData}, &gofuse.LseekOut{}))
			if got := a.DirCount(); got != 1 {
				t.Errorf("open directory count = %d, want 1", got)
			}
		})
	}

	// A late interrupt must not overwrite a completed server response, and a
	// different request's cancellation must not make this one retryable.
	reject.Store(true)
	_, serverErr := fs.GetAttr(t.Context(), file.NodeId)
	reject.Store(false)
	canceled, stop := context.WithCancel(t.Context())
	stop()
	_, localErr := fs.GetAttr(canceled, file.NodeId)
	interrupted := make(chan struct{})
	close(interrupted)
	for _, tc := range []struct {
		name   string
		err    error
		cancel <-chan struct{}
		want   gofuse.Status
	}{
		{"late interrupt after HTTP 499", serverErr, interrupted, gofuse.Status(syscall.ECANCELED)},
		{"live request", localErr, make(chan struct{}), gofuse.Status(syscall.ECANCELED)},
		{"no interrupt channel", localErr, nil, gofuse.Status(syscall.ECANCELED)},
		{"unrelated errno", syscall.EACCES, interrupted, gofuse.EACCES},
	} {
		a := adapter.New(&failedPublishedGetAttr{err: tc.err}, adapter.Config{})
		if got := a.GetAttr(tc.cancel, &gofuse.GetAttrIn{InHeader: file}, &gofuse.AttrOut{}); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Optional paired Guest check. Each order uses a fresh mount and local overlay.
func TestInodePublishedFSBindKernelWorkspace(t *testing.T) {
	guest, cli := os.Getenv("DRIVE9_TEST_GUEST_BINARY"), os.Getenv("DRIVE9_TEST_CLI")
	if guest == "" {
		t.Skip("requires the AgentCore Guest test binary")
	}
	if !filepath.IsAbs(guest) || !filepath.IsAbs(cli) {
		t.Fatal("provide absolute Guest and CLI paths")
	}
	requirePublishedKernelFuse(t)
	for _, exclusive := range []bool{true, false} {
		t.Run(fmt.Sprintf("exclusive=%t/guest", exclusive), func(t *testing.T) {
			// The dropped UID needs to reach the mount, but not the private control directory.
			parent, err := os.MkdirTemp("/tmp", "d9ws")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(parent) })
			if err = os.Chmod(parent, 0711); err != nil {
				t.Fatal(err)
			}
			stack := newPublishedKernelStack(t, func(short string, cfg *MountConfig) {
				cfg.MountPoint = filepath.Join(parent, "workspace")
				if err := os.Mkdir(cfg.MountPoint, 0755); err != nil {
					t.Fatal(err)
				}
				cfg.Profile = "coding-agent"
				cfg.LocalRoot = filepath.Join(short, "local")
				cfg.LocalizeFreeRatio = -1
				cfg.AllowOther = true
				cfg.Exclusive = exclusive
				cfg.DefaultOwner = &Owner{UID: 1000, GID: 1000}
			})
			if !exclusive {
				stack.mock.base.waitSSE(t)
			}
			if err = stack.requestBind("/.deps", "drive_a"); err != nil {
				t.Fatal(err)
			}
			cl := client.New(stack.cfg.Server, stack.cfg.APIKey)
			ids := map[string]string{".": "root"}
			for _, dir := range []string{"project", "project/app", "project/app/web", "project/api"} {
				res, err := cl.V2MetaMkdir(t.Context(), client.V2MetaMkdirRequest{ParentID: ids[filepath.Dir(dir)], Name: filepath.Base(dir)})
				if err != nil {
					t.Fatal(err)
				}
				ids[dir] = res.Attr.NodeID
			}
			before := stack.mock.base.remoteMutations.Load()
			cmd := exec.CommandContext(t.Context(), guest, "-test.run=^TestAgentCoreMountedWorkspace$", "-test.v")
			cmd.Env = append(os.Environ(), "DRIVE9_TEST_WORKSPACE="+stack.mp, "DRIVE9_TEST_DEPS_ID=drive_a", "DRIVE9_TEST_CLI="+cli)
			out, err := cmd.CombinedOutput()
			if err != nil || !bytes.Contains(out, []byte("--- PASS: TestAgentCoreMountedWorkspace")) {
				t.Errorf("Guest failed or skipped: %v %s", err, out)
			}
			if stack.mock.base.remoteMutations.Load() != before || stack.mock.mutations.Load() != 0 || slicesContainsString(stack.mock.base.requestsSnapshot(), "/v2/meta/symlink") {
				t.Error("unexpected remote deployment write")
			}
			for _, id := range ids {
				for _, name := range []string{"node_modules", ".venv"} {
					if _, err := cl.V2MetaLookup(t.Context(), client.V2MetaLookupRequest{ParentID: id, Name: name}); !client.IsV2MetaNotFound(err) {
						t.Errorf("Main %s/%s: %v", id, name, err)
					}
				}
			}
		})
	}
}
