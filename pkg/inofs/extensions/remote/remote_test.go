package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* In-Process /v2/meta/* + Presigned Object + SSE Mock Server */

type mockNode struct {
	id            string
	kind          client.V2MetaKind
	mode          uint32
	nlink         uint32
	revision      int64
	storageType   string
	contentLayout string
	mtimeMs       int64
	ctimeMs       int64
	data          []byte
	virtualSize   int64
	s3ObjectKey   string
	extents       []mockExtentSpan
	target        string
	children      map[string]string
}

type mockExtentSpan struct {
	fileOff  int64
	length   int64
	blockKey string
	objOff   int64
}

type mockUploadSession struct {
	uploadID string
	nodeID   string
	rev      int64
	newSize  int64
	blocks   map[string]int64
}

type mockV2Server struct {
	srv *httptest.Server

	mu            sync.Mutex
	nextID        int
	nodes         map[string]*mockNode
	objects       map[string][]byte
	uploads       map[string]*mockUploadSession
	idemSessions  map[string]string
	caps          client.V2MetaCapabilities
	readDirLimit  int
	readPlanLimit int

	compactFailOnce   atomic.Int32
	deletingFailOnce  atomic.Int32
	expirePutOnce     atomic.Int32
	expireReadGetOnce atomic.Int32
	failFullBlockGet  atomic.Bool
	omitHoleExtents   atomic.Bool
	readPlanTTL       atomic.Int64
	allocWriteCalls   atomic.Int32
	refreshCalls      atomic.Int32
	putBlockCalls     atomic.Int32
	getRangeCalls     atomic.Int32
	fullBlockGetCalls atomic.Int32
	rangeGetCalls     atomic.Int32
	readPlanCalls     atomic.Int32
	readDirCalls      atomic.Int32
	inlineCommitCalls atomic.Int32
	extentCommitCalls atomic.Int32
	batchCreateCalls  atomic.Int32
	batchReadCalls    atomic.Int32
	copyRangeCalls    atomic.Int32

	hookMu      sync.RWMutex
	onReadPlan  func(req client.V2MetaReadPlanRequest)
	onS3Get     func(key string, r *http.Request)
	onCopyRange func(w http.ResponseWriter, req client.V2MetaCopyRangeRequest) bool

	sseMu      sync.Mutex
	sseClients map[chan string]struct{}
	sseSeq     atomic.Uint64
}

func newMockV2Server(t *testing.T) *mockV2Server {
	t.Helper()
	nowMs := time.Now().UnixMilli()
	m := &mockV2Server{
		nodes: map[string]*mockNode{
			"root": {
				id:       "root",
				kind:     client.V2MetaKindDir,
				mode:     0o755,
				nlink:    2,
				revision: 1,
				mtimeMs:  nowMs,
				ctimeMs:  nowMs,
				children: make(map[string]string),
			},
		},
		objects:      make(map[string][]byte),
		uploads:      make(map[string]*mockUploadSession),
		idemSessions: make(map[string]string),
		caps: client.V2MetaCapabilities{
			InlineThreshold:      64,
			MaxInlineBytes:       128,
			MaxBlockSize:         32,
			ChunkWindowSize:      64,
			MaxPresignTTLSeconds: 600,
			MaxReadPlanBlocks:    2,
			MaxCommitWrites:      1000,
			MaxBatchReadItems:    3,
			MaxBatchReadBytes:    4 << 20,
			MaxBatchCreateItems:  3,
			MaxBatchCreateBytes:  1024,
			LookupRelPath:        true,
			Symlink:              true,
		},
		readDirLimit:  2,
		readPlanLimit: 2,
		sseClients:    make(map[chan string]struct{}),
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockV2Server) nextNodeIDLocked(prefix string) string {
	m.nextID++
	return fmt.Sprintf("%s_%d", prefix, m.nextID)
}

func (m *mockV2Server) attrLocked(n *mockNode) client.V2MetaAttr {
	var sz int64
	switch n.kind {
	case client.V2MetaKindSymlink:
		sz = int64(len(n.target))
	case client.V2MetaKindFile:
		if n.virtualSize > 0 {
			sz = n.virtualSize
		} else {
			sz = int64(len(n.data))
		}
	}
	return client.V2MetaAttr{
		NodeID:        n.id,
		Kind:          n.kind,
		Size:          sz,
		Revision:      n.revision,
		Mode:          n.mode,
		Nlink:         n.nlink,
		StorageType:   n.storageType,
		ContentLayout: n.contentLayout,
		MtimeMs:       n.mtimeMs,
		CtimeMs:       n.ctimeMs,
	}
}

func (m *mockV2Server) seedS3Single(parentID, name string, payload []byte) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	nowMs := time.Now().UnixMilli()
	id := m.nextNodeIDLocked("s3")
	key := "single/" + id
	cp := append([]byte(nil), payload...)
	m.objects[key] = cp
	n := &mockNode{
		id:            id,
		kind:          client.V2MetaKindFile,
		mode:          0o644,
		nlink:         1,
		revision:      1,
		storageType:   "s3",
		contentLayout: "single",
		mtimeMs:       nowMs,
		ctimeMs:       nowMs,
		data:          cp,
		s3ObjectKey:   key,
	}
	m.nodes[id] = n
	m.nodes[parentID].children[name] = id
	return id
}

func (m *mockV2Server) seedSparseExtent(parentID, name string, size int64, patches map[int64][]byte) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	nowMs := time.Now().UnixMilli()
	id := m.nextNodeIDLocked("ext")
	buf := make([]byte, size)
	offsets := make([]int64, 0, len(patches))
	for off := range patches {
		offsets = append(offsets, off)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })

	var spans []mockExtentSpan
	for _, off := range offsets {
		p := patches[off]
		copy(buf[off:], p)
		sum := sha256.Sum256(p)
		bk := "x/" + hex.EncodeToString(sum[:])
		m.objects[bk] = append([]byte(nil), p...)
		spans = append(spans, mockExtentSpan{
			fileOff:  off,
			length:   int64(len(p)),
			blockKey: bk,
			objOff:   0,
		})
	}
	n := &mockNode{
		id:            id,
		kind:          client.V2MetaKindFile,
		mode:          0o644,
		nlink:         1,
		revision:      1,
		storageType:   "extent",
		contentLayout: "extent",
		mtimeMs:       nowMs,
		ctimeMs:       nowMs,
		data:          buf,
		extents:       spans,
	}
	m.nodes[id] = n
	m.nodes[parentID].children[name] = id
	return id
}

func (m *mockV2Server) pushSSE(eventType string, payload any) {
	raw, _ := json.Marshal(payload)
	msg := fmt.Sprintf("event: %s\ndata: %s\n\n", eventType, raw)
	m.sseMu.Lock()
	for ch := range m.sseClients {
		select {
		case ch <- msg:
		default:
		}
	}
	m.sseMu.Unlock()
}

func (m *mockV2Server) waitForSSEClient(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		m.sseMu.Lock()
		n := len(m.sseClients)
		m.sseMu.Unlock()
		if n > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for SSE subscriber")
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeV2Err(w http.ResponseWriter, status int, code string, errno int, msg string) {
	writeJSON(w, status, client.V2MetaErrorResponse{
		Code:    code,
		Errno:   errno,
		Message: msg,
	})
}

func (m *mockV2Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/s3/") {
		m.serveS3(w, r)
		return
	}
	if r.URL.Path == "/v1/events" {
		m.serveSSE(w, r)
		return
	}
	switch r.URL.Path {
	case "/v2/meta/capabilities":
		m.mu.Lock()
		caps := m.caps
		m.mu.Unlock()
		writeJSON(w, http.StatusOK, client.V2MetaCapabilitiesResponse{
			DriveID:        "drv_test",
			View:           client.V2MetaView{Kind: client.V2MetaViewMain},
			BaseRootPath:   "/",
			SupportedViews: []string{"main"},
			RootID:         "root",
			EventSeq:       int64(m.sseSeq.Load()),
			Capabilities:   caps,
		})
	case "/v2/meta/lookup":
		m.handleLookup(w, r)
	case "/v2/meta/getattr":
		m.handleGetAttr(w, r)
	case "/v2/meta/setattr":
		m.handleSetAttr(w, r)
	case "/v2/meta/readdir":
		m.handleReadDir(w, r)
	case "/v2/meta/readlink":
		m.handleReadLink(w, r)
	case "/v2/meta/create":
		m.handleCreate(w, r)
	case "/v2/meta/mkdir":
		m.handleMkdir(w, r)
	case "/v2/meta/symlink":
		m.handleSymlink(w, r)
	case "/v2/meta/link":
		m.handleLink(w, r)
	case "/v2/meta/unlink":
		m.handleUnlink(w, r)
	case "/v2/meta/rmdir":
		m.handleRmdir(w, r)
	case "/v2/meta/rename-file":
		m.handleRenameFile(w, r)
	case "/v2/meta/rename-dir":
		m.handleRenameDir(w, r)
	case "/v2/meta/read-plan":
		m.handleReadPlan(w, r)
	case "/v2/meta/batch-read":
		m.handleBatchRead(w, r)
	case "/v2/meta/batch-create":
		m.handleBatchCreate(w, r)
	case "/v2/meta/alloc-write":
		m.handleAllocWrite(w, r)
	case "/v2/meta/alloc-write/refresh":
		m.handleAllocWriteRefresh(w, r)
	case "/v2/meta/commit-write":
		m.handleCommitWrite(w, r)
	case "/v2/meta/copy-range":
		m.handleCopyRange(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (m *mockV2Server) serveSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	if fl != nil {
		fl.Flush()
	}

	ch := make(chan string, 32)
	m.sseMu.Lock()
	m.sseClients[ch] = struct{}{}
	m.sseMu.Unlock()
	defer func() {
		m.sseMu.Lock()
		delete(m.sseClients, ch)
		m.sseMu.Unlock()
	}()

	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			_, _ = io.WriteString(w, msg)
			if fl != nil {
				fl.Flush()
			}
		}
	}
}

func (m *mockV2Server) serveS3(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/s3/")
	if r.Method == http.MethodPut {
		m.putBlockCalls.Add(1)
		if r.URL.Query().Get("token") == "stale" && m.expirePutOnce.Add(-1) >= 0 {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "presign expired")
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		m.mu.Lock()
		m.objects[key] = data
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method == http.MethodGet {
		m.hookMu.RLock()
		hook := m.onS3Get
		m.hookMu.RUnlock()
		if hook != nil {
			hook(key, r)
		}
		m.getRangeCalls.Add(1)
		rng := r.Header.Get("Range")
		if strings.HasPrefix(rng, "bytes=") {
			m.rangeGetCalls.Add(1)
		} else {
			m.fullBlockGetCalls.Add(1)
		}
		if r.URL.Query().Get("rtoken") == "stale" && m.expireReadGetOnce.Add(-1) >= 0 {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "presign expired")
			return
		}
		if !strings.HasPrefix(rng, "bytes=") && m.failFullBlockGet.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, "full block GET disabled")
			return
		}
		m.mu.Lock()
		data, ok := m.objects[key]
		m.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if strings.HasPrefix(rng, "bytes=") {
			parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
			start, _ := strconv.ParseInt(parts[0], 10, 64)
			end, _ := strconv.ParseInt(parts[1], 10, 64)
			if start < 0 || end >= int64(len(data)) || start > end {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data[start : end+1])
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}
	w.WriteHeader(http.StatusMethodNotAllowed)
}

func (m *mockV2Server) handleLookup(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaLookupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, err.Error())
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.nodes[req.ParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "parent not found")
		return
	}
	if req.RelPath != "" {
		segs := strings.Split(strings.Trim(req.RelPath, "/"), "/")
		var chain []client.V2MetaLookupStep
		for _, seg := range segs {
			if cur.kind != client.V2MetaKindDir {
				writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotADirectory, 20, "not a directory")
				return
			}
			childID, exists := cur.children[seg]
			if !exists {
				writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
				return
			}
			child := m.nodes[childID]
			chain = append(chain, client.V2MetaLookupStep{
				ParentID: cur.id,
				Name:     seg,
				Attr:     m.attrLocked(child),
			})
			cur = child
		}
		writeJSON(w, http.StatusOK, client.V2MetaLookupResponse{Attr: m.attrLocked(cur), Chain: chain})
		return
	}
	if cur.kind != client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotADirectory, 20, "not a directory")
		return
	}
	childID, exists := cur.children[req.Name]
	if !exists {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	writeJSON(w, http.StatusOK, client.V2MetaLookupResponse{Attr: m.attrLocked(m.nodes[childID])})
}

func (m *mockV2Server) handleGetAttr(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaGetAttrRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[req.NodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	writeJSON(w, http.StatusOK, client.V2MetaGetAttrResponse{Attr: m.attrLocked(n)})
}

func (m *mockV2Server) handleSetAttr(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaSetAttrRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[req.NodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	if req.ExpectedRevision != 0 && req.ExpectedRevision != n.revision {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeRevisionConflict, 11, "revision conflict")
		return
	}
	if req.Mode != nil {
		n.mode = *req.Mode & 0o7777
	}
	if req.MtimeMs != nil {
		n.mtimeMs = *req.MtimeMs
	}
	if req.Size != nil {
		if n.kind == client.V2MetaKindDir {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeIsADirectory, 21, "is a directory")
			return
		}
		target := *req.Size
		if target < int64(len(n.data)) {
			n.data = append([]byte(nil), n.data[:target]...)
		} else if target > int64(len(n.data)) {
			grown := make([]byte, target)
			copy(grown, n.data)
			n.data = grown
		}
		if n.storageType == "s3" || target > m.caps.InlineThreshold {
			n.storageType = "extent"
			n.contentLayout = "extent"
			n.extents = nil
			if len(n.data) > 0 {
				sum := sha256.Sum256(n.data)
				bk := "x/" + hex.EncodeToString(sum[:])
				m.objects[bk] = append([]byte(nil), n.data...)
				n.extents = []mockExtentSpan{{fileOff: 0, length: int64(len(n.data)), blockKey: bk}}
			}
		}
		n.revision++
	}
	n.ctimeMs = time.Now().UnixMilli()
	writeJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(n)})
}

func (m *mockV2Server) handleReadDir(w http.ResponseWriter, r *http.Request) {
	m.readDirCalls.Add(1)
	var req client.V2MetaReadDirRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	dir, ok := m.nodes[req.DirID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	if dir.kind != client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotADirectory, 20, "not a directory")
		return
	}
	names := make([]string, 0, len(dir.children))
	for name := range dir.children {
		names = append(names, name)
	}
	sort.Strings(names)
	startIdx := 0
	if req.Cursor != "" {
		startIdx, _ = strconv.Atoi(req.Cursor)
	}
	limit := m.readDirLimit
	if req.Limit > 0 && req.Limit < limit {
		limit = req.Limit
	}
	endIdx := min(startIdx+limit, len(names))
	var entries []client.V2MetaDirEntry
	for _, name := range names[startIdx:endIdx] {
		child := m.nodes[dir.children[name]]
		a := m.attrLocked(child)
		entry := client.V2MetaDirEntry{
			Name:   name,
			NodeID: child.id,
			Kind:   child.kind,
		}
		if req.IncludeAttrs {
			entry.Attr = &a
		}
		entries = append(entries, entry)
	}
	nextCursor := ""
	if endIdx < len(names) {
		nextCursor = strconv.Itoa(endIdx)
	}
	writeJSON(w, http.StatusOK, client.V2MetaReadDirResponse{Entries: entries, NextCursor: nextCursor})
}

func (m *mockV2Server) handleReadLink(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaReadLinkRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[req.NodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	if n.kind != client.V2MetaKindSymlink {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "not a symlink")
		return
	}
	writeJSON(w, http.StatusOK, client.V2MetaReadLinkResponse{Target: n.target})
}

func (m *mockV2Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaCreateRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	parent, ok := m.nodes[req.ParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "parent not found")
		return
	}
	if parent.kind != client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotADirectory, 20, "not a directory")
		return
	}
	if existingID, exists := parent.children[req.Name]; exists {
		if req.Exclusive {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "already exists")
			return
		}
		existing := m.nodes[existingID]
		if existing.kind == client.V2MetaKindDir {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeIsADirectory, 21, "is a directory")
			return
		}
		if req.Layout != "" && existing.contentLayout != "" && req.Layout != existing.contentLayout {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeLayoutConflict, 22, "layout conflict")
			return
		}
		writeJSON(w, http.StatusOK, client.V2MetaCreateResponse{Attr: m.attrLocked(existing)})
		return
	}
	n := m.createFileLocked(parent, req.Name, req.Mode, req.Layout, req.InitialInlineDataBase64, nil)
	writeJSON(w, http.StatusOK, client.V2MetaCreateResponse{Attr: m.attrLocked(n)})
}

func (m *mockV2Server) createFileLocked(
	parent *mockNode,
	name string,
	mode *uint32,
	layout string,
	inlineB64 string,
	mtimeMs *int64,
) *mockNode {
	nowMs := time.Now().UnixMilli()
	if mtimeMs != nil {
		nowMs = *mtimeMs
	}
	var data []byte
	if inlineB64 != "" {
		data, _ = base64.StdEncoding.DecodeString(inlineB64)
	}
	storage := "db9"
	contentLayout := "single"
	if layout == "extent" {
		storage = "extent"
		contentLayout = "extent"
	}
	perm := uint32(0o644)
	if mode != nil {
		perm = *mode & 0o7777
	}
	id := m.nextNodeIDLocked("f")
	n := &mockNode{
		id:            id,
		kind:          client.V2MetaKindFile,
		mode:          perm,
		nlink:         1,
		revision:      1,
		storageType:   storage,
		contentLayout: contentLayout,
		mtimeMs:       nowMs,
		ctimeMs:       nowMs,
		data:          data,
	}
	m.nodes[id] = n
	parent.children[name] = id
	return n
}

func (m *mockV2Server) handleMkdir(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaMkdirRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	parent, ok := m.nodes[req.ParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "parent not found")
		return
	}
	if _, exists := parent.children[req.Name]; exists {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "already exists")
		return
	}
	nowMs := time.Now().UnixMilli()
	perm := uint32(0o755)
	if req.Mode != nil {
		perm = *req.Mode & 0o7777
	}
	id := m.nextNodeIDLocked("d")
	n := &mockNode{
		id:       id,
		kind:     client.V2MetaKindDir,
		mode:     perm,
		nlink:    2,
		revision: 1,
		mtimeMs:  nowMs,
		ctimeMs:  nowMs,
		children: make(map[string]string),
	}
	m.nodes[id] = n
	parent.children[req.Name] = id
	parent.nlink++
	writeJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(n)})
}

func (m *mockV2Server) handleSymlink(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaSymlinkRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	parent, ok := m.nodes[req.ParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "parent not found")
		return
	}
	if _, exists := parent.children[req.Name]; exists {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "already exists")
		return
	}
	nowMs := time.Now().UnixMilli()
	id := m.nextNodeIDLocked("s")
	n := &mockNode{
		id:       id,
		kind:     client.V2MetaKindSymlink,
		mode:     0o777,
		nlink:    1,
		revision: 1,
		mtimeMs:  nowMs,
		ctimeMs:  nowMs,
		target:   req.Target,
	}
	m.nodes[id] = n
	parent.children[req.Name] = id
	writeJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(n)})
}

func (m *mockV2Server) handleLink(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaLinkRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	src, ok := m.nodes[req.SrcNodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "src not found")
		return
	}
	if src.kind == client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeIsADirectory, 21, "cannot link dir")
		return
	}
	dstParent, ok := m.nodes[req.DstParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "dst parent not found")
		return
	}
	if _, exists := dstParent.children[req.DstName]; exists {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "already exists")
		return
	}
	dstParent.children[req.DstName] = src.id
	src.nlink++
	writeJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(src)})
}

func (m *mockV2Server) handleUnlink(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaUnlinkRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	parent, ok := m.nodes[req.ParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "parent not found")
		return
	}
	childID, exists := parent.children[req.Name]
	if !exists {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	child := m.nodes[childID]
	if child.kind == client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeIsADirectory, 21, "is a directory")
		return
	}
	delete(parent.children, req.Name)
	if child.nlink > 0 {
		child.nlink--
	}
	if child.nlink == 0 {
		delete(m.nodes, childID)
	}
	writeJSON(w, http.StatusOK, client.V2MetaOKResponse{OK: true})
}

func (m *mockV2Server) handleRmdir(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaRmdirRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	parent, ok := m.nodes[req.ParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "parent not found")
		return
	}
	childID, exists := parent.children[req.Name]
	if !exists {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	child := m.nodes[childID]
	if child.kind != client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotADirectory, 20, "not a directory")
		return
	}
	if len(child.children) > 0 {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotEmpty, 39, "not empty")
		return
	}
	delete(parent.children, req.Name)
	delete(m.nodes, childID)
	if parent.nlink > 2 {
		parent.nlink--
	}
	writeJSON(w, http.StatusOK, client.V2MetaOKResponse{OK: true})
}

func (m *mockV2Server) handleRenameFile(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaRenameFileRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	sp, ok := m.nodes[req.SrcParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "src parent not found")
		return
	}
	dp, ok := m.nodes[req.DstParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "dst parent not found")
		return
	}
	srcID, exists := sp.children[req.SrcName]
	if !exists {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "src not found")
		return
	}
	if m.nodes[srcID].kind == client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeIsADirectory, 21, "is a directory")
		return
	}
	if dstID, dstExists := dp.children[req.DstName]; dstExists {
		if req.NoReplace {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "already exists")
			return
		}
		dst := m.nodes[dstID]
		if dst.kind == client.V2MetaKindDir {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeIsADirectory, 21, "dst is dir")
			return
		}
		if dstID != srcID {
			if dst.nlink > 0 {
				dst.nlink--
			}
			if dst.nlink == 0 {
				delete(m.nodes, dstID)
			}
		}
	}
	delete(sp.children, req.SrcName)
	dp.children[req.DstName] = srcID
	writeJSON(w, http.StatusOK, client.V2MetaOKResponse{OK: true})
}

func (m *mockV2Server) handleRenameDir(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaRenameDirRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	sp, ok := m.nodes[req.SrcParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "src parent not found")
		return
	}
	dp, ok := m.nodes[req.DstParentID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "dst parent not found")
		return
	}
	srcID, exists := sp.children[req.SrcName]
	if !exists {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "src not found")
		return
	}
	if dstID, dstExists := dp.children[req.DstName]; dstExists {
		dst := m.nodes[dstID]
		if dst.kind != client.V2MetaKindDir {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotADirectory, 20, "dst not dir")
			return
		}
		if !req.ReplaceEmptyDest {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "dst exists")
			return
		}
		if len(dst.children) > 0 {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeNotEmpty, 39, "dst not empty")
			return
		}
		delete(m.nodes, dstID)
	}
	delete(sp.children, req.SrcName)
	dp.children[req.DstName] = srcID
	writeJSON(w, http.StatusOK, client.V2MetaOKResponse{OK: true})
}

func (m *mockV2Server) handleReadPlan(w http.ResponseWriter, r *http.Request) {
	m.readPlanCalls.Add(1)
	var req client.V2MetaReadPlanRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.hookMu.RLock()
	hook := m.onReadPlan
	m.hookMu.RUnlock()
	if hook != nil {
		hook(req)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[req.NodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	if req.ExpectedRevision != 0 && req.ExpectedRevision != n.revision {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeRevisionConflict, 11, "revision conflict")
		return
	}
	size := int64(len(n.data))
	if n.virtualSize > 0 {
		size = n.virtualSize
	}
	if req.Offset > 0 && req.Offset >= size {
		writeV2Err(w, http.StatusRequestedRangeNotSatisfiable, client.V2MetaErrCodeRangeNotSatisfiable, 22, "beyond EOF")
		return
	}
	end := size
	if req.Length > 0 && req.Offset+req.Length < end {
		end = req.Offset + req.Length
	}
	attr := m.attrLocked(n)
	if n.storageType == "db9" {
		slice := n.data[req.Offset:end]
		writeJSON(w, http.StatusOK, client.V2MetaReadPlanResponse{
			Attr:             attr,
			InlineDataBase64: base64.StdEncoding.EncodeToString(slice),
			Extents:          []client.V2MetaReadExtent{},
		})
		return
	}
	ttl := time.Duration(m.readPlanTTL.Load())
	if ttl == 0 {
		ttl = 5 * time.Minute
	}
	expMs := time.Now().Add(ttl).UnixMilli()
	tokenQuery := ""
	if m.expireReadGetOnce.Load() > 0 {
		tokenQuery = "?rtoken=stale"
	}
	if n.storageType == "s3" {
		writeJSON(w, http.StatusOK, client.V2MetaReadPlanResponse{
			Attr: attr,
			Extents: []client.V2MetaReadExtent{{
				FileOffset:   req.Offset,
				Length:       end - req.Offset,
				URL:          m.srv.URL + "/s3/" + n.s3ObjectKey + tokenQuery,
				ObjectOffset: req.Offset,
			}},
			ExpiresAtMs: expMs,
		})
		return
	}

	// Build sparse hole + data extent descriptors for [req.Offset, end), capped at readPlanLimit.
	omitHoles := m.omitHoleExtents.Load()
	var all []client.V2MetaReadExtent
	cur := req.Offset
	for _, sp := range n.extents {
		spEnd := sp.fileOff + sp.length
		if spEnd <= cur {
			continue
		}
		if sp.fileOff >= end {
			break
		}
		if sp.fileOff > cur {
			holeEnd := min(sp.fileOff, end)
			if !omitHoles {
				all = append(all, client.V2MetaReadExtent{
					FileOffset: cur,
					Length:     holeEnd - cur,
					IsHole:     true,
				})
			}
			cur = holeEnd
		}
		clipStart := max(cur, sp.fileOff)
		clipEnd := min(end, spEnd)
		if clipEnd > clipStart {
			all = append(all, client.V2MetaReadExtent{
				FileOffset:   clipStart,
				Length:       clipEnd - clipStart,
				URL:          m.srv.URL + "/s3/" + sp.blockKey + tokenQuery,
				ObjectOffset: sp.objOff + (clipStart - sp.fileOff),
				BlockKey:     sp.blockKey,
			})
			cur = clipEnd
		}
	}
	if cur < end && !omitHoles {
		all = append(all, client.V2MetaReadExtent{
			FileOffset: cur,
			Length:     end - cur,
			IsHole:     true,
		})
	}
	nextOff := int64(0)
	if len(all) > m.readPlanLimit {
		all = all[:m.readPlanLimit]
		last := all[len(all)-1]
		nextOff = last.FileOffset + last.Length
	}
	writeJSON(w, http.StatusOK, client.V2MetaReadPlanResponse{
		Attr:        attr,
		Extents:     all,
		ExpiresAtMs: expMs,
		NextOffset:  nextOff,
	})
}

func (m *mockV2Server) handleBatchRead(w http.ResponseWriter, r *http.Request) {
	m.batchReadCalls.Add(1)
	var req client.V2MetaBatchReadRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(req.NodeIDs) > m.caps.MaxBatchReadItems {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "too many batch-read items")
		return
	}
	items := make([]client.V2MetaBatchItem, len(req.NodeIDs))
	for i, id := range req.NodeIDs {
		n, ok := m.nodes[id]
		if !ok {
			items[i] = client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusNotFound}
			continue
		}
		if n.kind != client.V2MetaKindFile || n.storageType != "db9" {
			items[i] = client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusNotInline}
			continue
		}
		items[i] = client.V2MetaBatchItem{
			NodeID:           id,
			Status:           client.V2MetaBatchStatusOK,
			InlineDataBase64: base64.StdEncoding.EncodeToString(n.data),
			Revision:         n.revision,
		}
	}
	writeJSON(w, http.StatusOK, client.V2MetaBatchReadResponse{Items: items})
}

func (m *mockV2Server) handleBatchCreate(w http.ResponseWriter, r *http.Request) {
	m.batchCreateCalls.Add(1)
	var req client.V2MetaBatchCreateRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(req.Items) > m.caps.MaxBatchCreateItems {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "too many batch-create items")
		return
	}
	var totalBytes int64
	for _, it := range req.Items {
		totalBytes += int64(len(it.InitialInlineDataBase64))
	}
	if totalBytes > m.caps.MaxBatchCreateBytes {
		writeV2Err(w, http.StatusRequestEntityTooLarge, client.V2MetaErrCodePayloadTooLarge, 27, "batch payload too large")
		return
	}
	results := make([]client.V2MetaBatchCreateResult, len(req.Items))
	for i, it := range req.Items {
		parent, ok := m.nodes[it.ParentID]
		if !ok {
			results[i] = client.V2MetaBatchCreateResult{
				Error: &client.V2MetaErrorResponse{Code: client.V2MetaErrCodeNotFound, Errno: 2, Message: "parent not found"},
			}
			continue
		}
		if _, exists := parent.children[it.Name]; exists && it.Exclusive {
			results[i] = client.V2MetaBatchCreateResult{
				Error: &client.V2MetaErrorResponse{Code: client.V2MetaErrCodeAlreadyExists, Errno: 17, Message: "already exists"},
			}
			continue
		}
		nowMs := time.Now().UnixMilli()
		if it.MtimeMs != nil {
			nowMs = *it.MtimeMs
		}
		switch it.Kind {
		case client.V2MetaKindDir:
			id := m.nextNodeIDLocked("d")
			perm := uint32(0o755)
			if it.Mode != nil {
				perm = *it.Mode & 0o7777
			}
			n := &mockNode{id: id, kind: client.V2MetaKindDir, mode: perm, nlink: 2, revision: 1, mtimeMs: nowMs, ctimeMs: nowMs, children: make(map[string]string)}
			m.nodes[id] = n
			parent.children[it.Name] = id
			a := m.attrLocked(n)
			results[i] = client.V2MetaBatchCreateResult{Attr: &a}
		case client.V2MetaKindSymlink:
			id := m.nextNodeIDLocked("s")
			n := &mockNode{id: id, kind: client.V2MetaKindSymlink, mode: 0o777, nlink: 1, revision: 1, mtimeMs: nowMs, ctimeMs: nowMs, target: it.Target}
			m.nodes[id] = n
			parent.children[it.Name] = id
			a := m.attrLocked(n)
			results[i] = client.V2MetaBatchCreateResult{Attr: &a}
		default:
			n := m.createFileLocked(parent, it.Name, it.Mode, it.Layout, it.InitialInlineDataBase64, it.MtimeMs)
			a := m.attrLocked(n)
			results[i] = client.V2MetaBatchCreateResult{Attr: &a}
		}
	}
	writeJSON(w, http.StatusOK, client.V2MetaBatchCreateResponse{Items: results})
}

func (m *mockV2Server) handleAllocWrite(w http.ResponseWriter, r *http.Request) {
	m.allocWriteCalls.Add(1)
	var req client.V2MetaAllocWriteRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[req.NodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	if req.ExpectedRevision != n.revision {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeRevisionConflict, 11, "revision conflict")
		return
	}
	uploadID := m.nextNodeIDLocked("up")
	sess := &mockUploadSession{
		uploadID: uploadID,
		nodeID:   req.NodeID,
		rev:      req.ExpectedRevision,
		newSize:  req.NewSize,
		blocks:   make(map[string]int64),
	}
	outBlocks := make([]client.V2MetaWriteBlock, len(req.Blocks))
	for i, blk := range req.Blocks {
		bk := "x/" + blk.SHA256
		_, exists := m.objects[bk]
		sess.blocks[blk.SHA256] = blk.Size
		token := "fresh"
		if m.expirePutOnce.Load() > 0 {
			token = "stale"
		}
		outBlocks[i] = client.V2MetaWriteBlock{
			Chunk:      blk.Chunk,
			Off:        blk.Off,
			Size:       blk.Size,
			SHA256:     blk.SHA256,
			BlockKey:   bk,
			SkipUpload: exists,
			URL:        m.srv.URL + "/s3/" + bk + "?token=" + token,
		}
	}
	m.uploads[uploadID] = sess
	writeJSON(w, http.StatusOK, client.V2MetaAllocWriteResponse{
		UploadID:       uploadID,
		ExpiresAtMs:    time.Now().Add(10 * time.Minute).UnixMilli(),
		URLExpiresAtMs: time.Now().Add(5 * time.Minute).UnixMilli(),
		Blocks:         outBlocks,
	})
}

func (m *mockV2Server) handleAllocWriteRefresh(w http.ResponseWriter, r *http.Request) {
	m.refreshCalls.Add(1)
	var req client.V2MetaAllocWriteRefreshRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	defer m.mu.Unlock()
	sess, ok := m.uploads[req.UploadID]
	if !ok {
		writeV2Err(w, http.StatusGone, client.V2MetaErrCodeUploadExpired, 116, "upload expired")
		return
	}
	out := make([]client.V2MetaWriteBlock, len(req.Blocks))
	for i, b := range req.Blocks {
		bk := "x/" + b.SHA256
		out[i] = client.V2MetaWriteBlock{
			Size:     sess.blocks[b.SHA256],
			SHA256:   b.SHA256,
			BlockKey: bk,
			URL:      m.srv.URL + "/s3/" + bk + "?token=fresh",
		}
	}
	writeJSON(w, http.StatusOK, client.V2MetaAllocWriteRefreshResponse{
		UploadID:       req.UploadID,
		ExpiresAtMs:    time.Now().Add(10 * time.Minute).UnixMilli(),
		URLExpiresAtMs: time.Now().Add(5 * time.Minute).UnixMilli(),
		Blocks:         out,
	})
}

func (m *mockV2Server) handleCommitWrite(w http.ResponseWriter, r *http.Request) {
	var req client.V2MetaCommitWriteRequest
	_ = json.NewDecoder(r.Body).Decode(&req)

	if req.Mode == client.V2MetaCommitPatchExtent {
		if m.compactFailOnce.Add(-1) >= 0 {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeCompactRequired, 11, "compact required")
			return
		}
		if m.deletingFailOnce.Add(-1) >= 0 {
			writeV2Err(w, http.StatusServiceUnavailable, client.V2MetaErrCodeExtentBlockDeleting, 11, "block deleting")
			return
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[req.NodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
		return
	}
	if req.ExpectedRevision != n.revision {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeRevisionConflict, 11, "revision conflict")
		return
	}

	switch req.Mode {
	case client.V2MetaCommitReplaceInline:
		if n.contentLayout == "extent" {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeLayoutConflict, 22, "layout conflict")
			return
		}
		if req.NewSize != 0 {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "new_size forbidden on replace_inline")
			return
		}
		data, err := base64.StdEncoding.DecodeString(req.InlineDataBase64)
		if err != nil {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "bad base64")
			return
		}
		m.inlineCommitCalls.Add(1)
		n.storageType = "db9"
		n.contentLayout = "single"
		n.data = data
		n.revision++
	case client.V2MetaCommitPatchInline:
		if n.storageType != "db9" || n.contentLayout == "extent" {
			writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeLayoutConflict, 22, "layout conflict")
			return
		}
		data, err := base64.StdEncoding.DecodeString(req.InlineDataBase64)
		if err != nil {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "bad base64")
			return
		}
		m.inlineCommitCalls.Add(1)
		end := req.InlineOffset + int64(len(data))
		if end > int64(len(n.data)) {
			grown := make([]byte, end)
			copy(grown, n.data)
			n.data = grown
		}
		copy(n.data[req.InlineOffset:], data)
		n.revision++
	case client.V2MetaCommitPatchExtent:
		m.extentCommitCalls.Add(1)
		if len(n.extents) == 0 && len(n.data) > 0 {
			sum := sha256.Sum256(n.data)
			bk := "x/" + hex.EncodeToString(sum[:])
			m.objects[bk] = append([]byte(nil), n.data...)
			n.extents = []mockExtentSpan{{fileOff: 0, length: int64(len(n.data)), blockKey: bk}}
		}
		buf := make([]byte, req.NewSize)
		copy(buf, n.data)
		extents := clipExtentSpans(n.extents, req.NewSize)
		for _, sl := range req.Slices {
			blkData, exists := m.objects[sl.BlockKey]
			if !exists {
				writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "missing block "+sl.BlockKey)
				return
			}
			fileOff := int64(sl.Chunk)*m.caps.ChunkWindowSize + int64(sl.Off)
			copy(buf[fileOff:], blkData[sl.BOff:sl.BOff+sl.Len])
			extents = overlayExtentSpan(extents, mockExtentSpan{
				fileOff:  fileOff,
				length:   int64(sl.Len),
				blockKey: sl.BlockKey,
				objOff:   int64(sl.BOff),
			})
		}
		n.storageType = "extent"
		n.contentLayout = "extent"
		n.virtualSize = 0
		n.data = buf
		n.extents = clipExtentSpans(extents, req.NewSize)
		n.revision++
	default:
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "unknown commit mode")
		return
	}

	a := m.attrLocked(n)
	writeJSON(w, http.StatusOK, client.V2MetaCommitWriteResponse{
		Attr:              &a,
		CommittedRevision: n.revision,
		FileID:            n.id,
	})
}

func (m *mockV2Server) handleCopyRange(w http.ResponseWriter, r *http.Request) {
	m.copyRangeCalls.Add(1)
	var req client.V2MetaCopyRangeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, err.Error())
		return
	}
	m.hookMu.RLock()
	hook := m.onCopyRange
	m.hookMu.RUnlock()
	if hook != nil && hook(w, req) {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	src, ok := m.nodes[req.SrcNodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "src not found")
		return
	}
	dst, ok := m.nodes[req.DstNodeID]
	if !ok {
		writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "dst not found")
		return
	}
	if src.kind == client.V2MetaKindDir || dst.kind == client.V2MetaKindDir {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeIsADirectory, 21, "is a directory")
		return
	}
	if req.SrcOffset < 0 || req.DstOffset < 0 || req.Length < 0 {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "invalid range")
		return
	}
	if req.ExpectedDstRevision != 0 && req.ExpectedDstRevision != dst.revision {
		writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeRevisionConflict, 11, "revision conflict")
		return
	}

	srcSize := int64(len(src.data))
	if src.virtualSize > 0 {
		srcSize = src.virtualSize
	}
	if req.SrcOffset >= srcSize || req.Length == 0 {
		writeJSON(w, http.StatusOK, client.V2MetaCopyRangeResponse{
			CopiedBytes: 0,
			DstAttr:     m.attrLocked(dst),
			EventSeq:    int64(m.sseSeq.Load()),
		})
		return
	}
	copied := min(req.Length, srcSize-req.SrcOffset)

	// Snapshot source extents (promoting inline/single bytes into a block if needed)
	// so self-copies and cross-file clones both clone cleanly without S3 I/O.
	srcSpans := append([]mockExtentSpan(nil), src.extents...)
	if len(srcSpans) == 0 && len(src.data) > 0 {
		sum := sha256.Sum256(src.data)
		bk := "x/" + hex.EncodeToString(sum[:])
		m.objects[bk] = append([]byte(nil), src.data...)
		srcSpans = []mockExtentSpan{{fileOff: 0, length: int64(len(src.data)), blockKey: bk}}
	}

	dstExtents := append([]mockExtentSpan(nil), dst.extents...)
	if len(dstExtents) == 0 && len(dst.data) > 0 {
		sum := sha256.Sum256(dst.data)
		bk := "x/" + hex.EncodeToString(sum[:])
		m.objects[bk] = append([]byte(nil), dst.data...)
		dstExtents = []mockExtentSpan{{fileOff: 0, length: int64(len(dst.data)), blockKey: bk}}
	}

	// Clear overwritten destination range [DstOffset, DstOffset+copied), then overlay cloned spans.
	dstEnd := req.DstOffset + copied
	cleared := make([]mockExtentSpan, 0, len(dstExtents)+2)
	for _, sp := range dstExtents {
		spStart := sp.fileOff
		spEnd := sp.fileOff + sp.length
		if spEnd <= req.DstOffset || spStart >= dstEnd {
			cleared = append(cleared, sp)
			continue
		}
		if spStart < req.DstOffset {
			cleared = append(cleared, mockExtentSpan{
				fileOff:  spStart,
				length:   req.DstOffset - spStart,
				blockKey: sp.blockKey,
				objOff:   sp.objOff,
			})
		}
		if spEnd > dstEnd {
			cleared = append(cleared, mockExtentSpan{
				fileOff:  dstEnd,
				length:   spEnd - dstEnd,
				blockKey: sp.blockKey,
				objOff:   sp.objOff + (dstEnd - spStart),
			})
		}
	}
	srcRangeEnd := req.SrcOffset + copied
	for _, sp := range srcSpans {
		clipStart := max(sp.fileOff, req.SrcOffset)
		clipEnd := min(sp.fileOff+sp.length, srcRangeEnd)
		if clipEnd <= clipStart {
			continue
		}
		cleared = overlayExtentSpan(cleared, mockExtentSpan{
			fileOff:  req.DstOffset + (clipStart - req.SrcOffset),
			length:   clipEnd - clipStart,
			blockKey: sp.blockKey,
			objOff:   sp.objOff + (clipStart - sp.fileOff),
		})
	}

	dstSize := int64(len(dst.data))
	if dst.virtualSize > 0 {
		dstSize = dst.virtualSize
	}
	newSize := max(dstSize, dstEnd)
	if src.virtualSize > 0 || dst.virtualSize > 0 {
		dst.virtualSize = newSize
		dst.data = nil
	} else {
		srcCopy := make([]byte, copied)
		copy(srcCopy, src.data[req.SrcOffset:req.SrcOffset+copied])
		newData := make([]byte, newSize)
		copy(newData, dst.data)
		copy(newData[req.DstOffset:], srcCopy)
		dst.data = newData
	}

	nowMs := time.Now().UnixMilli()
	dst.storageType = "extent"
	dst.contentLayout = "extent"
	dst.extents = clipExtentSpans(cleared, newSize)
	dst.revision++
	dst.mtimeMs = nowMs
	dst.ctimeMs = nowMs
	seq := int64(m.sseSeq.Add(1))
	writeJSON(w, http.StatusOK, client.V2MetaCopyRangeResponse{
		CopiedBytes: copied,
		DstAttr:     m.attrLocked(dst),
		EventSeq:    seq,
	})
}

/* Unit Tests */

func newTestRemoteFS(t *testing.T, srv *mockV2Server, cfg Config) *FS {
	t.Helper()
	cl := client.New(srv.srv.URL, "test-key")
	if cfg.Actor != "" {
		cl.SetActor(cfg.Actor)
	}
	cfg.Client = cl
	rfs, err := New(cfg)
	if err != nil {
		t.Fatalf("remote.New: %v", err)
	}
	if err := rfs.Start(context.Background()); err != nil {
		t.Fatalf("remote.Start: %v", err)
	}
	t.Cleanup(func() {
		_ = rfs.Stop(context.Background())
	})
	return rfs
}

func TestRemoteCRUDHardlinksSymlinksRename(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

	// Mkdir + Create + Lookup + GetAttr + SetAttr.
	dirAttr, err := rfs.Mkdir(ctx, inofs.RootIno, "work", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if dirAttr.Ino <= inofs.RootIno || dirAttr.Kind != inofs.KindDir {
		t.Fatalf("unexpected dir attr: %+v", dirAttr)
	}
	// "." and ".." lookups work without path reconstruction.
	if dot, err := rfs.Lookup(ctx, dirAttr.Ino, "."); err != nil || dot.Ino != dirAttr.Ino {
		t.Fatalf("Lookup(.): attr=%+v err=%v", dot, err)
	}
	if dotdot, err := rfs.Lookup(ctx, dirAttr.Ino, ".."); err != nil || dotdot.Ino != inofs.RootIno {
		t.Fatalf("Lookup(..): attr=%+v err=%v", dotdot, err)
	}

	fAttr, fh, err := rfs.Create(ctx, dirAttr.Ino, "alpha.txt", 0o640, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer func() { _ = fh.Release(ctx) }()

	// Exclusive duplicate create fails with ErrExist.
	if _, _, err := rfs.Create(ctx, dirAttr.Ino, "alpha.txt", 0o640, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL)); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("expected ErrExist, got %v", err)
	}

	// Hardlink preserves identical inode number.
	linkAttr, err := rfs.Link(ctx, fAttr.Ino, dirAttr.Ino, "alpha-link.txt")
	if err != nil {
		t.Fatalf("Link: %v", err)
	}
	if linkAttr.Ino != fAttr.Ino || linkAttr.Nlink != 2 {
		t.Fatalf("hardlink ino/nlink mismatch: orig=%+v link=%+v", fAttr, linkAttr)
	}
	lookedUp, err := rfs.Lookup(ctx, dirAttr.Ino, "alpha-link.txt")
	if err != nil || lookedUp.Ino != fAttr.Ino {
		t.Fatalf("Lookup hardlink: attr=%+v err=%v", lookedUp, err)
	}

	// Symlink + ReadLink.
	symAttr, err := rfs.Symlink(ctx, dirAttr.Ino, "sym", "./alpha.txt")
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	target, err := rfs.ReadLink(ctx, symAttr.Ino)
	if err != nil || target != "./alpha.txt" {
		t.Fatalf("ReadLink: target=%q err=%v", target, err)
	}

	// Paginated ReadDir (mock page limit = 2, directory has 3 entries).
	entries, err := rfs.ReadDir(ctx, dirAttr.Ino)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("ReadDir got %d entries, want 3: %+v", len(entries), entries)
	}
	if entries[0].Name != "alpha-link.txt" || entries[1].Name != "alpha.txt" || entries[2].Name != "sym" {
		t.Fatalf("unexpected ReadDir order: %+v", entries)
	}

	// SetAttr mode + mtime.
	mode := uint32(0o600)
	mt := time.UnixMilli(1700000123000)
	updated, err := rfs.SetAttr(ctx, fAttr.Ino, inofs.SetAttrRequest{Mode: &mode, Mtime: &mt})
	if err != nil {
		t.Fatalf("SetAttr: %v", err)
	}
	if updated.Mode != 0o600 || updated.Mtime.UnixMilli() != 1700000123000 {
		t.Fatalf("unexpected SetAttr result: %+v", updated)
	}

	// Rename file with RenameNoReplace conflict, RenameExchange -> ErrNoSys, then overwrite.
	if err := rfs.Rename(ctx, dirAttr.Ino, "alpha.txt", dirAttr.Ino, "alpha-link.txt", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("RenameNoReplace expected ErrExist, got %v", err)
	}
	if err := rfs.Rename(ctx, dirAttr.Ino, "alpha.txt", dirAttr.Ino, "alpha-link.txt", inofs.RenameExchange); !errors.Is(err, inofs.ErrNoSys) {
		t.Fatalf("RenameExchange expected ErrNoSys, got %v", err)
	}
	if err := rfs.Rename(ctx, dirAttr.Ino, "alpha.txt", dirAttr.Ino, "beta.txt", 0); err != nil {
		t.Fatalf("Rename file: %v", err)
	}

	// Rename dir replacing empty dest.
	d1, err := rfs.Mkdir(ctx, inofs.RootIno, "d1", 0o755)
	if err != nil {
		t.Fatalf("Mkdir d1: %v", err)
	}
	if _, err := rfs.Mkdir(ctx, inofs.RootIno, "d2", 0o755); err != nil {
		t.Fatalf("Mkdir d2: %v", err)
	}
	if err := rfs.Rename(ctx, inofs.RootIno, "d1", inofs.RootIno, "d2", 0); err != nil {
		t.Fatalf("Rename dir over empty dest: %v", err)
	}
	d2After, err := rfs.Lookup(ctx, inofs.RootIno, "d2")
	if err != nil || d2After.Ino != d1.Ino {
		t.Fatalf("expected d2 to keep d1 ino %d, got %+v err=%v", d1.Ino, d2After, err)
	}

	// Unlink & Rmdir (non-empty -> ErrNotEmpty).
	if err := rfs.Rmdir(ctx, inofs.RootIno, "work"); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("expected ErrNotEmpty for non-empty rmdir, got %v", err)
	}
	for _, name := range []string{"beta.txt", "alpha-link.txt", "sym"} {
		if err := rfs.Unlink(ctx, dirAttr.Ino, name); err != nil {
			t.Fatalf("Unlink %s: %v", name, err)
		}
	}
	if err := rfs.Rmdir(ctx, inofs.RootIno, "work"); err != nil {
		t.Fatalf("Rmdir work: %v", err)
	}
}

func TestRemoteSubtreeRootMount(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)

	// Pre-populate /a/b/hello.txt on the server.
	rootFS := newTestRemoteFS(t, srv, Config{Exclusive: true})
	dirA, err := rootFS.Mkdir(ctx, inofs.RootIno, "a", 0o755)
	if err != nil {
		t.Fatalf("Mkdir a: %v", err)
	}
	dirB, err := rootFS.Mkdir(ctx, dirA.Ino, "b", 0o755)
	if err != nil {
		t.Fatalf("Mkdir b: %v", err)
	}
	fAttr, fh, err := rootFS.Create(ctx, dirB.Ino, "hello.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create hello.txt: %v", err)
	}
	if _, err := fh.WriteAt(ctx, 0, []byte("subtree-data")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	_ = fh.Release(ctx)

	// Mount RemoteRoot = "/a/b": RootIno (1) must pin directly to b's node_id!
	subFS := newTestRemoteFS(t, srv, Config{RemoteRoot: "/a/b", Exclusive: true})
	dirBNodeID, _ := rootFS.NodeIDForIno(dirB.Ino)
	subRootNodeID, ok := subFS.NodeIDForIno(inofs.RootIno)
	if !ok || subRootNodeID != dirBNodeID {
		t.Fatalf("expected RootIno to map to %q, got %q (ok=%v)", dirBNodeID, subRootNodeID, ok)
	}

	child, err := subFS.Lookup(ctx, inofs.RootIno, "hello.txt")
	if err != nil {
		t.Fatalf("subtree Lookup: %v", err)
	}
	origID, _ := rootFS.NodeIDForIno(fAttr.Ino)
	subID, _ := subFS.NodeIDForIno(child.Ino)
	if origID != subID {
		t.Fatalf("expected same node_id %q, got %q", origID, subID)
	}
	buf := make([]byte, 32)
	n, err := subFS.ReadAt(ctx, child.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "subtree-data" {
		t.Fatalf("ReadAt subtree file: got %q err=%v", string(buf[:n]), err)
	}

	// Mounting a regular file as RemoteRoot must fail with ErrNotDir.
	cl := client.New(srv.srv.URL, "test-key")
	badFS, err := New(Config{Client: cl, RemoteRoot: "/a/b/hello.txt", Exclusive: true})
	if err != nil {
		t.Fatalf("New badFS: %v", err)
	}
	if err := badFS.Start(ctx); !errors.Is(err, inofs.ErrNotDir) {
		t.Fatalf("expected ErrNotDir for file RemoteRoot, got %v", err)
	}
}

func TestRemoteReadPlanesInlineSparseExtentS3SingleAndEOF(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true, ReadConcurrency: 4})

	// 1. Inline db9 read + EOF beyond file size (server 416 -> (0, nil)).
	inlAttr, fh, err := rfs.Create(ctx, inofs.RootIno, "inline.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create inline.txt: %v", err)
	}
	_ = fh.Release(ctx)
	if _, err := rfs.WriteAt(ctx, inlAttr.Ino, 0, []byte("hello world")); err != nil {
		t.Fatalf("WriteAt inline: %v", err)
	}
	buf := make([]byte, 64)
	n, err := rfs.ReadAt(ctx, inlAttr.Ino, 6, buf)
	if err != nil || string(buf[:n]) != "world" {
		t.Fatalf("ReadAt inline: got %q err=%v", string(buf[:n]), err)
	}
	n, err = rfs.ReadAt(ctx, inlAttr.Ino, 100, buf)
	if err != nil || n != 0 {
		t.Fatalf("ReadAt beyond EOF: got n=%d err=%v, want (0, nil)", n, err)
	}

	// 2. Sparse extent file with holes + multiple extents spanning > readPlanLimit (NextOffset continuation).
	srv.seedSparseExtent("root", "sparse.bin", 100, map[int64][]byte{
		4:  []byte("AAAA"),
		24: []byte("BBBB"),
		60: []byte("CCCC"),
		90: []byte("DDDD"),
	})
	sparseAttr, err := rfs.Lookup(ctx, inofs.RootIno, "sparse.bin")
	if err != nil {
		t.Fatalf("Lookup sparse.bin: %v", err)
	}
	got := make([]byte, 100)
	// Pre-fill dst with non-zero bytes to prove holes are explicitly zero-filled.
	for i := range got {
		got[i] = 0xff
	}
	n, err = rfs.ReadAt(ctx, sparseAttr.Ino, 0, got)
	if err != nil || n != 100 {
		t.Fatalf("ReadAt sparse.bin: n=%d err=%v", n, err)
	}
	want := make([]byte, 100)
	copy(want[4:], "AAAA")
	copy(want[24:], "BBBB")
	copy(want[60:], "CCCC")
	copy(want[90:], "DDDD")
	if !bytes.Equal(got, want) {
		t.Fatalf("sparse extent mismatch:\n got=%x\nwant=%x", got, want)
	}
	if srv.getRangeCalls.Load() < 4 {
		t.Fatalf("expected >=4 presigned GET range calls, got %d", srv.getRangeCalls.Load())
	}

	// 3. s3/single presigned range read.
	s3Payload := bytes.Repeat([]byte("0123456789"), 20)
	srv.seedS3Single("root", "legacy-s3.bin", s3Payload)
	s3Attr, err := rfs.Lookup(ctx, inofs.RootIno, "legacy-s3.bin")
	if err != nil {
		t.Fatalf("Lookup legacy-s3.bin: %v", err)
	}
	sub := make([]byte, 25)
	n, err = rfs.ReadAt(ctx, s3Attr.Ino, 15, sub)
	if err != nil || n != 25 || !bytes.Equal(sub, s3Payload[15:40]) {
		t.Fatalf("ReadAt s3/single: n=%d err=%v got=%q", n, err, string(sub[:n]))
	}
}

func TestRemoteWritePlanesInlineExtentDedupRefreshAndRetry(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true, UploadConcurrency: 4})

	// 1. 1-RTT replace_inline + patch_inline for small db9 files.
	smallAttr, fh, err := rfs.Create(ctx, inofs.RootIno, "small.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create small.txt: %v", err)
	}
	_ = fh.Release(ctx)
	sz := int64(5)
	if _, err := rfs.WriteSegments(ctx, smallAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("hello")}}, &sz); err != nil {
		t.Fatalf("WriteSegments replace_inline: %v", err)
	}
	if _, err := rfs.WriteAt(ctx, smallAttr.Ino, 1, []byte("A")); err != nil {
		t.Fatalf("WriteAt patch_inline: %v", err)
	}
	if srv.inlineCommitCalls.Load() != 2 || srv.allocWriteCalls.Load() != 0 {
		t.Fatalf("expected 2 inline commits and 0 alloc-write, got inline=%d alloc=%d",
			srv.inlineCommitCalls.Load(), srv.allocWriteCalls.Load())
	}
	buf := make([]byte, 16)
	n, err := rfs.ReadAt(ctx, smallAttr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "hAllo" {
		t.Fatalf("ReadAt small.txt = %q err=%v, want hAllo", string(buf[:n]), err)
	}

	// 2. Large write crossing MaxBlockSize (32) and ChunkWindowSize (64) with duplicate
	// blocks (verifying SkipUpload dedup) + presign refresh + compact/deleting retry.
	largeAttr, fh2, err := rfs.Create(ctx, inofs.RootIno, "large.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create large.bin: %v", err)
	}
	_ = fh2.Release(ctx)

	blockA := bytes.Repeat([]byte("A"), 32)
	blockB := bytes.Repeat([]byte("B"), 32)
	// 128 bytes = [blockA, blockB, blockA, blockB] across 2 chunk windows (64 each).
	payload := append(append(append(append([]byte{}, blockA...), blockB...), blockA...), blockB...)
	srv.expirePutOnce.Store(1)
	srv.compactFailOnce.Store(1)
	srv.deletingFailOnce.Store(1)

	largeSize := int64(len(payload))
	committed, err := rfs.WriteSegments(ctx, largeAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &largeSize)
	if err != nil {
		t.Fatalf("WriteSegments large extent: %v", err)
	}
	if committed.Size != largeSize || committed.ContentLayout != "extent" {
		t.Fatalf("unexpected committed attr: %+v", committed)
	}
	if srv.refreshCalls.Load() < 1 {
		t.Fatalf("expected alloc-write/refresh on expired presigned PUT, got %d", srv.refreshCalls.Load())
	}
	if srv.extentCommitCalls.Load() < 1 {
		t.Fatalf("expected extent commit success after compact/deleting retries")
	}
	gotLarge := make([]byte, len(payload))
	n, err = rfs.ReadAt(ctx, largeAttr.Ino, 0, gotLarge)
	if err != nil || n != len(payload) || !bytes.Equal(gotLarge, payload) {
		t.Fatalf("ReadAt large.bin mismatch: n=%d err=%v", n, err)
	}

	// Second write with identical content skips all uploads via server SkipUpload dedup.
	putsBefore := srv.putBlockCalls.Load()
	if _, err := rfs.WriteSegments(ctx, largeAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &largeSize); err != nil {
		t.Fatalf("second WriteSegments dedup: %v", err)
	}
	if srv.putBlockCalls.Load() != putsBefore {
		t.Fatalf("expected 0 new PUTs on deduped rewrite, got +%d", srv.putBlockCalls.Load()-putsBefore)
	}

	// 3. Partial write to s3/single promotes transparently to extent preserving ino & prefix.
	orig := bytes.Repeat([]byte("S"), 100)
	srv.seedS3Single("root", "promote.bin", orig)
	pAttr, err := rfs.Lookup(ctx, inofs.RootIno, "promote.bin")
	if err != nil {
		t.Fatalf("Lookup promote.bin: %v", err)
	}
	if _, err := rfs.WriteAt(ctx, pAttr.Ino, 10, []byte("PATCH")); err != nil {
		t.Fatalf("WriteAt s3/single promote: %v", err)
	}
	after, err := rfs.GetAttr(ctx, pAttr.Ino)
	if err != nil || after.ContentLayout != "extent" || after.Ino != pAttr.Ino {
		t.Fatalf("expected in-place extent promotion, got %+v err=%v", after, err)
	}
	gotPromoted := make([]byte, 100)
	n, err = rfs.ReadAt(ctx, pAttr.Ino, 0, gotPromoted)
	if err != nil || n != 100 || string(gotPromoted[10:15]) != "PATCH" || string(gotPromoted[:10]) != "SSSSSSSSSS" {
		t.Fatalf("promoted bytes mismatch: n=%d err=%v head=%q", n, err, string(gotPromoted[:20]))
	}
}

func TestRemoteBatchCreateAndBatchReadChunking(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

	// MaxBatchCreateItems = 3, MaxBatchReadItems = 3 -> 7 items must chunk into 3 RPCs.
	items := make([]inofs.BatchCreateItem, 0, 7)
	for i := 0; i < 5; i++ {
		items = append(items, inofs.BatchCreateItem{
			ParentIno: inofs.RootIno,
			Name:      fmt.Sprintf("f%d.txt", i),
			Kind:      inofs.KindRegular,
			Mode:      0o644,
			Exclusive: true,
			Data:      []byte(fmt.Sprintf("payload-%d", i)),
		})
	}
	items = append(items,
		inofs.BatchCreateItem{
			ParentIno: inofs.RootIno,
			Name:      "big-in-batch.bin",
			Kind:      inofs.KindRegular,
			Mode:      0o644,
			Exclusive: true,
			Data:      bytes.Repeat([]byte("Z"), 90), // > InlineThreshold (64) -> extent fallback
		},
		inofs.BatchCreateItem{
			ParentIno: inofs.RootIno,
			Name:      "sub-in-batch",
			Kind:      inofs.KindDir,
			Mode:      0o755,
		},
	)

	results, err := rfs.BatchCreate(ctx, items)
	if err != nil {
		t.Fatalf("BatchCreate: %v", err)
	}
	if len(results) != 7 {
		t.Fatalf("BatchCreate results len = %d, want 7", len(results))
	}
	for i, res := range results {
		if res.Err != nil {
			t.Fatalf("item %d err: %v", i, res.Err)
		}
	}
	if srv.batchCreateCalls.Load() != 3 {
		t.Fatalf("expected 3 chunked BatchCreate RPCs (3+3+1), got %d", srv.batchCreateCalls.Load())
	}

	// Verify oversized item data landed via extent upload.
	bigBuf := make([]byte, 90)
	if n, err := rfs.ReadAt(ctx, results[5].Attr.Ino, 0, bigBuf); err != nil || n != 90 || !bytes.Equal(bigBuf, bytes.Repeat([]byte("Z"), 90)) {
		t.Fatalf("ReadAt big-in-batch: n=%d err=%v", n, err)
	}

	// BatchRead all 7 inodes (5 inline files + 1 extent file + 1 dir) -> chunked into 3 RPCs;
	// only the 5 inline files appear in the returned map.
	inos := make([]uint64, len(results))
	for i, r := range results {
		inos[i] = r.Attr.Ino
	}
	payloads, err := rfs.BatchRead(ctx, inos)
	if err != nil {
		t.Fatalf("BatchRead: %v", err)
	}
	if srv.batchReadCalls.Load() != 3 {
		t.Fatalf("expected 3 chunked BatchRead RPCs (3+3+1), got %d", srv.batchReadCalls.Load())
	}
	if len(payloads) != 5 {
		t.Fatalf("expected 5 inline payloads, got %d", len(payloads))
	}
	for i := 0; i < 5; i++ {
		want := fmt.Sprintf("payload-%d", i)
		if string(payloads[results[i].Attr.Ino]) != want {
			t.Fatalf("BatchRead[%d] = %q, want %q", i, string(payloads[results[i].Attr.Ino]), want)
		}
	}
}

func TestRemoteSSEInodeInvalidation(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: false, Actor: "self-mount"})
	srv.waitForSSEClient(t)

	// Populate dir, file + hardlink, and target file to replace on rename.
	dirA, err := rfs.Mkdir(ctx, inofs.RootIno, "dirA", 0o755)
	if err != nil {
		t.Fatalf("Mkdir dirA: %v", err)
	}
	dirB, err := rfs.Mkdir(ctx, inofs.RootIno, "dirB", 0o755)
	if err != nil {
		t.Fatalf("Mkdir dirB: %v", err)
	}
	f1, fh1, err := rfs.Create(ctx, dirA.Ino, "f1", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create f1: %v", err)
	}
	_ = fh1.Release(ctx)
	if _, err := rfs.Link(ctx, f1.Ino, dirA.Ino, "f1-hardlink"); err != nil {
		t.Fatalf("Link: %v", err)
	}
	f2, fh2, err := rfs.Create(ctx, dirB.Ino, "f2", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create f2: %v", err)
	}
	_ = fh2.Release(ctx)

	dirAID, _ := rfs.NodeIDForIno(dirA.Ino)
	dirBID, _ := rfs.NodeIDForIno(dirB.Ino)
	f1ID, _ := rfs.NodeIDForIno(f1.Ino)
	f2ID, _ := rfs.NodeIDForIno(f2.Ino)

	evCh := make(chan inofs.CacheEvent, 32)
	unsub := rfs.Subscribe(func(ev inofs.CacheEvent) {
		evCh <- ev
	})
	defer unsub()

	collect := func(n int) []inofs.CacheEvent {
		t.Helper()
		var out []inofs.CacheEvent
		deadline := time.After(3 * time.Second)
		for len(out) < n {
			select {
			case ev := <-evCh:
				out = append(out, ev)
			case <-deadline:
				t.Fatalf("timed out waiting for %d events, got %d: %+v", n, len(out), out)
			}
		}
		return out
	}

	// 1. Self-echo is silently ignored.
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          1,
		Op:           "write",
		Actor:        "self-mount",
		NodeID:       f1ID,
		ParentNodeID: dirAID,
	})

	// 2. Foreign hardlink write emits EventDataChanged on shared ino.
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          2,
		Op:           "write",
		Actor:        "other-mount",
		NodeID:       f1ID,
		ParentNodeID: dirAID,
		EventMeta:    &client.FSEventMeta{SrcName: "f1-hardlink"},
	})
	evs := collect(3)
	if evs[0].Kind != inofs.EventDataChanged || evs[0].Ino != f1.Ino || !evs[0].KernelInvalidate {
		t.Fatalf("expected EventDataChanged on f1 ino %d, got %+v", f1.Ino, evs[0])
	}
	if evs[1].Kind != inofs.EventEntryChanged || evs[1].ParentIno != dirA.Ino || evs[1].Name != "f1-hardlink" {
		t.Fatalf("expected EventEntryChanged for f1-hardlink, got %+v", evs[1])
	}
	if evs[2].Kind != inofs.EventDirChanged || evs[2].ParentIno != dirA.Ino {
		t.Fatalf("expected EventDirChanged on dirA, got %+v", evs[2])
	}

	// 3. Foreign rename with dst_parent_node_id + replaced_node_id emits full inode invalidation.
	srv.pushSSE("reset", client.ResetEvent{
		Seq:          3,
		Reason:       "rename",
		Op:           "rename",
		Actor:        "other-mount",
		NodeID:       f1ID,
		ParentNodeID: dirAID,
		EventMeta: &client.FSEventMeta{
			SrcName:         "f1",
			DstParentNodeID: dirBID,
			DstName:         "f2",
			ReplacedNodeID:  f2ID,
		},
	})
	renEvs := collect(6)
	var sawSrcEntry, sawDstEntry, sawReplaced, sawSrcAttr bool
	for _, ev := range renEvs {
		switch {
		case ev.Kind == inofs.EventEntryChanged && ev.ParentIno == dirA.Ino && ev.Name == "f1":
			sawSrcEntry = true
		case ev.Kind == inofs.EventEntryChanged && ev.ParentIno == dirB.Ino && ev.Name == "f2":
			sawDstEntry = true
		case ev.Kind == inofs.EventInodeRemoved && ev.Ino == f2.Ino:
			sawReplaced = true
		case ev.Kind == inofs.EventAttrChanged && ev.Ino == f1.Ino:
			sawSrcAttr = true
		}
	}
	if !sawSrcEntry || !sawDstEntry || !sawReplaced || !sawSrcAttr {
		t.Fatalf("incomplete rename invalidation events: %+v", renEvs)
	}

	// 4. Legacy path-only event (no node_id/parent_node_id) -> graceful EventResetAll{KernelInvalidate: false}.
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:   4,
		Op:    "write",
		Path:  "/legacy/file.txt",
		Actor: "other-mount",
	})
	legacyEv := collect(1)[0]
	if legacyEv.Kind != inofs.EventResetAll || legacyEv.KernelInvalidate {
		t.Fatalf("expected legacy fallback EventResetAll{KernelInvalidate:false}, got %+v", legacyEv)
	}

	// 5. retention_gap ResetEvent -> EventResetAll{KernelInvalidate: true}.
	srv.pushSSE("reset", client.ResetEvent{
		Seq:    5,
		Reason: "retention_gap",
	})
	gapEv := collect(1)[0]
	if gapEv.Kind != inofs.EventResetAll || !gapEv.KernelInvalidate {
		t.Fatalf("expected retention_gap EventResetAll{KernelInvalidate:true}, got %+v", gapEv)
	}
}

func TestNodeTableBoundedLRUAndRootPinning(t *testing.T) {
	nt := newNodeTable(3, 1000, 1000)
	nt.pinRoot("root", client.V2MetaAttr{NodeID: "root", Kind: client.V2MetaKindDir})

	var inos []uint64
	for i := 0; i < 6; i++ {
		a := nt.intern(client.V2MetaAttr{
			NodeID: fmt.Sprintf("n_%d", i),
			Kind:   client.V2MetaKindFile,
		}, inofs.RootIno)
		if a.Ino >= (1 << 60) {
			t.Fatalf("inode %d collided with reserved special/temp range", a.Ino)
		}
		inos = append(inos, a.Ino)
	}
	if _, ok := nt.nodeID(inofs.RootIno); !ok {
		t.Fatal("RootIno must never be evicted")
	}
	if nt.count() != 4 { // root + 3 LRU entries
		t.Fatalf("expected 4 entries (root + 3 LRU), got %d", nt.count())
	}
	// Earliest entries were evicted; latest 3 remain.
	if _, ok := nt.nodeID(inos[0]); ok {
		t.Fatalf("expected oldest inode %d to be evicted", inos[0])
	}
	if _, ok := nt.nodeID(inos[5]); !ok {
		t.Fatalf("expected newest inode %d to remain", inos[5])
	}
	nt.forgetIno(inos[5])
	if _, ok := nt.nodeID(inos[5]); ok {
		t.Fatalf("expected forgotten inode %d to be removed", inos[5])
	}
}
