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
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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
	omitHoleExtents          atomic.Bool
	ignoreCommitMtime        bool
	strictLegacyCommitDecode atomic.Bool
	strictCommit400Calls     atomic.Int32
	readPlanTTL              atomic.Int64
	allocWriteCalls   atomic.Int32
	refreshCalls      atomic.Int32
	putBlockCalls     atomic.Int32
	getRangeCalls     atomic.Int32
	fullBlockGetCalls atomic.Int32
	rangeGetCalls     atomic.Int32
	readPlanCalls     atomic.Int32
	readDirCalls      atomic.Int32
	getAttrCalls      atomic.Int32
	setAttrCalls      atomic.Int32
	inlineCommitCalls atomic.Int32
	extentCommitCalls atomic.Int32
	batchCreateCalls  atomic.Int32
	batchReadCalls    atomic.Int32
	copyRangeCalls    atomic.Int32

	hookMu                  sync.RWMutex
	onReadPlan              func(req client.V2MetaReadPlanRequest)
	beforeReadPlan          func(w http.ResponseWriter, req client.V2MetaReadPlanRequest) bool
	beforeGetAttr           func(w http.ResponseWriter, req client.V2MetaGetAttrRequest) bool
	onSetAttr               func(req client.V2MetaSetAttrRequest)
	afterSetAttr            func(w http.ResponseWriter, req client.V2MetaSetAttrRequest) bool
	onBatchCreate           func(req client.V2MetaBatchCreateRequest)
	onS3Get                 func(key string, r *http.Request)
	beforeS3Put             func(w http.ResponseWriter, key string) bool
	onCopyRange             func(w http.ResponseWriter, req client.V2MetaCopyRangeRequest) bool
	onAllocWrite            func(req client.V2MetaAllocWriteRequest)
	beforeAllocWrite        func(w http.ResponseWriter, req client.V2MetaAllocWriteRequest) bool
	beforeAllocWriteRefresh func(w http.ResponseWriter, req client.V2MetaAllocWriteRefreshRequest) bool
	onCommitWrite           func(req client.V2MetaCommitWriteRequest)
	beforeCommitWrite       func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool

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
			CommitWriteMtime:     true,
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
		m.hookMu.RLock()
		beforePut := m.beforeS3Put
		m.hookMu.RUnlock()
		if beforePut != nil && beforePut(w, key) {
			return
		}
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
	m.getAttrCalls.Add(1)
	var req client.V2MetaGetAttrRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.hookMu.RLock()
	before := m.beforeGetAttr
	m.hookMu.RUnlock()
	if before != nil && before(w, req) {
		return
	}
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
	m.setAttrCalls.Add(1)
	var req client.V2MetaSetAttrRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.hookMu.RLock()
	hook := m.onSetAttr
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
	m.hookMu.RLock()
	afterHook := m.afterSetAttr
	m.hookMu.RUnlock()
	if afterHook != nil && afterHook(w, req) {
		return
	}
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
	before := m.beforeReadPlan
	hook := m.onReadPlan
	m.hookMu.RUnlock()
	if before != nil && before(w, req) {
		return
	}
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
	m.hookMu.RLock()
	hook := m.onBatchCreate
	m.hookMu.RUnlock()
	if hook != nil {
		hook(req)
	}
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
		if !it.Exclusive && it.InitialInlineDataBase64 != "" {
			results[i] = client.V2MetaBatchCreateResult{
				Error: &client.V2MetaErrorResponse{Code: client.V2MetaErrCodeInvalidArgument, Errno: 22, Message: "initial inline data requires exclusive create"},
			}
			continue
		}
		if existingID, exists := parent.children[it.Name]; exists {
			if it.Exclusive {
				results[i] = client.V2MetaBatchCreateResult{
					Error: &client.V2MetaErrorResponse{Code: client.V2MetaErrCodeAlreadyExists, Errno: 17, Message: "already exists"},
				}
				continue
			}
			a := m.attrLocked(m.nodes[existingID])
			results[i] = client.V2MetaBatchCreateResult{Attr: &a}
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
	m.hookMu.RLock()
	hook := m.onAllocWrite
	before := m.beforeAllocWrite
	m.hookMu.RUnlock()
	if hook != nil {
		hook(req)
	}
	if before != nil && before(w, req) {
		return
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
	if req.NewSize < 0 {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "negative new_size")
		return
	}
	if m.caps.MaxCommitWrites > 0 && len(req.Blocks) > m.caps.MaxCommitWrites {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "too many dirty blocks")
		return
	}
	// Mirror real server V2MetaAllocWrite + prepareExtentPatchBlocks invariants.
	seenOff := make(map[uint64]struct{}, len(req.Blocks))
	distinctSizes := make(map[string]int64, len(req.Blocks))
	for i, blk := range req.Blocks {
		if blk.Size < 1 || blk.Size > m.caps.MaxBlockSize {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("block[%d] size %d out of range [1,%d]", i, blk.Size, m.caps.MaxBlockSize))
			return
		}
		if int64(blk.Off)+blk.Size > m.caps.ChunkWindowSize {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("block[%d] off+size exceeds chunk window", i))
			return
		}
		startOff := int64(blk.Chunk)*m.caps.ChunkWindowSize + int64(blk.Off)
		if startOff+blk.Size > req.NewSize {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("block[%d] writes beyond new_size (%d > %d)", i, startOff+blk.Size, req.NewSize))
			return
		}
		keyOff := uint64(blk.Chunk)<<32 | uint64(blk.Off)
		if _, dup := seenOff[keyOff]; dup {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("block[%d] duplicate (chunk=%d, off=%d)", i, blk.Chunk, blk.Off))
			return
		}
		seenOff[keyOff] = struct{}{}
		if prev, exists := distinctSizes[blk.SHA256]; exists && prev != blk.Size {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("block[%d] conflicting size for sha256", i))
			return
		}
		distinctSizes[blk.SHA256] = blk.Size
	}
	var distinctTotal int64
	for _, sz := range distinctSizes {
		distinctTotal += sz
	}
	if distinctTotal > req.NewSize {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("distinct block budget %d > new_size %d", distinctTotal, req.NewSize))
		return
	}

	uploadID := m.nextNodeIDLocked("up")
	sess := &mockUploadSession{
		uploadID: uploadID,
		nodeID:   req.NodeID,
		rev:      req.ExpectedRevision,
		newSize:  req.NewSize,
		blocks:   make(map[string]int64, len(distinctSizes)),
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
	m.hookMu.RLock()
	before := m.beforeAllocWriteRefresh
	m.hookMu.RUnlock()
	if before != nil && before(w, req) {
		return
	}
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
	rawBody, _ := io.ReadAll(r.Body)
	if m.strictLegacyCommitDecode.Load() {
		// Mirror pre-#665 tidbcloud/fs decodeV2Meta (DisallowUnknownFields without MtimeMs).
		type legacyCommitWriteReq struct {
			View             client.V2MetaView    `json:"view,omitempty"`
			NodeID           string               `json:"node_id"`
			Mode             string               `json:"mode"`
			ExpectedRevision int64                `json:"expected_revision"`
			InlineOffset     int64                `json:"inline_offset,omitempty"`
			InlineDataBase64 string               `json:"inline_data_base64,omitempty"`
			UploadID         string               `json:"upload_id,omitempty"`
			NewSize          int64                `json:"new_size,omitempty"`
			Slices           []client.V2MetaSlice `json:"slices,omitempty"`
		}
		var legacy legacyCommitWriteReq
		dec := json.NewDecoder(bytes.NewReader(rawBody))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&legacy); err != nil {
			m.strictCommit400Calls.Add(1)
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "invalid argument")
			return
		}
	}
	var req client.V2MetaCommitWriteRequest
	_ = json.Unmarshal(rawBody, &req)
	m.hookMu.RLock()
	hook := m.onCommitWrite
	before := m.beforeCommitWrite
	m.hookMu.RUnlock()
	if hook != nil {
		hook(req)
	}
	if before != nil && before(w, req) {
		return
	}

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

	if req.MtimeMs != nil && *req.MtimeMs < 0 {
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "negative mtime_ms")
		return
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
		if m.caps.MaxCommitWrites > 0 && len(req.Slices) > m.caps.MaxCommitWrites {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "too many commit slices")
			return
		}
		sess, sessOK := m.uploads[req.UploadID]
		if !sessOK || sess.nodeID != req.NodeID {
			writeV2Err(w, http.StatusGone, client.V2MetaErrCodeUploadExpired, 116, "unknown upload_id")
			return
		}
		if req.NewSize != sess.newSize {
			writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "new_size mismatch with alloc-write")
			return
		}
		for i, sl := range req.Slices {
			if sl.Len == 0 || sl.BlockSize <= 0 || sl.BlockSize > m.caps.MaxBlockSize || int64(sl.BOff)+int64(sl.Len) > sl.BlockSize {
				writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("slice[%d] invalid block bounds", i))
				return
			}
			if int64(sl.Off)+int64(sl.Len) > m.caps.ChunkWindowSize ||
				int64(sl.Chunk)*m.caps.ChunkWindowSize+int64(sl.Off)+int64(sl.Len) > req.NewSize {
				writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("slice[%d] exceeds chunk or new_size", i))
				return
			}
			sha := strings.TrimPrefix(sl.BlockKey, "x/")
			authSize, authorized := sess.blocks[sha]
			if !authorized || authSize != sl.BlockSize {
				writeV2Err(w, http.StatusForbidden, client.V2MetaErrCodeAccessDenied, 13, fmt.Sprintf("slice[%d] unauthorized block %s", i, sl.BlockKey))
				return
			}
			blkData, exists := m.objects[sl.BlockKey]
			if !exists {
				writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "missing block "+sl.BlockKey)
				return
			}
			if int64(len(blkData)) != sl.BlockSize {
				writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, fmt.Sprintf("slice[%d] object length %d != block_size %d", i, len(blkData), sl.BlockSize))
				return
			}
		}

		m.extentCommitCalls.Add(1)
		if len(n.extents) == 0 && len(n.data) > 0 {
			sum := sha256.Sum256(n.data)
			bk := "x/" + hex.EncodeToString(sum[:])
			m.objects[bk] = append([]byte(nil), n.data...)
			n.extents = []mockExtentSpan{{fileOff: 0, length: int64(len(n.data)), blockKey: bk}}
		}
		extents := clipExtentSpans(n.extents, req.NewSize)
		useVirtual := n.virtualSize > 0 || req.NewSize > 8<<20
		var buf []byte
		if !useVirtual {
			buf = make([]byte, req.NewSize)
			copy(buf, n.data)
		}
		for _, sl := range req.Slices {
			blkData := m.objects[sl.BlockKey]
			fileOff := int64(sl.Chunk)*m.caps.ChunkWindowSize + int64(sl.Off)
			if !useVirtual {
				copy(buf[fileOff:], blkData[sl.BOff:sl.BOff+sl.Len])
			}
			extents = overlayExtentSpan(extents, mockExtentSpan{
				fileOff:  fileOff,
				length:   int64(sl.Len),
				blockKey: sl.BlockKey,
				objOff:   int64(sl.BOff),
			})
		}
		n.storageType = "extent"
		n.contentLayout = "extent"
		if useVirtual {
			n.virtualSize = req.NewSize
			n.data = nil
		} else {
			n.virtualSize = 0
			n.data = buf
		}
		n.extents = clipExtentSpans(extents, req.NewSize)
		n.revision++
	default:
		writeV2Err(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "unknown commit mode")
		return
	}

	if req.MtimeMs != nil && !m.ignoreCommitMtime {
		n.mtimeMs = *req.MtimeMs
	} else {
		n.mtimeMs = time.Now().UnixMilli()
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

	// Rename file with RenameNoReplace conflict, RenameExchange -> ErrInvalid, then overwrite.
	if err := rfs.Rename(ctx, dirAttr.Ino, "alpha.txt", dirAttr.Ino, "alpha-link.txt", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("RenameNoReplace expected ErrExist, got %v", err)
	}
	if err := rfs.Rename(ctx, dirAttr.Ino, "alpha.txt", dirAttr.Ino, "alpha-link.txt", inofs.RenameExchange); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("RenameExchange expected ErrInvalid, got %v", err)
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
	dirBNodeID, _ := rootFS.ResolveNodeID(dirB.Ino)
	subRootNodeID, ok := subFS.ResolveNodeID(inofs.RootIno)
	if !ok || subRootNodeID != dirBNodeID {
		t.Fatalf("expected RootIno to map to %q, got %q (ok=%v)", dirBNodeID, subRootNodeID, ok)
	}

	child, err := subFS.Lookup(ctx, inofs.RootIno, "hello.txt")
	if err != nil {
		t.Fatalf("subtree Lookup: %v", err)
	}
	origID, _ := rootFS.ResolveNodeID(fAttr.Ino)
	subID, _ := subFS.ResolveNodeID(child.Ino)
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

	dirAID, _ := rfs.ResolveNodeID(dirA.Ino)
	dirBID, _ := rfs.ResolveNodeID(dirB.Ino)
	f1ID, _ := rfs.ResolveNodeID(f1.Ino)
	f2ID, _ := rfs.ResolveNodeID(f2.Ino)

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

	// 5. retention_gap and seq_too_old ResetEvents -> EventResetAll{KernelInvalidate: true}.
	srv.pushSSE("reset", client.ResetEvent{
		Seq:    5,
		Reason: "retention_gap",
	})
	gapEv := collect(1)[0]
	if gapEv.Kind != inofs.EventResetAll || !gapEv.KernelInvalidate {
		t.Fatalf("expected retention_gap EventResetAll{KernelInvalidate:true}, got %+v", gapEv)
	}

	srv.pushSSE("reset", client.ResetEvent{
		Seq:          6,
		Reason:       "seq_too_old",
		NodeID:       f1ID,
		ParentNodeID: dirAID,
	})
	seqOldEv := collect(1)[0]
	if seqOldEv.Kind != inofs.EventResetAll || !seqOldEv.KernelInvalidate {
		t.Fatalf("expected seq_too_old EventResetAll{KernelInvalidate:true}, got %+v", seqOldEv)
	}

	// 6. setmeta and setattr emit EventDataChanged (covers truncate/size change), while chmod emits EventAttrChanged.
	for i, op := range []string{"setmeta", "setattr"} {
		srv.pushSSE("file_changed", client.ChangeEvent{
			Seq:          uint64(7 + i),
			Op:           op,
			Actor:        "other-mount",
			NodeID:       f1ID,
			ParentNodeID: dirAID,
			EventMeta:    &client.FSEventMeta{SrcName: "f1"},
		})
		smEvs := collect(2)
		if smEvs[0].Kind != inofs.EventDataChanged || smEvs[0].Ino != f1.Ino || !smEvs[0].KernelInvalidate {
			t.Fatalf("op=%s: expected EventDataChanged on f1 ino %d, got %+v", op, f1.Ino, smEvs[0])
		}
		if smEvs[1].Kind != inofs.EventEntryChanged || smEvs[1].ParentIno != dirA.Ino || smEvs[1].Name != "f1" {
			t.Fatalf("op=%s: expected EventEntryChanged on dirA/f1, got %+v", op, smEvs[1])
		}
	}

	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          9,
		Op:           "chmod",
		Actor:        "other-mount",
		NodeID:       f1ID,
		ParentNodeID: dirAID,
	})
	chmodEv := collect(1)[0]
	if chmodEv.Kind != inofs.EventAttrChanged || chmodEv.Ino != f1.Ino || !chmodEv.KernelInvalidate {
		t.Fatalf("expected chmod EventAttrChanged on f1 ino %d, got %+v", f1.Ino, chmodEv)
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
		if a.Ino > inofs.RemoteInoMax {
			t.Fatalf("inode %d exceeded RemoteInoMax (%d)", a.Ino, inofs.RemoteInoMax)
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

	// Verify allocator wraps at RemoteInoMax without colliding with GitInoBase.
	nt.nextIno = inofs.RemoteInoMax
	atMax := nt.intern(client.V2MetaAttr{NodeID: "n_max", Kind: client.V2MetaKindFile}, inofs.RootIno)
	if atMax.Ino != inofs.RemoteInoMax {
		t.Fatalf("expected inode %d at upper bound, got %d", inofs.RemoteInoMax, atMax.Ino)
	}
	wrapped := nt.intern(client.V2MetaAttr{NodeID: "n_wrap", Kind: client.V2MetaKindFile}, inofs.RootIno)
	if wrapped.Ino < inofs.RemoteInoMin || wrapped.Ino > inofs.RemoteInoMax {
		t.Fatalf("wrapped inode %d out of [%d, %d]", wrapped.Ino, inofs.RemoteInoMin, inofs.RemoteInoMax)
	}
}

func TestRemoteExplicitZeroModePreservedAcrossOps(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

	// Create file with mode 0000 -> must stay 0000 across Create, GetAttr, Lookup, ReadDir.
	fAttr, f, err := rfs.Create(ctx, inofs.RootIno, "zero.bin", 0, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create mode 0: %v", err)
	}
	_ = f.Release(ctx)
	if fAttr.Mode != 0 {
		t.Fatalf("create mode = %#o, want 0", fAttr.Mode)
	}
	if st, err := rfs.GetAttr(ctx, fAttr.Ino); err != nil || st.Mode != 0 {
		t.Fatalf("getattr zero file: attr=%+v err=%v", st, err)
	}
	if lk, err := rfs.Lookup(ctx, inofs.RootIno, "zero.bin"); err != nil || lk.Mode != 0 {
		t.Fatalf("lookup zero file: attr=%+v err=%v", lk, err)
	}

	// Mkdir with mode 0000 -> must stay 0000.
	dAttr, err := rfs.Mkdir(ctx, inofs.RootIno, "zerodir", 0)
	if err != nil || dAttr.Mode != 0 {
		t.Fatalf("mkdir mode 0: attr=%+v err=%v", dAttr, err)
	}

	// BatchCreate with mode 0000 -> must stay 0000.
	bres, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{
		{ParentIno: inofs.RootIno, Name: "batch-zero", Kind: inofs.KindRegular, Mode: 0, Exclusive: true},
	})
	if err != nil || len(bres) != 1 || bres[0].Err != nil || bres[0].Attr.Mode != 0 {
		t.Fatalf("batchcreate mode 0: res=%+v err=%v", bres, err)
	}

	// SetAttr to non-zero clears zero-mode tracking; SetAttr back to 0 restores it.
	m600 := uint32(0o600)
	if st, err := rfs.SetAttr(ctx, fAttr.Ino, inofs.SetAttrRequest{Mode: &m600}); err != nil || st.Mode != 0o600 {
		t.Fatalf("chmod 0600: attr=%+v err=%v", st, err)
	}
	m0 := uint32(0)
	if st, err := rfs.SetAttr(ctx, fAttr.Ino, inofs.SetAttrRequest{Mode: &m0}); err != nil || st.Mode != 0 {
		t.Fatalf("chmod 0000: attr=%+v err=%v", st, err)
	}
	if st, err := rfs.GetAttr(ctx, fAttr.Ino); err != nil || st.Mode != 0 {
		t.Fatalf("getattr after chmod 0000: attr=%+v err=%v", st, err)
	}
}

/* Packed Extent Blocks and Slice Batching Tests */

func TestRemotePackedExtentRandomSmallWritesSinglePut(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.MaxBlockSize = 4 << 20
	srv.caps.ChunkWindowSize = 64 << 20
	srv.caps.MaxCommitWrites = 10000
	srv.readPlanLimit = 1024
	srv.mu.Unlock()

	var (
		allocMu     sync.Mutex
		allocBlocks []client.V2MetaDirtyBlock
		commitSlice []client.V2MetaSlice
	)
	srv.hookMu.Lock()
	srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
		allocMu.Lock()
		allocBlocks = append([]client.V2MetaDirtyBlock(nil), req.Blocks...)
		allocMu.Unlock()
	}
	srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
		if req.Mode == client.V2MetaCommitPatchExtent {
			allocMu.Lock()
			commitSlice = append([]client.V2MetaSlice(nil), req.Slices...)
			allocMu.Unlock()
		}
	}
	srv.hookMu.Unlock()

	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive:           true,
		UploadConcurrency:   8,
		BlockCacheDir:       t.TempDir(),
		BlockCacheFreeRatio: -1,
	})

	attr, fh, err := rfs.Create(ctx, inofs.RootIno, "rand4k.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	_ = fh.Release(ctx)

	// 500 non-contiguous 4 KiB writes spaced 12 KiB apart (total payload = 2000 KiB <= 4 MiB).
	const (
		numWrites = 500
		writeSize = 4096
		stride    = 12 * 1024
	)
	segs := make([]inofs.WriteSegment, numWrites)
	for i := range numWrites {
		data := make([]byte, writeSize)
		for j := range data {
			data[j] = byte((i*37 + j*13 + 7) & 0xff)
		}
		segs[i] = inofs.WriteSegment{
			Offset: int64(i) * stride,
			Data:   data,
		}
	}

	committed, err := rfs.WriteSegments(ctx, attr.Ino, segs, nil)
	if err != nil {
		t.Fatalf("WriteSegments 500 random 4KiB writes: %v", err)
	}
	wantSize := int64(numWrites-1)*stride + writeSize
	if committed.Size != wantSize {
		t.Fatalf("committed size = %d, want %d", committed.Size, wantSize)
	}

	// All 500 random 4 KiB segments must pack into 1 single alloc-write block and 1 single S3 PUT.
	if got := srv.allocWriteCalls.Load(); got != 1 {
		t.Fatalf("alloc-write RPCs = %d, want 1", got)
	}
	if got := srv.putBlockCalls.Load(); got != 1 {
		t.Fatalf("S3 PUT count = %d, want 1", got)
	}
	if got := srv.extentCommitCalls.Load(); got != 1 {
		t.Fatalf("commit-write RPCs = %d, want 1", got)
	}

	allocMu.Lock()
	if len(allocBlocks) != 1 || allocBlocks[0].Size != numWrites*writeSize {
		allocMu.Unlock()
		t.Fatalf("alloc-write blocks = %+v, want 1 packed block of %d bytes", allocBlocks, numWrites*writeSize)
	}
	if len(commitSlice) != numWrites {
		allocMu.Unlock()
		t.Fatalf("commit slices = %d, want %d", len(commitSlice), numWrites)
	}
	sharedKey := commitSlice[0].BlockKey
	for i, sl := range commitSlice {
		if sl.BlockKey != sharedKey {
			allocMu.Unlock()
			t.Fatalf("slice[%d] BlockKey = %s, want shared %s", i, sl.BlockKey, sharedKey)
		}
		if sl.BOff != uint32(i*writeSize) || sl.Len != writeSize {
			allocMu.Unlock()
			t.Fatalf("slice[%d] BOff=%d Len=%d, want BOff=%d Len=%d", i, sl.BOff, sl.Len, i*writeSize, writeSize)
		}
	}
	allocMu.Unlock()

	// Read back every written 4 KiB segment AND verify holes between them are zeroed.
	// Because uploadAllocatedBlocks warmed the packed block in blockCache, all reads
	// should hit blockCache with 0 S3 GETs.
	getsBefore := srv.getRangeCalls.Load()
	readBuf := make([]byte, stride)
	zeroHole := make([]byte, stride-writeSize)
	for i := range numWrites {
		off := int64(i) * stride
		wantLen := stride
		if i == numWrites-1 {
			wantLen = writeSize
		}
		n, rerr := rfs.ReadAt(ctx, attr.Ino, off, readBuf[:wantLen])
		if rerr != nil || n != wantLen {
			t.Fatalf("ReadAt[%d] at %d: n=%d err=%v", i, off, n, rerr)
		}
		if !bytes.Equal(readBuf[:writeSize], segs[i].Data) {
			t.Fatalf("ReadAt[%d] data mismatch at offset %d", i, off)
		}
		if wantLen > writeSize && !bytes.Equal(readBuf[writeSize:wantLen], zeroHole) {
			t.Fatalf("ReadAt[%d] hole after offset %d was not zeroed", i, off)
		}
	}
	if delta := srv.getRangeCalls.Load() - getsBefore; delta != 0 {
		t.Fatalf("expected 0 S3 GETs from warmed packed blockCache, got %d", delta)
	}

	// Also verify cold read path (no blockCache) reads packed BOff ranges cleanly from S3.
	rfsCold := newTestRemoteFS(t, srv, Config{Exclusive: true})
	coldAttr, err := rfsCold.Lookup(ctx, inofs.RootIno, "rand4k.bin")
	if err != nil {
		t.Fatalf("cold Lookup: %v", err)
	}
	for _, idx := range []int{0, 1, 123, 333, numWrites - 1} {
		got := make([]byte, writeSize)
		n, rerr := rfsCold.ReadAt(ctx, coldAttr.Ino, segs[idx].Offset, got)
		if rerr != nil || n != writeSize || !bytes.Equal(got, segs[idx].Data) {
			t.Fatalf("cold ReadAt[%d] mismatch: n=%d err=%v", idx, n, rerr)
		}
	}
}

func TestRemotePackedExtentMixedLargeSmallAcrossChunkBoundaries(t *testing.T) {
	ctx := context.Background()

	// Part 1: Real production geometry (4 MiB max block, 64 MiB chunk window) with
	// mixed full 4 MiB writes and small random writes straddling the 64 MiB chunk boundary.
	t.Run("64MiB_chunk_boundary_mixed_large_and_small", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.mu.Lock()
		srv.caps.MaxBlockSize = 4 << 20
		srv.caps.ChunkWindowSize = 64 << 20
		srv.caps.MaxCommitWrites = 10000
		srv.readPlanLimit = 512
		srv.mu.Unlock()

		var allocReqs []client.V2MetaAllocWriteRequest
		srv.hookMu.Lock()
		srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
			allocReqs = append(allocReqs, req)
		}
		srv.hookMu.Unlock()

		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true, UploadConcurrency: 4})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "mixed64m.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		const (
			mib4  = 4 << 20
			mib64 = 64 << 20
		)
		fullBlock1 := bytes.Repeat([]byte("L"), mib4)
		fullBlock2 := bytes.Repeat([]byte("M"), mib4)
		straddle64M := make([]byte, 16*1024)
		for i := range straddle64M {
			straddle64M[i] = byte((i*17 + 3) & 0xff)
		}

		// Disjoint segments: 4 MiB at 0, small random writes in chunk 0, a 16 KiB write
		// straddling the 64 MiB chunk boundary, a 4 MiB block in chunk 1, and small writes in chunk 1.
		segs := []inofs.WriteSegment{
			{Offset: 0, Data: fullBlock1},
			{Offset: 10 << 20, Data: bytes.Repeat([]byte("a"), 8192)},
			{Offset: 20 << 20, Data: bytes.Repeat([]byte("b"), 12288)},
			{Offset: mib64 - 8192, Data: straddle64M},
			{Offset: mib64 + mib4, Data: fullBlock2},
			{Offset: mib64 + 12<<20, Data: bytes.Repeat([]byte("c"), 4096)},
			{Offset: mib64 + 24<<20, Data: bytes.Repeat([]byte("d"), 4096)},
		}

		committed, err := rfs.WriteSegments(ctx, attr.Ino, segs, nil)
		if err != nil {
			t.Fatalf("WriteSegments mixed 64 MiB: %v", err)
		}
		wantSize := int64(mib64 + 24<<20 + 4096)
		if committed.Size != wantSize {
			t.Fatalf("size = %d, want %d", committed.Size, wantSize)
		}

		// Verify gap-free virtual cursor across alloc-write blocks.
		if len(allocReqs) != 1 {
			t.Fatalf("allocWrite calls = %d, want 1", len(allocReqs))
		}
		var vPos int64
		for i, blk := range allocReqs[0].Blocks {
			gotStart := int64(blk.Chunk)*mib64 + int64(blk.Off)
			if gotStart != vPos {
				t.Fatalf("block[%d] virtual start = %d, want gap-free %d", i, gotStart, vPos)
			}
			vPos += blk.Size
		}
		var wantTotal int64
		for _, s := range segs {
			wantTotal += int64(len(s.Data))
		}
		if vPos != wantTotal {
			t.Fatalf("total packed bytes = %d, want %d", vPos, wantTotal)
		}
		// 2 full 4 MiB blocks + 2 packed small blocks (chunk0 smalls flushed before fullBlock2, plus chunk1 smalls) = 4 blocks (down from 8 pieces).
		if len(allocReqs[0].Blocks) >= 8 {
			t.Fatalf("expected packing to coalesce small writes, got %d blocks", len(allocReqs[0].Blocks))
		}

		// Read back every written segment (including the straddling 64 MiB write) and verify exact bytes.
		for i, seg := range segs {
			got := make([]byte, len(seg.Data))
			n, rerr := rfs.ReadAt(ctx, attr.Ino, seg.Offset, got)
			if rerr != nil || n != len(seg.Data) || !bytes.Equal(got, seg.Data) {
				t.Fatalf("ReadAt seg[%d] at %d: n=%d err=%v mismatch", i, seg.Offset, n, rerr)
			}
		}
	})

	// Part 2: Small geometry (MaxBlockSize=32, ChunkWindowSize=64) stressing virtual chunk
	// boundary splits, flush-before-split, and exact-size fills where totalBytes == newSize.
	t.Run("virtual_chunk_boundary_splits_zero_gaps", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.mu.Lock()
		srv.caps.MaxBlockSize = 32
		srv.caps.ChunkWindowSize = 64
		srv.caps.MaxCommitWrites = 1000
		srv.readPlanLimit = 64
		srv.mu.Unlock()

		var allocReqs []client.V2MetaAllocWriteRequest
		srv.hookMu.Lock()
		srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
			allocReqs = append(allocReqs, req)
		}
		srv.hookMu.Unlock()

		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "vsplit.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// Craft disjoint segments whose packed cumulative length repeatedly crosses 64-byte
		// virtual chunk boundaries mid-piece and triggers both curBuf flush-before-split
		// (need > remInBlock && need <= remInChunk; and remInBlock < remInChunk < need)
		// and exact boundary splits (need > remInChunk && remInBlock >= remInChunk).
		lengths := []int{20, 25, 10, 15, 29, 7, 25, 30, 18, 22, 11, 27, 13}
		segs := make([]inofs.WriteSegment, len(lengths))
		var off int64
		var expected []byte
		for i, l := range lengths {
			data := make([]byte, l)
			for j := range data {
				data[j] = byte((i*29 + j*7 + 1) & 0xff)
			}
			// Leave small 1-byte holes between some segments and pack tightly on others.
			segs[i] = inofs.WriteSegment{Offset: off, Data: data}
			expected = append(expected, data...)
			off += int64(l)
			if i%2 == 0 {
				expected = append(expected, 0)
				off++
			}
		}

		// Also test exact zero-hole tight fill (totalBytes == newSize) where ANY virtual gap
		// would immediately fail server's startOff+Size <= NewSize check!
		tightSize := int64(len(expected))
		if _, err := rfs.WriteSegments(ctx, attr.Ino, segs, &tightSize); err != nil {
			t.Fatalf("WriteSegments virtual chunk splits: %v", err)
		}
		got := make([]byte, len(expected))
		n, err := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if err != nil || n != len(expected) || !bytes.Equal(got, expected) {
			t.Fatalf("ReadAt vsplit mismatch: n=%d err=%v", n, err)
		}

		// Verify strictly zero gaps in every alloc-write request.
		for rIdx, req := range allocReqs {
			var vPos int64
			for bIdx, blk := range req.Blocks {
				start := int64(blk.Chunk)*64 + int64(blk.Off)
				if start != vPos {
					t.Fatalf("req[%d].block[%d] start=%d want %d (gap detected)", rIdx, bIdx, start, vPos)
				}
				vPos += blk.Size
			}
		}
	})
}

func TestRemoteExtentSliceBatchingGrowAndShrink(t *testing.T) {
	ctx := context.Background()

	// 1. Exceed default maxExtentSlicesPerCommit (2048): 2,500 disjoint small segments
	// must split into 2 sequential commits and preserve final grown expectedSize.
	t.Run("over_2048_slices_grow", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.mu.Lock()
		srv.caps.MaxBlockSize = 4 << 20
		srv.caps.ChunkWindowSize = 64 << 20
		srv.caps.MaxCommitWrites = 10000
		srv.readPlanLimit = 4096
		srv.mu.Unlock()

		var (
			mu          sync.Mutex
			commitSizes []int64
			sliceCounts []int
		)
		srv.hookMu.Lock()
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			if req.Mode == client.V2MetaCommitPatchExtent {
				mu.Lock()
				commitSizes = append(commitSizes, req.NewSize)
				sliceCounts = append(sliceCounts, len(req.Slices))
				mu.Unlock()
			}
		}
		srv.hookMu.Unlock()

		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true, UploadConcurrency: 4})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "batched-grow.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		const (
			numSegs = 2500
			segLen  = 256
			stride  = 512
		)
		segs := make([]inofs.WriteSegment, numSegs)
		for i := range numSegs {
			d := make([]byte, segLen)
			for j := range d {
				d[j] = byte((i*19 + j*5 + 11) & 0xff)
			}
			segs[i] = inofs.WriteSegment{Offset: int64(i) * stride, Data: d}
		}
		// Request trailing zero-filled grow beyond maxEnd.
		wantSize := int64(numSegs)*stride + 4096
		committed, err := rfs.WriteSegments(ctx, attr.Ino, segs, &wantSize)
		if err != nil {
			t.Fatalf("WriteSegments 2500 segments: %v", err)
		}
		if committed.Size != wantSize {
			t.Fatalf("final size = %d, want %d", committed.Size, wantSize)
		}
		if commits := srv.extentCommitCalls.Load(); commits != 2 {
			t.Fatalf("extent commits = %d, want 2 (2048 + 452)", commits)
		}
		// Each batch packs all its 256-byte slices into 1 single S3 block (2 total PUTs instead of 2500!).
		if puts := srv.putBlockCalls.Load(); puts != 2 {
			t.Fatalf("S3 PUTs = %d, want 2 (1 per batch)", puts)
		}

		mu.Lock()
		if len(sliceCounts) != 2 || sliceCounts[0] > maxExtentSlicesPerCommit || sliceCounts[1] > maxExtentSlicesPerCommit {
			mu.Unlock()
			t.Fatalf("sliceCounts = %v, want 2 batches each <= %d", sliceCounts, maxExtentSlicesPerCommit)
		}
		if commitSizes[0] >= wantSize || commitSizes[1] != wantSize {
			mu.Unlock()
			t.Fatalf("commitSizes = %v, want intermediate < %d and final == %d", commitSizes, wantSize, wantSize)
		}
		mu.Unlock()

		// Spot-check segments from batch 0, batch 1, and trailing zero-filled region.
		for _, idx := range []int{0, 1024, 2047, 2048, numSegs - 1} {
			buf := make([]byte, segLen)
			n, rerr := rfs.ReadAt(ctx, attr.Ino, segs[idx].Offset, buf)
			if rerr != nil || n != segLen || !bytes.Equal(buf, segs[idx].Data) {
				t.Fatalf("ReadAt seg[%d]: n=%d err=%v mismatch", idx, n, rerr)
			}
		}
		tail := make([]byte, 4096)
		n, err := rfs.ReadAt(ctx, attr.Ino, wantSize-4096, tail)
		if err != nil || n != 4096 || !bytes.Equal(tail, make([]byte, 4096)) {
			t.Fatalf("trailing grow zero check failed: n=%d err=%v", n, err)
		}
	})

	// 2. Multi-batch commit with shrink on an existing larger file AND small MaxCommitWrites
	// where virtual chunk boundary splits happen right next to the slice limit:
	// intermediate batches must NEVER truncate early, preserving untouched existing bytes
	// inside [0, expectedSize) while applying the shrink cleanly on the final batch.
	t.Run("batched_shrink_and_boundary_cap", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.mu.Lock()
		srv.caps.MaxBlockSize = 32
		srv.caps.ChunkWindowSize = 64
		srv.caps.MaxCommitWrites = 12
		srv.readPlanLimit = 256
		srv.mu.Unlock()

		var (
			mu          sync.Mutex
			commitSizes []int64
			sliceCounts []int
		)
		srv.hookMu.Lock()
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			if req.Mode == client.V2MetaCommitPatchExtent {
				mu.Lock()
				commitSizes = append(commitSizes, req.NewSize)
				sliceCounts = append(sliceCounts, len(req.Slices))
				mu.Unlock()
			}
		}
		srv.hookMu.Unlock()

		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "batched-shrink.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// Seed existing 1000-byte extent file filled with 'E'.
		orig := bytes.Repeat([]byte("E"), 1000)
		origSize := int64(len(orig))
		if _, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: orig}}, &origSize); err != nil {
			t.Fatalf("seed write: %v", err)
		}

		mu.Lock()
		commitSizes = nil
		sliceCounts = nil
		mu.Unlock()

		// Write 30 disjoint 7-byte segments across [0, 600) while shrinking file from 1000 -> 600.
		// With MaxCommitWrites=12 and ChunkWindowSize=64, 7-byte pieces cross 64-byte virtual
		// chunk boundaries mid-batch, exercising the slicesNeeded <= maxSlices guard.
		want := append([]byte(nil), orig[:600]...)
		segs := make([]inofs.WriteSegment, 30)
		for i := range 30 {
			off := int64(i * 19)
			d := []byte(fmt.Sprintf("P%02dxxxx", i))
			segs[i] = inofs.WriteSegment{Offset: off, Data: d}
			copy(want[off:], d)
		}
		shrinkSize := int64(600)
		committed, err := rfs.WriteSegments(ctx, attr.Ino, segs, &shrinkSize)
		if err != nil {
			t.Fatalf("WriteSegments batched shrink: %v", err)
		}
		if committed.Size != shrinkSize {
			t.Fatalf("final size = %d, want %d", committed.Size, shrinkSize)
		}

		mu.Lock()
		if len(commitSizes) < 3 {
			mu.Unlock()
			t.Fatalf("expected >= 3 batched commits with MaxCommitWrites=12, got %d (%v)", len(commitSizes), sliceCounts)
		}
		for i, c := range sliceCounts {
			if c > 12 {
				mu.Unlock()
				t.Fatalf("batch[%d] emitted %d slices > MaxCommitWrites (12)", i, c)
			}
		}
		// Intermediate batches must keep original size 1000 (never truncating early!);
		// only the final batch shrinks to 600.
		for i := 0; i < len(commitSizes)-1; i++ {
			if commitSizes[i] != 1000 {
				mu.Unlock()
				t.Fatalf("intermediate batch[%d] NewSize = %d, want 1000 (no early shrink)", i, commitSizes[i])
			}
		}
		if commitSizes[len(commitSizes)-1] != shrinkSize {
			mu.Unlock()
			t.Fatalf("final batch NewSize = %d, want %d", commitSizes[len(commitSizes)-1], shrinkSize)
		}
		mu.Unlock()

		got := make([]byte, 700)
		n, err := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if err != nil || n != int(shrinkSize) || !bytes.Equal(got[:n], want) {
			t.Fatalf("ReadAt after batched shrink mismatch: n=%d err=%v", n, err)
		}
	})
}

func TestRemotePackedExtentDedupAndFastPathZeroCopy(t *testing.T) {
	ctx := context.Background()

	// 1. Unit check of packExtentBatch zero-copy fast path:
	// - single piece -> original (chunk, off), BOff=0, exact backing array pointer (zero copy)
	// - all full-size blocks (and full blocks + 1 tail) -> original (chunk, off), BOff=0, zero copy
	t.Run("fast_path_zero_copy", func(t *testing.T) {
		const (
			maxBlock    int64 = 4096
			chunkWindow int64 = 65536
		)
		singleBuf := bytes.Repeat([]byte("S"), 123)
		singlePieces := splitExtentPieces([]inofs.WriteSegment{{Offset: chunkWindow + 500, Data: singleBuf}}, maxBlock, chunkWindow)
		blocks, refs, consumed := packExtentBatch(singlePieces, maxBlock, chunkWindow, maxExtentSlicesPerCommit)
		if consumed != 1 || len(blocks) != 1 || len(refs) != 1 {
			t.Fatalf("single piece: blocks=%d refs=%d consumed=%d", len(blocks), len(refs), consumed)
		}
		if blocks[0].chunk != 1 || blocks[0].off != 500 || refs[0].bOff != 0 {
			t.Fatalf("single piece coordinates: blk=(%d,%d) ref=%+v", blocks[0].chunk, blocks[0].off, refs[0])
		}
		if &blocks[0].data[0] != &singleBuf[0] {
			t.Fatalf("single piece fast path copied data unexpectedly")
		}

		// All full-size blocks across chunks.
		full0 := bytes.Repeat([]byte("0"), int(maxBlock))
		full1 := bytes.Repeat([]byte("1"), int(maxBlock))
		full2 := bytes.Repeat([]byte("2"), int(maxBlock))
		fullPieces := splitExtentPieces([]inofs.WriteSegment{
			{Offset: 0, Data: full0},
			{Offset: chunkWindow, Data: full1},
			{Offset: 2*chunkWindow + maxBlock, Data: full2},
		}, maxBlock, chunkWindow)
		fBlocks, fRefs, fConsumed := packExtentBatch(fullPieces, maxBlock, chunkWindow, maxExtentSlicesPerCommit)
		if fConsumed != 3 || len(fBlocks) != 3 || len(fRefs) != 3 {
			t.Fatalf("full blocks: blocks=%d refs=%d consumed=%d", len(fBlocks), len(fRefs), fConsumed)
		}
		wantPtrs := []*byte{&full0[0], &full1[0], &full2[0]}
		wantChunks := []uint32{0, 1, 2}
		wantOffs := []uint32{0, 0, uint32(maxBlock)}
		for i := range 3 {
			if fBlocks[i].chunk != wantChunks[i] || fBlocks[i].off != wantOffs[i] || fRefs[i].bOff != 0 {
				t.Fatalf("full block[%d] coords mismatch: blk=(%d,%d) ref=%+v", i, fBlocks[i].chunk, fBlocks[i].off, fRefs[i])
			}
			if &fBlocks[i].data[0] != wantPtrs[i] {
				t.Fatalf("full block[%d] fast path copied data unexpectedly", i)
			}
		}
	})

	// 2. Duplicate content dedup on packed blocks:
	// - Two identical packed blocks within a single commit upload only once.
	// - Rewriting the same packed segments skips all S3 PUTs via server SkipUpload.
	t.Run("packed_block_dedup", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.mu.Lock()
		srv.caps.MaxBlockSize = 32
		srv.caps.ChunkWindowSize = 128
		srv.caps.MaxCommitWrites = 1000
		srv.readPlanLimit = 64
		srv.mu.Unlock()

		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true, UploadConcurrency: 4})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "dedup-packed.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// 4 disjoint 16-byte segments: (A, B) packs into 32-byte block [A|B],
		// and (A, B) again packs into an IDENTICAL 32-byte block [A|B]!
		partA := bytes.Repeat([]byte("A"), 16)
		partB := bytes.Repeat([]byte("B"), 16)
		segs := []inofs.WriteSegment{
			{Offset: 0, Data: partA},
			{Offset: 40, Data: partB},
			{Offset: 100, Data: partA},
			{Offset: 200, Data: partB},
		}

		if _, err := rfs.WriteSegments(ctx, attr.Ino, segs, nil); err != nil {
			t.Fatalf("first packed dedup write: %v", err)
		}
		// 4 segments -> 2 packed 32-byte blocks with identical SHA256 -> only 1 S3 PUT!
		if puts := srv.putBlockCalls.Load(); puts != 1 {
			t.Fatalf("first write S3 PUTs = %d, want 1 (in-batch packed dedup)", puts)
		}

		// Rewriting the exact same segments must skip upload via server SkipUpload (0 new PUTs).
		if _, err := rfs.WriteSegments(ctx, attr.Ino, segs, nil); err != nil {
			t.Fatalf("second packed dedup write: %v", err)
		}
		if puts := srv.putBlockCalls.Load(); puts != 1 {
			t.Fatalf("second write S3 PUTs = %d, want 1 (0 new PUTs via SkipUpload)", puts)
		}

		for i, seg := range segs {
			got := make([]byte, len(seg.Data))
			n, rerr := rfs.ReadAt(ctx, attr.Ino, seg.Offset, got)
			if rerr != nil || n != len(seg.Data) || !bytes.Equal(got, seg.Data) {
				t.Fatalf("ReadAt dedup seg[%d]: n=%d err=%v mismatch", i, n, rerr)
			}
		}
	})
}

func TestRemoteBatchCreateNonExclusiveInlineAndExistingFallback(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: false})

	// Seed an already-existing file "existing.txt" on the server.
	existingAttr, fh, err := rfs.Create(ctx, inofs.RootIno, "existing.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("seed existing.txt: %v", err)
	}
	_ = fh.Release(ctx)
	if _, err := rfs.WriteAt(ctx, existingAttr.Ino, 0, []byte("old-content")); err != nil {
		t.Fatalf("seed write: %v", err)
	}

	// BatchCreate with:
	// 1. brand-new non-exclusive inline file (must succeed in 1 RTT without EINVAL),
	// 2. already-existing non-exclusive inline file (must fall back cleanly and overwrite),
	// 3. already-existing exclusive inline file (must return ErrExist).
	results, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{
		{ParentIno: inofs.RootIno, Name: "fresh.txt", Kind: inofs.KindRegular, Mode: 0o644, Exclusive: false, Data: []byte("fresh-1rtt")},
		{ParentIno: inofs.RootIno, Name: "existing.txt", Kind: inofs.KindRegular, Mode: 0o644, Exclusive: false, Data: []byte("overwritten")},
		{ParentIno: inofs.RootIno, Name: "existing.txt", Kind: inofs.KindRegular, Mode: 0o644, Exclusive: true, Data: []byte("must-fail")},
	})
	if err != nil {
		t.Fatalf("BatchCreate: %v", err)
	}
	if results[0].Err != nil || results[0].Attr.Size != 10 {
		t.Fatalf("fresh.txt result = %+v, want size 10 nil err", results[0])
	}
	if results[1].Err != nil || results[1].Attr.Size != 11 {
		t.Fatalf("existing.txt non-excl result = %+v, want size 11 nil err", results[1])
	}
	if !errors.Is(results[2].Err, inofs.ErrExist) {
		t.Fatalf("existing.txt excl result err = %v, want ErrExist", results[2].Err)
	}

	buf := make([]byte, 32)
	n, err := rfs.ReadAt(ctx, results[0].Attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "fresh-1rtt" {
		t.Fatalf("fresh.txt data = %q err=%v", buf[:n], err)
	}
	n, err = rfs.ReadAt(ctx, results[1].Attr.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "overwritten" {
		t.Fatalf("existing.txt data = %q err=%v", buf[:n], err)
	}
}

func TestRemoteTransientWriteRetries(t *testing.T) {
	ctx := context.Background()
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	expiredCtx, cancelExpired := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancelExpired()

	// Unit checks on ctx-aware isTransientWriteRetryable classification.
	for _, status := range []int{
		http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	} {
		err := &client.V2MetaError{StatusCode: status, Message: "transient"}
		if !isTransientWriteRetryable(ctx, err) {
			t.Fatalf("expected V2MetaError HTTP %d retryable", status)
		}
		if isTransientWriteRetryable(canceledCtx, err) {
			t.Fatalf("expected HTTP %d NOT retryable when caller ctx is canceled", status)
		}
		putErr := fmt.Errorf("v2/meta presigned PUT: HTTP %d: transient", status)
		if !isTransientWriteRetryable(ctx, putErr) {
			t.Fatalf("expected presigned PUT HTTP %d retryable", status)
		}
	}

	// Per-request DeadlineExceeded is retryable only when caller ctx is still live.
	perReqTimeout := &url.Error{Op: "Put", URL: "https://s3.invalid/blk", Err: context.DeadlineExceeded}
	if !isTransientWriteRetryable(ctx, context.DeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded retryable when ctx.Err()==nil")
	}
	var nilCtx context.Context
	if !isTransientWriteRetryable(nilCtx, context.DeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded retryable when ctx==nil")
	}
	if !isTransientWriteRetryable(ctx, perReqTimeout) {
		t.Fatal("expected wrapped per-request DeadlineExceeded retryable when ctx.Err()==nil")
	}
	if isTransientWriteRetryable(canceledCtx, context.DeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded NOT retryable when caller ctx is canceled")
	}
	if isTransientWriteRetryable(expiredCtx, context.DeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded NOT retryable when caller ctx deadline exceeded")
	}

	// S3 XML transient codes (including on HTTP 400 / 409 / 503).
	for _, tc := range []struct {
		status int
		code   string
	}{
		{http.StatusBadRequest, "RequestTimeout"},
		{http.StatusServiceUnavailable, "SlowDown"},
		{http.StatusInternalServerError, "InternalError"},
		{http.StatusServiceUnavailable, "ServiceUnavailable"},
		{http.StatusConflict, "OperationAborted"},
		{http.StatusBadRequest, "RequestExpired"},
	} {
		err := fmt.Errorf("v2/meta presigned PUT: HTTP %d: <Error><Code>%s</Code><Message>retry</Message></Error>", tc.status, tc.code)
		if !isTransientWriteRetryable(ctx, err) {
			t.Fatalf("expected S3 XML %s (HTTP %d) retryable", tc.code, tc.status)
		}
	}

	// Transport, socket, net.Error timeout, extent-transient, and HTTP/2 stream resets.
	for _, err := range []error{
		io.EOF,
		io.ErrUnexpectedEOF,
		syscall.ECONNRESET,
		syscall.ECONNABORTED,
		syscall.ECONNREFUSED,
		syscall.EPIPE,
		&net.DNSError{Err: "i/o timeout", IsTimeout: true},
		&client.V2MetaError{StatusCode: http.StatusConflict, Code: client.V2MetaErrCodeCompactRequired},
		errors.New("v2/meta presigned PUT: stream error: stream ID 7; INTERNAL_ERROR; received from peer"),
		errors.New("http2: server sent GOAWAY and closed the connection"),
		errors.New("stream error: stream ID 3; ENHANCE_YOUR_CALM"),
		errors.New("http2: INTERNAL_ERROR"),
	} {
		if !isTransientWriteRetryable(ctx, err) {
			t.Fatalf("expected transient error %v retryable", err)
		}
	}

	// Non-retryable errors: context.Canceled and permanent 4xx statuses (without transient S3 XML code).
	nonRetryable := []error{
		context.Canceled,
		errors.New("v2/meta presigned PUT: HTTP 400: <Error><Code>InvalidArgument</Code></Error>"),
		errors.New("v2/meta presigned PUT: HTTP 401: Unauthorized"),
		errors.New("v2/meta presigned PUT: HTTP 403: <Error><Code>AccessDenied</Code></Error> (presigned URL expired)"),
		errors.New("v2/meta presigned PUT: HTTP 404: <Error><Code>NoSuchBucket</Code></Error>"),
		errors.New("v2/meta presigned PUT: HTTP 409: conflict"),
		errors.New("v2/meta presigned PUT: HTTP 412: precondition failed"),
		errors.New("v2/meta presigned PUT: HTTP 422: unprocessable"),
	}
	for _, status := range []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusConflict,
		http.StatusPreconditionFailed,
		http.StatusUnprocessableEntity,
	} {
		nonRetryable = append(nonRetryable, &client.V2MetaError{
			StatusCode: status,
			Code:       client.V2MetaErrCodeInvalidArgument,
		})
	}
	for _, err := range nonRetryable {
		if isTransientWriteRetryable(ctx, err) {
			t.Fatalf("expected error %v NOT retryable", err)
		}
	}

	// 1. replace_inline retries transient 503, 500, and 429 cleanly and succeeds.
	t.Run("replace_inline", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "replace.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		var calls atomic.Int32
		statuses := []int{http.StatusServiceUnavailable, http.StatusInternalServerError, http.StatusTooManyRequests}
		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			if req.Mode != client.V2MetaCommitReplaceInline {
				return false
			}
			idx := int(calls.Add(1) - 1)
			if idx < len(statuses) {
				writeV2Err(w, statuses[idx], client.V2MetaErrCodeInternal, 5, "transient burst")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		payload := []byte("replace-inline-ok")
		sz := int64(len(payload))
		updated, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("WriteSegments replace_inline failed after transient errors: %v", err)
		}
		if updated.Size != sz || calls.Load() != int32(len(statuses)+1) {
			t.Fatalf("replace_inline: size=%d calls=%d, want size=%d calls=%d", updated.Size, calls.Load(), sz, len(statuses)+1)
		}
		got := make([]byte, len(payload))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || n != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("readback = %q err=%v", got[:n], rerr)
		}
	})

	// 2. patch_inline retries transient 503, 500, and 429 cleanly and succeeds.
	t.Run("patch_inline", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "patch.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		if _, err := rfs.WriteAt(ctx, attr.Ino, 0, []byte("aaaa")); err != nil {
			t.Fatalf("seed write: %v", err)
		}

		var calls atomic.Int32
		statuses := []int{http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusInternalServerError}
		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			if req.Mode != client.V2MetaCommitPatchInline {
				return false
			}
			idx := int(calls.Add(1) - 1)
			if idx < len(statuses) {
				writeV2Err(w, statuses[idx], client.V2MetaErrCodeInternal, 5, "transient burst")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		if _, err := rfs.WriteAt(ctx, attr.Ino, 2, []byte("BB")); err != nil {
			t.Fatalf("WriteAt patch_inline failed after transient errors: %v", err)
		}
		if calls.Load() != int32(len(statuses)+1) {
			t.Fatalf("patch_inline calls = %d, want %d", calls.Load(), len(statuses)+1)
		}
		got := make([]byte, 4)
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || string(got[:n]) != "aaBB" {
			t.Fatalf("patch_inline readback = %q err=%v", got[:n], rerr)
		}
	})

	// 3. Extent path retries transient 500/429/503 across alloc-write, presigned PUT, and commit-write.
	t.Run("extent_alloc_put_commit", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "extent.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		var allocFails, putFails, commitFails atomic.Int32
		srv.hookMu.Lock()
		srv.beforeAllocWrite = func(w http.ResponseWriter, _ client.V2MetaAllocWriteRequest) bool {
			if allocFails.Add(1) == 1 {
				writeV2Err(w, http.StatusTooManyRequests, client.V2MetaErrCodeInternal, 5, "alloc 429")
				return true
			}
			return false
		}
		srv.beforeS3Put = func(w http.ResponseWriter, _ string) bool {
			if putFails.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "s3 transient 503")
				return true
			}
			return false
		}
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			if req.Mode == client.V2MetaCommitPatchExtent && commitFails.Add(1) == 1 {
				writeV2Err(w, http.StatusInternalServerError, client.V2MetaErrCodeInternal, 5, "commit 500")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		// Payload larger than InlineThreshold (64 bytes in mock) triggers extent commit path.
		payload := bytes.Repeat([]byte("X"), 96)
		sz := int64(len(payload))
		updated, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("extent WriteSegments failed after transient errors: %v", err)
		}
		if updated.Size != sz {
			t.Fatalf("extent size = %d, want %d", updated.Size, sz)
		}
		if allocFails.Load() < 2 || putFails.Load() < 2 || commitFails.Load() < 2 {
			t.Fatalf("expected retries on all 3 stages: alloc=%d put=%d commit=%d",
				allocFails.Load(), putFails.Load(), commitFails.Load())
		}
		got := make([]byte, len(payload))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || n != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("extent readback mismatch: n=%d err=%v", n, rerr)
		}
	})
}

func TestRemoteInodePinningPreventsEvictionAndReturnsStale(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive: true,
		MaxNodes:  1,
	})

	// Verify inofs.As resolves InodePinner on remote.FS.
	pinner, ok := inofs.As[inofs.InodePinner](rfs)
	if !ok {
		t.Fatal("expected remote.FS to implement inofs.InodePinner")
	}

	// 1. Open handle from Create pins inode against MaxNodes=1 LRU eviction.
	a1, fh1, err := rfs.Create(ctx, inofs.RootIno, "pinned-open.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create pinned-open.txt: %v", err)
	}
	if _, err := fh1.WriteAt(ctx, 0, []byte("still-alive")); err != nil {
		t.Fatalf("WriteAt pinned-open.txt: %v", err)
	}

	// Create and release two other files to churn the MaxNodes=1 LRU.
	a2, fh2, err := rfs.Create(ctx, inofs.RootIno, "churn-1.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create churn-1.txt: %v", err)
	}
	_ = fh2.Release(ctx)

	a3, fh3, err := rfs.Create(ctx, inofs.RootIno, "churn-2.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create churn-2.txt: %v", err)
	}
	_ = fh3.Release(ctx)

	// churn-1.txt was unpinned and evicted by churn-2.txt; accessing it MUST return ErrStale (not ErrNotFound).
	if _, ok := rfs.ResolveNodeID(a2.Ino); ok {
		t.Fatalf("expected unpinned churn-1.txt (ino=%d) to be evicted under MaxNodes=1", a2.Ino)
	}
	checkStale := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, inofs.ErrStale) {
			t.Fatalf("%s on evicted ino: got %v, want ErrStale", op, err)
		}
		if errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("%s on evicted ino must NOT match ErrNotFound: %v", op, err)
		}
	}
	_, err = rfs.GetAttr(ctx, a2.Ino)
	checkStale("GetAttr", err)
	_, err = rfs.Lookup(ctx, a2.Ino, "child")
	checkStale("Lookup", err)
	mode600 := uint32(0o600)
	_, err = rfs.SetAttr(ctx, a2.Ino, inofs.SetAttrRequest{Mode: &mode600})
	checkStale("SetAttr", err)
	_, err = rfs.ReadDirPage(ctx, a2.Ino, "", 10)
	checkStale("ReadDirPage", err)
	_, err = rfs.ReadLink(ctx, a2.Ino)
	checkStale("ReadLink", err)
	_, _, err = rfs.Create(ctx, a2.Ino, "x", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	checkStale("Create", err)
	_, err = rfs.Open(ctx, a2.Ino, uint32(os.O_RDONLY))
	checkStale("Open", err)
	_, err = rfs.Mkdir(ctx, a2.Ino, "d", 0o755)
	checkStale("Mkdir", err)
	_, err = rfs.Symlink(ctx, a2.Ino, "s", "target")
	checkStale("Symlink", err)
	_, err = rfs.Link(ctx, a2.Ino, inofs.RootIno, "l")
	checkStale("Link(src)", err)
	_, err = rfs.Link(ctx, a3.Ino, a2.Ino, "l")
	checkStale("Link(dstParent)", err)
	checkStale("Unlink", rfs.Unlink(ctx, a2.Ino, "x"))
	checkStale("Rmdir", rfs.Rmdir(ctx, a2.Ino, "x"))
	checkStale("Rename(oldParent)", rfs.Rename(ctx, a2.Ino, "x", inofs.RootIno, "y", 0))
	checkStale("Rename(newParent)", rfs.Rename(ctx, inofs.RootIno, "x", a2.Ino, "y", 0))
	bres, berr := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{{ParentIno: a2.Ino, Name: "b", Kind: inofs.KindRegular, Mode: 0o644}})
	if berr != nil || len(bres) != 1 {
		t.Fatalf("BatchCreate unexpected top-level error: res=%+v err=%v", bres, berr)
	}
	checkStale("BatchCreate", bres[0].Err)
	_, err = rfs.ReadAt(ctx, a2.Ino, 0, make([]byte, 8))
	checkStale("ReadAt", err)
	_, err = rfs.WriteSegments(ctx, a2.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("x")}}, nil)
	checkStale("WriteSegments", err)
	_, err = rfs.Lseek(ctx, a2.Ino, 0, inofs.SeekData)
	checkStale("Lseek", err)
	_, err = rfs.CopyFileRange(ctx, a2.Ino, 0, a3.Ino, 0, 1)
	checkStale("CopyFileRange(src)", err)
	_, err = rfs.CopyFileRange(ctx, a3.Ino, 0, a2.Ino, 0, 1)
	checkStale("CopyFileRange(dst)", err)

	// Meanwhile, pinned-open.txt (a1) MUST survive eviction, ForgetIno, and repeated re-interning.
	rfs.ForgetIno(a1.Ino)
	if _, ok := rfs.ResolveNodeID(a1.Ino); !ok {
		t.Fatalf("ForgetIno must not drop actively pinned inode %d", a1.Ino)
	}
	if _, err := rfs.GetAttr(ctx, a1.Ino); err != nil {
		t.Fatalf("GetAttr on pinned inode after churn: %v", err)
	}
	buf := make([]byte, 32)
	n, err := fh1.ReadAt(ctx, 0, buf)
	if err != nil || string(buf[:n]) != "still-alive" {
		t.Fatalf("ReadAt pinned-open.txt = (%q, %v), want still-alive", string(buf[:n]), err)
	}

	// 2. Open adds a second pin; Release is idempotent via sync.Once and does not underflow.
	fh1b, err := rfs.Open(ctx, a1.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("second Open pinned-open.txt: %v", err)
	}
	pinner.PinIno(a1.Ino) // pinCount now 3 (fh1 + fh1b + explicit pin)

	// Calling fh1.Release twice must only drop 1 pin.
	_ = fh1.Release(ctx)
	_ = fh1.Release(ctx)
	_ = fh1b.Release(ctx)

	// Explicit pin still protects a1 from eviction under new lookups/creates.
	a4, fh4, err := rfs.Create(ctx, inofs.RootIno, "churn-3.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create churn-3.txt: %v", err)
	}
	_ = fh4.Release(ctx)
	if _, ok := rfs.ResolveNodeID(a1.Ino); !ok {
		t.Fatalf("explicitly pinned inode %d was evicted prematurely", a1.Ino)
	}

	// Dropping final pin returns a1 to LRU, allowing subsequent churn to evict it.
	pinner.UnpinIno(a1.Ino)
	if _, ok := rfs.ResolveNodeID(a1.Ino); !ok {
		t.Fatalf("newly unpinned inode %d should enter MRU front before subsequent churn", a1.Ino)
	}
	a5, fh5, err := rfs.Create(ctx, inofs.RootIno, "churn-4.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create churn-4.txt: %v", err)
	}
	_ = fh5.Release(ctx)
	if _, ok := rfs.ResolveNodeID(a1.Ino); ok {
		t.Fatalf("unpinned inode %d should have been evicted after churn-4.txt (ino=%d)", a1.Ino, a5.Ino)
	}
	if _, err := rfs.GetAttr(ctx, a1.Ino); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("GetAttr on newly evicted a1 = %v, want ErrStale", err)
	}

	// 3. Confirmed remote 404 on a still-mapped inode MUST still return ErrNotFound (not ErrStale).
	_ = a4
	pinner.PinIno(a5.Ino)
	defer pinner.UnpinIno(a5.Ino)
	if err := rfs.Unlink(ctx, inofs.RootIno, "churn-4.txt"); err != nil {
		t.Fatalf("Unlink churn-4.txt: %v", err)
	}
	// Remove node from mock server so GetAttr receives confirmed HTTP 404 NOT_FOUND.
	a5NodeID, ok := rfs.ResolveNodeID(a5.Ino)
	if !ok {
		t.Fatal("expected pinned a5 to remain locally mapped")
	}
	srv.mu.Lock()
	delete(srv.nodes, a5NodeID)
	srv.mu.Unlock()
	if _, err := rfs.GetAttr(ctx, a5.Ino); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("confirmed remote 404 GetAttr = %v, want ErrNotFound", err)
	}

	// 4. Concurrent Create/Open/Release under MaxNodes=1 with -race must never lose an open handle.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("conc-%d.txt", idx)
			attr, fh, cerr := rfs.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if cerr != nil {
				t.Errorf("concurrent Create %s: %v", name, cerr)
				return
			}
			defer func() { _ = fh.Release(ctx) }()
			if _, werr := fh.WriteAt(ctx, 0, []byte(name)); werr != nil {
				t.Errorf("concurrent WriteAt %s (ino=%d): %v", name, attr.Ino, werr)
				return
			}
			if _, gerr := rfs.GetAttr(ctx, attr.Ino); gerr != nil {
				t.Errorf("concurrent GetAttr %s (ino=%d): %v", name, attr.Ino, gerr)
			}
		}(i)
	}
	wg.Wait()
}

func TestRemoteStrictCASWriteSegmentsInline(t *testing.T) {
	ctx := context.Background()

	// 1. replace_inline with Strict: true and ExpectedRevision: 1 when server is at rev 2
	// (even though local nodeTable also knows rev 2!) must send expected_revision=1,
	// fail on the first attempt with ErrConflictRevision, do 0 refreshes/retries,
	// and leave server content untouched.
	t.Run("replace_inline_conflict_no_retry", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "strict-replace.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		if attr.Revision != 1 {
			t.Fatalf("initial revision = %d, want 1", attr.Revision)
		}

		// Advance file to rev 2 (updates both server and local nodeTable cache).
		v2Data := []byte("rev2-authoritative")
		v2Size := int64(len(v2Data))
		updated, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: v2Data}}, &v2Size)
		if err != nil {
			t.Fatalf("advance to rev 2: %v", err)
		}
		if updated.Revision != 2 {
			t.Fatalf("updated revision = %d, want 2", updated.Revision)
		}

		var (
			mu         sync.Mutex
			commitReqs []client.V2MetaCommitWriteRequest
		)
		srv.hookMu.Lock()
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			mu.Lock()
			commitReqs = append(commitReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()
		getAttrBefore := srv.getAttrCalls.Load()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
		})
		staleData := []byte("stale-rev1-write")
		staleSize := int64(len(staleData))
		_, err = rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: staleData}}, &staleSize)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("strict replace_inline err = %v, want ErrConflictRevision", err)
		}

		mu.Lock()
		if len(commitReqs) != 1 {
			mu.Unlock()
			t.Fatalf("commit-write attempts = %d, want 1 (no retry)", len(commitReqs))
		}
		if commitReqs[0].Mode != client.V2MetaCommitReplaceInline || commitReqs[0].ExpectedRevision != 1 {
			mu.Unlock()
			t.Fatalf("commit-write req = %+v, want replace_inline expected_revision=1", commitReqs[0])
		}
		mu.Unlock()

		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
			t.Fatalf("GetAttr refresh calls = %d, want 0", got)
		}

		// Verify server content and revision are untouched.
		got := make([]byte, len(v2Data)+16)
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || !bytes.Equal(got[:n], v2Data) {
			t.Fatalf("server content = %q err=%v, want %q", got[:n], rerr, v2Data)
		}
	})

	// 2. patch_inline with Strict: true and ExpectedRevision: 1 when server is at rev 2.
	t.Run("patch_inline_conflict_no_retry", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "strict-patch.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		v2Data := []byte("abcdefgh")
		v2Size := int64(len(v2Data))
		if _, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: v2Data}}, &v2Size); err != nil {
			t.Fatalf("advance to rev 2: %v", err)
		}

		var (
			mu         sync.Mutex
			commitReqs []client.V2MetaCommitWriteRequest
		)
		srv.hookMu.Lock()
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			mu.Lock()
			commitReqs = append(commitReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()
		getAttrBefore := srv.getAttrCalls.Load()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
		})
		_, err = rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 2, Data: []byte("ZZ")}}, nil)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("strict patch_inline err = %v, want ErrConflictRevision", err)
		}

		mu.Lock()
		if len(commitReqs) != 1 {
			mu.Unlock()
			t.Fatalf("commit-write attempts = %d, want 1 (no retry)", len(commitReqs))
		}
		if commitReqs[0].Mode != client.V2MetaCommitPatchInline || commitReqs[0].ExpectedRevision != 1 {
			mu.Unlock()
			t.Fatalf("commit-write req = %+v, want patch_inline expected_revision=1", commitReqs[0])
		}
		mu.Unlock()

		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
			t.Fatalf("GetAttr refresh calls = %d, want 0", got)
		}

		got := make([]byte, len(v2Data)+8)
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || !bytes.Equal(got[:n], v2Data) {
			t.Fatalf("server content = %q err=%v, want %q", got[:n], rerr, v2Data)
		}
	})

	// 3. Layout conflict under Strict: true when another writer promoted file to extent at rev 2:
	// refreshMeta sees rev 2 != expected rev 1 and immediately fails with ErrConflictRevision
	// without falling through to alloc-write.
	t.Run("layout_conflict_rev_changed_fails_strict", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "strict-layout.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		// Concurrently promote file on server to extent at rev 2 without updating rfs cache.
		srv.mu.Lock()
		n := srv.nodes[nodeID]
		n.storageType = "extent"
		n.contentLayout = "extent"
		n.data = bytes.Repeat([]byte("E"), 96)
		n.revision = 2
		srv.mu.Unlock()

		// Return LAYOUT_CONFLICT before revision check to exercise the layout-conflict branch.
		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			if req.Mode == client.V2MetaCommitReplaceInline {
				writeV2Err(w, http.StatusConflict, client.V2MetaErrCodeLayoutConflict, 22, "layout conflict")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()
		allocBefore := srv.allocWriteCalls.Load()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
		})
		sz := int64(5)
		_, err = rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("hello")}}, &sz)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("layout conflict strict err = %v, want ErrConflictRevision", err)
		}
		if got := srv.allocWriteCalls.Load() - allocBefore; got != 0 {
			t.Fatalf("alloc-write calls after layout+rev conflict = %d, want 0", got)
		}
	})

	// 4. Transient 503 under Strict: true on inline commit:
	// - If server remains at rev 1, retry keeps expected_revision=1 and succeeds.
	// - If server moved to rev 2 while 503 occurred, strict refresh returns ErrConflictRevision.
	t.Run("transient_retry_preserves_strict_rev", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr1, fh1, err := rfs.Create(ctx, inofs.RootIno, "strict-transient-ok.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create ok file: %v", err)
		}
		_ = fh1.Release(ctx)

		var calls atomic.Int32
		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			if req.ExpectedRevision != 1 {
				t.Errorf("unexpected expected_revision = %d, want 1", req.ExpectedRevision)
			}
			if calls.Add(1) == 1 {
				writeV2Err(w, http.StatusServiceUnavailable, client.V2MetaErrCodeInternal, 5, "transient 503")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{ExpectedRevision: 1, Strict: true})
		payload := []byte("ok-after-503")
		sz := int64(len(payload))
		updated, err := rfs.WriteSegments(strictCtx, attr1.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("strict transient retry should succeed at rev 1: %v", err)
		}
		if updated.Revision != 2 || calls.Load() != 2 {
			t.Fatalf("rev=%d calls=%d, want rev=2 calls=2", updated.Revision, calls.Load())
		}

		// Now test concurrent bump to rev 2 during transient 503 -> must NOT overwrite rev 2.
		attr2, fh2, err := rfs.Create(ctx, inofs.RootIno, "strict-transient-conflict.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create conflict file: %v", err)
		}
		_ = fh2.Release(ctx)
		nodeID2, _ := rfs.ResolveNodeID(attr2.Ino)

		var calls2 atomic.Int32
		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, _ client.V2MetaCommitWriteRequest) bool {
			if calls2.Add(1) == 1 {
				srv.mu.Lock()
				srv.nodes[nodeID2].data = []byte("winner-rev2")
				srv.nodes[nodeID2].revision = 2
				srv.mu.Unlock()
				writeV2Err(w, http.StatusServiceUnavailable, client.V2MetaErrCodeInternal, 5, "transient 503")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		loser := []byte("loser")
		loserSz := int64(len(loser))
		_, err = rfs.WriteSegments(strictCtx, attr2.Ino, []inofs.WriteSegment{{Offset: 0, Data: loser}}, &loserSz)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("strict transient conflict err = %v, want ErrConflictRevision", err)
		}
		if calls2.Load() != 1 {
			t.Fatalf("expected 1 commit-write attempt before strict refresh caught rev bump, got %d", calls2.Load())
		}
		srv.mu.Lock()
		gotData := append([]byte(nil), srv.nodes[nodeID2].data...)
		srv.mu.Unlock()
		if string(gotData) != "winner-rev2" {
			t.Fatalf("server content = %q, want winner-rev2", gotData)
		}
	})

	// 5. Empty segments with expectedSize != nil (truncate-only) forwards ExpectedRevision to SetAttr.
	t.Run("truncate_only_forwards_strict_rev", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "strict-trunc.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		v2Data := []byte("keep-this-data")
		v2Size := int64(len(v2Data))
		if _, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: v2Data}}, &v2Size); err != nil {
			t.Fatalf("advance to rev 2: %v", err)
		}

		var gotReqs []client.V2MetaSetAttrRequest
		srv.hookMu.Lock()
		srv.onSetAttr = func(req client.V2MetaSetAttrRequest) {
			gotReqs = append(gotReqs, req)
		}
		srv.hookMu.Unlock()
		getAttrBefore := srv.getAttrCalls.Load()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{ExpectedRevision: 1, Strict: true})
		zero := int64(0)
		_, err = rfs.WriteSegments(strictCtx, attr.Ino, nil, &zero)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("strict truncate-only WriteSegments err = %v, want ErrConflictRevision", err)
		}
		if len(gotReqs) != 1 || gotReqs[0].ExpectedRevision != 1 {
			t.Fatalf("SetAttr requests = %+v, want 1 request with ExpectedRevision=1", gotReqs)
		}
		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
			t.Fatalf("GetAttr refresh calls = %d, want 0", got)
		}
	})
}

func TestRemoteStrictCASWriteSegmentsExtent(t *testing.T) {
	ctx := context.Background()

	// 1. Conflict at alloc-write (server at rev 2, cached at rev 2, strict expected rev 1):
	// fails on first alloc-write with ErrConflictRevision, 0 PUTs, 0 commit-writes, 0 GetAttr.
	t.Run("alloc_write_conflict_no_retry", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "strict-ext-alloc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// Write > InlineThreshold (64 bytes) to promote to extent at rev 2.
		v2Payload := bytes.Repeat([]byte("V"), 96)
		v2Size := int64(len(v2Payload))
		updated, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: v2Payload}}, &v2Size)
		if err != nil {
			t.Fatalf("advance to rev 2: %v", err)
		}
		if updated.Revision != 2 {
			t.Fatalf("updated revision = %d, want 2", updated.Revision)
		}

		var allocReqs []client.V2MetaAllocWriteRequest
		srv.hookMu.Lock()
		srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
			allocReqs = append(allocReqs, req)
		}
		srv.hookMu.Unlock()
		putBefore := srv.putBlockCalls.Load()
		commitBefore := srv.extentCommitCalls.Load()
		getAttrBefore := srv.getAttrCalls.Load()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
		})
		stalePayload := bytes.Repeat([]byte("S"), 96)
		staleSize := int64(len(stalePayload))
		_, err = rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: stalePayload}}, &staleSize)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("strict extent alloc-write err = %v, want ErrConflictRevision", err)
		}
		if len(allocReqs) != 1 || allocReqs[0].ExpectedRevision != 1 {
			t.Fatalf("alloc-write requests = %+v, want 1 request with ExpectedRevision=1", allocReqs)
		}
		if got := srv.putBlockCalls.Load() - putBefore; got != 0 {
			t.Fatalf("S3 PUT calls = %d, want 0", got)
		}
		if got := srv.extentCommitCalls.Load() - commitBefore; got != 0 {
			t.Fatalf("commit-write calls = %d, want 0", got)
		}
		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
			t.Fatalf("GetAttr calls = %d, want 0", got)
		}

		got := make([]byte, len(v2Payload))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || n != len(v2Payload) || !bytes.Equal(got, v2Payload) {
			t.Fatalf("server content corrupted: n=%d err=%v", n, rerr)
		}
	})

	// 2. Conflict at commit-write: alloc-write succeeds at rev 1, then concurrent writer
	// bumps server to rev 2 before commit-write runs -> commit-write gets 409 and returns
	// ErrConflictRevision on the first attempt with 0 retries and rev 2 content preserved.
	t.Run("commit_write_conflict_no_retry", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "strict-ext-commit.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		winnerPayload := bytes.Repeat([]byte("W"), 96)
		var (
			mu          sync.Mutex
			commitReqs  []client.V2MetaCommitWriteRequest
			allocReqs   []client.V2MetaAllocWriteRequest
			bumpedToRev bool
		)
		srv.hookMu.Lock()
		srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
			mu.Lock()
			allocReqs = append(allocReqs, req)
			mu.Unlock()
		}
		srv.beforeCommitWrite = func(_ http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			mu.Lock()
			commitReqs = append(commitReqs, req)
			shouldBump := !bumpedToRev
			bumpedToRev = true
			mu.Unlock()
			if shouldBump {
				srv.mu.Lock()
				n := srv.nodes[nodeID]
				sum := sha256.Sum256(winnerPayload)
				bk := "x/" + hex.EncodeToString(sum[:])
				srv.objects[bk] = append([]byte(nil), winnerPayload...)
				n.storageType = "extent"
				n.contentLayout = "extent"
				n.data = append([]byte(nil), winnerPayload...)
				n.extents = []mockExtentSpan{{fileOff: 0, length: int64(len(winnerPayload)), blockKey: bk}}
				n.revision = 2
				srv.mu.Unlock()
			}
			return false
		}
		srv.hookMu.Unlock()
		getAttrBefore := srv.getAttrCalls.Load()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
		})
		loserPayload := bytes.Repeat([]byte("L"), 96)
		loserSize := int64(len(loserPayload))
		_, err = rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: loserPayload}}, &loserSize)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("strict extent commit-write err = %v, want ErrConflictRevision", err)
		}

		mu.Lock()
		if len(allocReqs) != 1 || allocReqs[0].ExpectedRevision != 1 {
			mu.Unlock()
			t.Fatalf("alloc-write attempts = %d (expected 1 at rev 1)", len(allocReqs))
		}
		if len(commitReqs) != 1 || commitReqs[0].ExpectedRevision != 1 {
			mu.Unlock()
			t.Fatalf("commit-write attempts = %d (expected 1 at rev 1)", len(commitReqs))
		}
		mu.Unlock()

		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
			t.Fatalf("GetAttr refresh calls = %d, want 0", got)
		}

		got := make([]byte, len(winnerPayload))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || n != len(winnerPayload) || !bytes.Equal(got, winnerPayload) {
			t.Fatalf("winner content corrupted: n=%d err=%v", n, rerr)
		}
	})

	// 3. Transient 500 on commit-write (which bubbles out of client HTTP retries to
	// commitExtentSegments) under Strict: true + IdempotencyKey retries with the
	// SAME expected_revision and SAME batchIdemKey (no revision refresh).
	t.Run("transient_commit_retry_keeps_rev_and_idem_key", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "strict-ext-transient.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		var (
			mu          sync.Mutex
			allocReqs   []client.V2MetaAllocWriteRequest
			commitFails atomic.Int32
		)
		srv.hookMu.Lock()
		srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
			mu.Lock()
			allocReqs = append(allocReqs, req)
			mu.Unlock()
		}
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			if req.Mode == client.V2MetaCommitPatchExtent && commitFails.Add(1) == 1 {
				writeV2Err(w, http.StatusInternalServerError, client.V2MetaErrCodeInternal, 5, "transient 500")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()
		getAttrBefore := srv.getAttrCalls.Load()

		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
			IdempotencyKey:   "op-retry",
		})
		payload := bytes.Repeat([]byte("R"), 96)
		sz := int64(len(payload))
		updated, err := rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("WriteSegments strict transient retry: %v", err)
		}
		if updated.Revision != 2 {
			t.Fatalf("updated revision = %d, want 2", updated.Revision)
		}
		mu.Lock()
		if len(allocReqs) != 2 {
			mu.Unlock()
			t.Fatalf("alloc-write calls = %d, want 2", len(allocReqs))
		}
		for i, req := range allocReqs {
			if req.ExpectedRevision != 1 || req.IdempotencyKey != "op-retry:b0" {
				mu.Unlock()
				t.Fatalf("allocReqs[%d] = (rev=%d, idem=%q), want (1, op-retry:b0)", i, req.ExpectedRevision, req.IdempotencyKey)
			}
		}
		mu.Unlock()
		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
			t.Fatalf("GetAttr refresh calls = %d, want 0 (strict extent retry must not refresh)", got)
		}
	})
}

func TestRemoteDeterministicIdempotencyKeyAndCommittedReplay(t *testing.T) {
	ctx := context.Background()

	// 1. Single-batch extent write sends deterministic "op-123:b0", and a replay where
	// server returns CommittedRevision > 0 succeeds idempotently with 0 PUTs / 0 commits
	// and without overwriting newer server data.
	t.Run("single_batch_and_committed_revision_replay", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "idem.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		var (
			mu        sync.Mutex
			idemKeys  []string
			replayHit bool
		)
		srv.hookMu.Lock()
		srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
			mu.Lock()
			idemKeys = append(idemKeys, req.IdempotencyKey)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		idemCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			IdempotencyKey: "op-123",
		})
		payload := bytes.Repeat([]byte("A"), 96)
		sz := int64(len(payload))
		committed, err := rfs.WriteSegments(idemCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("first extent WriteSegments: %v", err)
		}
		if committed.Revision != 2 {
			t.Fatalf("first commit rev = %d, want 2", committed.Revision)
		}

		// Simulate another writer advancing the file to rev 3 with newer data.
		newerPayload := bytes.Repeat([]byte("N"), 96)
		newerSize := int64(len(newerPayload))
		rev3Attr, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: newerPayload}}, &newerSize)
		if err != nil {
			t.Fatalf("advance to rev 3: %v", err)
		}
		if rev3Attr.Revision != 3 {
			t.Fatalf("rev3Attr.Revision = %d, want 3", rev3Attr.Revision)
		}

		// Replay the original op-123 write; server recognizes "op-123:b0" was already
		// committed at rev 2 and returns CommittedRevision=2.
		srv.hookMu.Lock()
		srv.beforeAllocWrite = func(w http.ResponseWriter, req client.V2MetaAllocWriteRequest) bool {
			if req.IdempotencyKey == "op-123:b0" {
				mu.Lock()
				replayHit = true
				mu.Unlock()
				writeJSON(w, http.StatusOK, client.V2MetaAllocWriteResponse{
					UploadID:          "up_completed_1",
					CommittedRevision: 2,
				})
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		putBefore := srv.putBlockCalls.Load()
		commitBefore := srv.extentCommitCalls.Load()

		replayCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
			IdempotencyKey:   "op-123",
		})
		replayAttr, err := rfs.WriteSegments(replayCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("idempotent replay WriteSegments: %v", err)
		}
		if replayAttr.Revision != 2 {
			t.Fatalf("replayAttr.Revision = %d, want 2 (plan.CommittedRevision)", replayAttr.Revision)
		}
		if meta, ok := rfs.nodes.metaOf(attr.Ino); !ok || meta.revision != 3 {
			t.Fatalf("nodeTable meta after replay = (ok=%v, rev=%d), want (true, 3) without rollback", ok, meta.revision)
		}

		mu.Lock()
		if !replayHit {
			mu.Unlock()
			t.Fatal("expected server beforeAllocWrite to see replayed op-123:b0")
		}
		if len(idemKeys) < 3 || idemKeys[0] != "op-123:b0" || idemKeys[len(idemKeys)-1] != "op-123:b0" {
			mu.Unlock()
			t.Fatalf("observed idempotency keys = %v, want op-123:b0 on first and replay calls", idemKeys)
		}
		mu.Unlock()

		if got := srv.putBlockCalls.Load() - putBefore; got != 0 {
			t.Fatalf("replay S3 PUTs = %d, want 0", got)
		}
		if got := srv.extentCommitCalls.Load() - commitBefore; got != 0 {
			t.Fatalf("replay commit-writes = %d, want 0", got)
		}

		// Newer rev 3 content must NOT have been overwritten.
		got := make([]byte, len(newerPayload))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || n != len(newerPayload) || !bytes.Equal(got, newerPayload) {
			t.Fatalf("rev 3 content overwritten by replay: n=%d err=%v", n, rerr)
		}
	})

	// 2. Multi-batch extent upload under Strict: true + IdempotencyKey advances expected_revision
	// across batches and emits deterministic :b0, :b1, ... keys.
	t.Run("multi_batch_strict_cas_and_keys", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.mu.Lock()
		srv.caps.MaxBlockSize = 32
		srv.caps.ChunkWindowSize = 64
		srv.caps.MaxCommitWrites = 2
		srv.readPlanLimit = 64
		srv.mu.Unlock()

		var (
			mu        sync.Mutex
			allocReqs []client.V2MetaAllocWriteRequest
		)
		srv.hookMu.Lock()
		srv.onAllocWrite = func(req client.V2MetaAllocWriteRequest) {
			mu.Lock()
			allocReqs = append(allocReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "multi-batch-idem.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// 5 disjoint 8-byte segments with MaxCommitWrites=2 -> 3 batches (:b0, :b1, :b2).
		segs := make([]inofs.WriteSegment, 5)
		for i := range segs {
			segs[i] = inofs.WriteSegment{
				Offset: int64(i * 16),
				Data:   bytes.Repeat([]byte{byte('A' + i)}, 8),
			}
		}
		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
			IdempotencyKey:   "op-multi",
		})
		committed, err := rfs.WriteSegments(strictCtx, attr.Ino, segs, nil)
		if err != nil {
			t.Fatalf("multi-batch strict WriteSegments: %v", err)
		}
		if committed.Revision != 4 {
			t.Fatalf("final revision = %d, want 4 (1 + 3 batches)", committed.Revision)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(allocReqs) != 3 {
			t.Fatalf("alloc-write batches = %d, want 3", len(allocReqs))
		}
		for i, req := range allocReqs {
			wantKey := fmt.Sprintf("op-multi:b%d", i)
			wantRev := int64(1 + i)
			if req.IdempotencyKey != wantKey || req.ExpectedRevision != wantRev {
				t.Fatalf("batch[%d] = (idem=%q, rev=%d), want (%q, %d)",
					i, req.IdempotencyKey, req.ExpectedRevision, wantKey, wantRev)
			}
		}
	})

	// 3. Long base idempotency keys are deterministically bounded <= 200 chars (< 255 server limit).
	t.Run("long_idempotency_key_bounded", func(t *testing.T) {
		longKey1 := strings.Repeat("k", 240) + "a"
		longKey2 := strings.Repeat("k", 240) + "b"
		k1b0 := batchIdempotencyKey(longKey1, 0)
		k1b0Again := batchIdempotencyKey(longKey1, 0)
		k1b1 := batchIdempotencyKey(longKey1, 1)
		k2b0 := batchIdempotencyKey(longKey2, 0)

		if k1b0 != k1b0Again {
			t.Fatalf("non-deterministic long key: %q vs %q", k1b0, k1b0Again)
		}
		if k1b0 == k1b1 {
			t.Fatalf("batch 0 and batch 1 collided: %q", k1b0)
		}
		if k1b0 == k2b0 {
			t.Fatalf("distinct long keys collided: %q", k1b0)
		}
		for _, k := range []string{k1b0, k1b1, k2b0} {
			if len(k) == 0 || len(k) > maxIdempotencyKeyLen {
				t.Fatalf("bounded key len = %d (%q), want (0, %d]", len(k), k, maxIdempotencyKeyLen)
			}
		}
	})
}

func TestRemoteSetAttrStrictCAS(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

	attr, fh, err := rfs.Create(ctx, inofs.RootIno, "setattr-cas.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	_ = fh.Release(ctx)

	// Advance file to rev 2 with 10 bytes.
	v2Data := []byte("0123456789")
	v2Size := int64(len(v2Data))
	updated, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: v2Data}}, &v2Size)
	if err != nil {
		t.Fatalf("advance to rev 2: %v", err)
	}
	if updated.Revision != 2 {
		t.Fatalf("updated revision = %d, want 2", updated.Revision)
	}

	var (
		mu          sync.Mutex
		setAttrReqs []client.V2MetaSetAttrRequest
	)
	srv.hookMu.Lock()
	srv.onSetAttr = func(req client.V2MetaSetAttrRequest) {
		mu.Lock()
		setAttrReqs = append(setAttrReqs, req)
		mu.Unlock()
	}
	srv.hookMu.Unlock()
	getAttrBefore := srv.getAttrCalls.Load()

	// 1. SetAttr with WithWriteCAS(ExpectedRevision=1, Strict=true) sends expected_revision=1
	// and fails on 409 without retrying or refreshing.
	strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
		ExpectedRevision: 1,
		Strict:           true,
	})
	truncTo := int64(4)
	_, err = rfs.SetAttr(strictCtx, attr.Ino, inofs.SetAttrRequest{Size: &truncTo})
	if !errors.Is(err, inofs.ErrConflictRevision) {
		t.Fatalf("strict SetAttr(Size) err = %v, want ErrConflictRevision", err)
	}

	mu.Lock()
	if len(setAttrReqs) != 1 || setAttrReqs[0].ExpectedRevision != 1 {
		mu.Unlock()
		t.Fatalf("SetAttr requests = %+v, want 1 call with ExpectedRevision=1", setAttrReqs)
	}
	mu.Unlock()

	if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
		t.Fatalf("GetAttr refresh calls = %d, want 0", got)
	}

	// Verify file size and content are untouched.
	got := make([]byte, 16)
	n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
	if rerr != nil || !bytes.Equal(got[:n], v2Data) {
		t.Fatalf("file content after rejected SetAttr = %q err=%v, want %q", got[:n], rerr, v2Data)
	}

	// 2. SetAttr(Mode) with strict CAS also sends expected_revision=1 and fails without retry.
	mode600 := uint32(0o600)
	_, err = rfs.SetAttr(strictCtx, attr.Ino, inofs.SetAttrRequest{Mode: &mode600})
	if !errors.Is(err, inofs.ErrConflictRevision) {
		t.Fatalf("strict SetAttr(Mode) err = %v, want ErrConflictRevision", err)
	}
	mu.Lock()
	if len(setAttrReqs) != 2 || setAttrReqs[1].ExpectedRevision != 1 {
		mu.Unlock()
		t.Fatalf("SetAttr(Mode) requests = %+v, want 2nd call with ExpectedRevision=1", setAttrReqs)
	}
	mu.Unlock()

	// 3. Explicit req.ExpectedRevision takes precedence over context WriteCASOptions.
	explicitAttr, err := rfs.SetAttr(strictCtx, attr.Ino, inofs.SetAttrRequest{
		Size:             &truncTo,
		ExpectedRevision: 2,
	})
	if err != nil {
		t.Fatalf("explicit ExpectedRevision=2 SetAttr failed: %v", err)
	}
	if explicitAttr.Size != 4 || explicitAttr.Revision != 3 {
		t.Fatalf("explicit SetAttr attr = (size=%d, rev=%d), want (4, 3)", explicitAttr.Size, explicitAttr.Revision)
	}
}

func TestRemoteNonStrictWriteSegmentsPreservesCASRetry(t *testing.T) {
	ctx := context.Background()

	// 1. Inline path without Strict: true refreshes revision and succeeds on 409 REVISION_CONFLICT.
	t.Run("inline_auto_retry", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "nonstrict-inline.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		// Bump server revision behind rfs's back (rfs still caches rev 1).
		srv.mu.Lock()
		srv.nodes[nodeID].data = []byte("concurrent")
		srv.nodes[nodeID].revision = 2
		srv.mu.Unlock()

		// Even with ExpectedRevision set, Strict: false must preserve existing retry behavior.
		nonStrictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           false,
		})
		payload := []byte("after-retry")
		sz := int64(len(payload))
		updated, err := rfs.WriteSegments(nonStrictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("non-strict inline WriteSegments should retry and succeed: %v", err)
		}
		if updated.Revision != 3 {
			t.Fatalf("updated revision = %d, want 3", updated.Revision)
		}
		got := make([]byte, len(payload))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || !bytes.Equal(got[:n], payload) {
			t.Fatalf("readback = %q err=%v, want %q", got[:n], rerr, payload)
		}
	})

	// 2. Extent path without Strict: true refreshes revision and succeeds on 409 REVISION_CONFLICT.
	t.Run("extent_auto_retry", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "nonstrict-extent.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		// Bump server revision behind rfs's back (rfs still caches rev 1).
		srv.mu.Lock()
		srv.nodes[nodeID].revision = 2
		srv.mu.Unlock()

		payload := bytes.Repeat([]byte("Z"), 96)
		sz := int64(len(payload))
		updated, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("non-strict extent WriteSegments should retry and succeed: %v", err)
		}
		if updated.Revision != 3 {
			t.Fatalf("updated revision = %d, want 3", updated.Revision)
		}
		got := make([]byte, len(payload))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || n != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("readback mismatch: n=%d err=%v", n, rerr)
		}
	})
}

func TestNodeTableRejectsStaleRevisionSizeRollback(t *testing.T) {
	nt := newNodeTable(64, 0, 0)
	attr := nt.intern(client.V2MetaAttr{
		NodeID:   "n-1213",
		Kind:     client.V2MetaKindFile,
		Size:     245760,
		Revision: 11,
		Mode:     0o644,
	}, inofs.RootIno)
	if attr.Revision != 11 || attr.Size != 245760 {
		t.Fatalf("initial intern = rev %d size %d", attr.Revision, attr.Size)
	}

	// Late updateRevision for rev 10 must not roll back size to 224415.
	nt.updateRevision(attr.Ino, 10, 224415)
	meta, ok := nt.metaOf(attr.Ino)
	if !ok || meta.revision != 11 || meta.size != 245760 {
		t.Fatalf("after stale updateRevision: ok=%v rev=%d size=%d, want rev=11 size=245760", ok, meta.revision, meta.size)
	}

	// Late intern for rev 10 must not roll back revision or size.
	late := nt.intern(client.V2MetaAttr{
		NodeID:   "n-1213",
		Kind:     client.V2MetaKindFile,
		Size:     224415,
		Revision: 10,
		Mode:     0o644,
	}, inofs.RootIno)
	if late.Revision != 11 || late.Size != 245760 {
		t.Fatalf("after stale intern: rev=%d size=%d, want rev=11 size=245760", late.Revision, late.Size)
	}

	// Legitimate truncate at a newer revision (rev 12) must still shrink size.
	shrunk := nt.intern(client.V2MetaAttr{
		NodeID:   "n-1213",
		Kind:     client.V2MetaKindFile,
		Size:     100,
		Revision: 12,
		Mode:     0o644,
	}, inofs.RootIno)
	if shrunk.Revision != 12 || shrunk.Size != 100 {
		t.Fatalf("after newer truncate intern: rev=%d size=%d, want rev=12 size=100", shrunk.Revision, shrunk.Size)
	}
}

func TestRemoteMapIdempotencyConflictError(t *testing.T) {
	raw := &client.V2MetaError{
		StatusCode: http.StatusConflict,
		Code:       client.V2MetaErrCodeIdempotencyConflict,
		Message:    "idempotency key reused with different payload",
	}
	mapped := mapError(raw)
	if !errors.Is(mapped, inofs.ErrIdempotencyConflict) {
		t.Fatalf("mapError(IDEMPOTENCY_CONFLICT) = %v, want ErrIdempotencyConflict", mapped)
	}
	if errors.Is(mapped, inofs.ErrInvalid) {
		t.Fatalf("mapError(IDEMPOTENCY_CONFLICT) must not match ErrInvalid: %v", mapped)
	}
	if errno := inofs.ToErrno(mapped); errno != syscall.EINVAL {
		t.Fatalf("ToErrno(ErrIdempotencyConflict) = %v, want EINVAL", errno)
	}
}

func TestRemoteIdempotentReplayRevisionAndCommitAttrIsolation(t *testing.T) {
	ctx := context.Background()

	t.Run("multi_batch_replay_never_advances_to_concurrent_writer_revision", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.mu.Lock()
		srv.caps.MaxBlockSize = 32
		srv.caps.ChunkWindowSize = 64
		srv.caps.MaxCommitWrites = 2
		srv.readPlanLimit = 64
		srv.mu.Unlock()

		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "multi-replay.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// Advance server past rev 2 (Writer B) with distinct size and payload.
		writerB := bytes.Repeat([]byte("B"), 140)
		writerBSize := int64(len(writerB))
		writerBAttr, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: writerB}}, &writerBSize)
		if err != nil || writerBAttr.Revision <= 2 {
			t.Fatalf("seed Writer B: attr=%+v err=%v", writerBAttr, err)
		}
		writerBRev := writerBAttr.Revision

		// Replay a 2-batch strict-CAS write from rev 1: batch 0 replays CommittedRevision=2,
		// so batch 1 MUST send ExpectedRevision=2 (NOT writerBRev!) and fail with ErrConflictRevision.
		var (
			mu        sync.Mutex
			allocReqs []client.V2MetaAllocWriteRequest
		)
		srv.hookMu.Lock()
		srv.beforeAllocWrite = func(w http.ResponseWriter, req client.V2MetaAllocWriteRequest) bool {
			mu.Lock()
			allocReqs = append(allocReqs, req)
			mu.Unlock()
			if req.IdempotencyKey == "wal-replay:b0" {
				writeJSON(w, http.StatusOK, client.V2MetaAllocWriteResponse{
					UploadID:          "up_replay_b0",
					CommittedRevision: 2,
				})
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		segs := []inofs.WriteSegment{
			{Offset: 0, Data: bytes.Repeat([]byte("X"), 8)},
			{Offset: 16, Data: bytes.Repeat([]byte("Y"), 8)},
			{Offset: 32, Data: bytes.Repeat([]byte("Z"), 8)},
		}
		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
			IdempotencyKey:   "wal-replay",
		})
		_, err = rfs.WriteSegments(strictCtx, attr.Ino, segs, nil)
		if !errors.Is(err, inofs.ErrConflictRevision) {
			t.Fatalf("multi-batch replay err = %v, want ErrConflictRevision", err)
		}

		mu.Lock()
		if len(allocReqs) != 2 {
			mu.Unlock()
			t.Fatalf("alloc-write count = %d, want 2 (%+v)", len(allocReqs), allocReqs)
		}
		if allocReqs[0].ExpectedRevision != 1 || allocReqs[1].ExpectedRevision != 2 {
			mu.Unlock()
			t.Fatalf("expected revisions = [%d, %d], want [1, 2]", allocReqs[0].ExpectedRevision, allocReqs[1].ExpectedRevision)
		}
		mu.Unlock()

		// nodeTable stays at writerBRev and Writer B's data is untouched.
		if meta, ok := rfs.nodes.metaOf(attr.Ino); !ok || meta.revision != writerBRev || meta.size != writerBSize {
			t.Fatalf("nodeTable after conflict = (ok=%v rev=%d size=%d), want (true %d %d)", ok, meta.revision, meta.size, writerBRev, writerBSize)
		}
		got := make([]byte, len(writerB))
		n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, got)
		if rerr != nil || n != len(writerB) || !bytes.Equal(got, writerB) {
			t.Fatalf("Writer B data corrupted: n=%d err=%v", n, rerr)
		}
	})

	t.Run("replay_getattr_error_still_returns_committed_revision", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "replay-getattr-err.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		srv.hookMu.Lock()
		srv.beforeAllocWrite = func(w http.ResponseWriter, req client.V2MetaAllocWriteRequest) bool {
			writeJSON(w, http.StatusOK, client.V2MetaAllocWriteResponse{
				UploadID:          "up_done",
				CommittedRevision: 2,
			})
			return true
		}
		srv.beforeGetAttr = func(w http.ResponseWriter, req client.V2MetaGetAttrRequest) bool {
			writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "unlinked later")
			return true
		}
		srv.hookMu.Unlock()

		payload := bytes.Repeat([]byte("A"), 96)
		sz := int64(len(payload))
		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
			IdempotencyKey:   "wal-err-getattr",
		})
		got, err := rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("WriteSegments replay with GetAttr error: %v", err)
		}
		if got.Ino != attr.Ino || got.Revision != 2 || got.Size != sz || got.Kind != inofs.KindRegular {
			t.Fatalf("replay attr = %+v, want ino=%d rev=2 size=%d kind=regular", got, attr.Ino, sz)
		}
	})

	t.Run("commit_write_nil_attr_returns_committed_revision_when_remote_moved_ahead", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "commit-nil-attr.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		// Commit succeeds at rev 2 with Attr==nil, and another writer immediately advances
		// server to rev 3 before the follow-up GetAttr executes.
		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			srv.mu.Lock()
			n := srv.nodes[nodeID]
			n.revision = 3
			n.data = bytes.Repeat([]byte("B"), 120)
			srv.mu.Unlock()
			writeJSON(w, http.StatusOK, client.V2MetaCommitWriteResponse{
				CommittedRevision: 2,
				Attr:              nil,
			})
			return true
		}
		srv.hookMu.Unlock()

		payload := bytes.Repeat([]byte("A"), 96)
		sz := int64(len(payload))
		committed, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("WriteSegments: %v", err)
		}
		if committed.Ino != attr.Ino || committed.Revision != 2 || committed.Size != sz {
			t.Fatalf("committed = (ino=%d rev=%d size=%d), want (%d 2 %d)", committed.Ino, committed.Revision, committed.Size, attr.Ino, sz)
		}
		if meta, ok := rfs.nodes.metaOf(attr.Ino); !ok || meta.revision != 3 || meta.size != 120 {
			t.Fatalf("nodeTable after commit-write nil attr = (ok=%v rev=%d size=%d), want (true 3 120)", ok, meta.revision, meta.size)
		}
	})

	t.Run("commit_write_attr_older_than_nodetable_returns_committed_revision", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "commit-older-attr.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		// Pre-advance nodeTable to rev 3 (simulating a concurrent GetAttr/SSE).
		rfs.nodes.intern(client.V2MetaAttr{
			NodeID:        nodeID,
			Kind:          client.V2MetaKindFile,
			Size:          150,
			Revision:      3,
			Mode:          0o644,
			StorageType:   "extent",
			ContentLayout: "extent",
		}, inofs.RootIno)

		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			writeJSON(w, http.StatusOK, client.V2MetaCommitWriteResponse{
				CommittedRevision: 2,
				Attr: &client.V2MetaAttr{
					NodeID:        nodeID,
					Kind:          client.V2MetaKindFile,
					Size:          96,
					Revision:      2,
					Mode:          0o644,
					StorageType:   "extent",
					ContentLayout: "extent",
				},
			})
			return true
		}
		srv.hookMu.Unlock()

		payload := bytes.Repeat([]byte("A"), 96)
		sz := int64(len(payload))
		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
		})
		committed, err := rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("WriteSegments: %v", err)
		}
		if committed.Revision != 2 || committed.Size != 96 {
			t.Fatalf("committed = (rev=%d size=%d), want (2 96)", committed.Revision, committed.Size)
		}
		if meta, ok := rfs.nodes.metaOf(attr.Ino); !ok || meta.revision != 3 || meta.size != 150 {
			t.Fatalf("nodeTable must stay at rev 3 size 150, got ok=%v rev=%d size=%d", ok, meta.revision, meta.size)
		}
	})
}

func TestRemoteTryPinInoAndAtomicLookupPinReceipt(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true, MaxNodes: 1})

	// Seed two files on server without keeping pins.
	for _, name := range []string{"a.txt", "b.txt"} {
		_, fh, err := rfs.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
		_ = fh.Release(ctx)
	}

	// Lookup A with receipt -> atomically pinned before returning; Lookup B must NOT evict A!
	receiptA := inofs.NewLookupPinReceipt()
	attrA, err := rfs.Lookup(inofs.WithLookupPin(ctx, receiptA), inofs.RootIno, "a.txt")
	if err != nil {
		t.Fatalf("Lookup a.txt: %v", err)
	}
	if _, err := rfs.Lookup(ctx, inofs.RootIno, "b.txt"); err != nil {
		t.Fatalf("Lookup b.txt: %v", err)
	}
	if _, err := rfs.GetAttr(ctx, attrA.Ino); err != nil {
		t.Fatalf("GetAttr(A) while pinned via receipt failed (evicted!): %v", err)
	}

	// Root is always pinnable; 0 is never pinnable.
	if !rfs.TryPinIno(inofs.RootIno) {
		t.Fatal("TryPinIno(RootIno) = false, want true")
	}
	if rfs.TryPinIno(0) {
		t.Fatal("TryPinIno(0) = true, want false")
	}

	// Release receipt pin on A -> next two unpinned lookups evict A cleanly, and TryPinIno(A) returns false.
	receiptA.ReleaseAll(rfs)
	if _, err := rfs.Lookup(ctx, inofs.RootIno, "b.txt"); err != nil {
		t.Fatalf("Lookup b.txt: %v", err)
	}
	_, fhC, err := rfs.Create(ctx, inofs.RootIno, "c.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create c.txt: %v", err)
	}
	_ = fhC.Release(ctx)
	if rfs.TryPinIno(attrA.Ino) {
		t.Fatalf("TryPinIno(evicted A=%d) = true, want false", attrA.Ino)
	}

	// Create with receipt acquires 2 pins: releasing the file handle still keeps the receipt pin live!
	receiptD := inofs.NewLookupPinReceipt()
	attrD, fhD, err := rfs.Create(inofs.WithLookupPin(ctx, receiptD), inofs.RootIno, "d.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create d.txt with receipt: %v", err)
	}
	_ = fhD.Release(ctx) // drops file-handle pin only; receipt pin must still protect D!
	if _, err := rfs.Lookup(ctx, inofs.RootIno, "b.txt"); err != nil {
		t.Fatalf("Lookup b.txt: %v", err)
	}
	if _, err := rfs.Lookup(ctx, inofs.RootIno, "c.txt"); err != nil {
		t.Fatalf("Lookup c.txt: %v", err)
	}
	if _, err := rfs.GetAttr(ctx, attrD.Ino); err != nil {
		t.Fatalf("GetAttr(D) failed after Release while receipt pin held: %v", err)
	}
	if !receiptD.Take(attrD.Ino) {
		t.Fatal("expected receiptD to record pin for D")
	}
	rfs.UnpinIno(attrD.Ino)
}

func TestRemoteDisambiguateUploadNotFound(t *testing.T) {
	ctx := context.Background()
	payload := bytes.Repeat([]byte("X"), 96) // > default mock InlineThreshold (64) -> extent path

	t.Run("commit_write_missing_upload_live_node_returns_stale", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "live.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, _ client.V2MetaCommitWriteRequest) bool {
			writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "node or upload not found")
			return true
		}
		srv.hookMu.Unlock()

		getAttrBefore := srv.getAttrCalls.Load()
		sz := int64(len(payload))
		_, err = rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if !errors.Is(err, inofs.ErrStale) {
			t.Fatalf("WriteSegments err = %v, want errors.Is(_, inofs.ErrStale)", err)
		}
		if errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("WriteSegments err = %v, must NOT match inofs.ErrNotFound for live node", err)
		}
		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 1 {
			t.Fatalf("expected 1 V2MetaGetAttr probe, got %d", got)
		}
		if got := srv.allocWriteCalls.Load(); got != 1 {
			t.Fatalf("expected 1 alloc-write attempt (no retry on missing upload), got %d", got)
		}
	})

	t.Run("commit_write_missing_upload_getattr_503_not_errnotfound", func(t *testing.T) {
		cases := []struct {
			name   string
			code   string
			errno  int
			strict bool
		}{
			{name: "errno11_unavailable", code: "UNAVAILABLE", errno: 11, strict: false},
			{name: "errno0_service_unavailable_strict", code: "SERVICE_UNAVAILABLE", errno: 0, strict: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := newMockV2Server(t)
				rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

				attr, fh, err := rfs.Create(ctx, inofs.RootIno, "probe503.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
				if err != nil {
					t.Fatalf("Create: %v", err)
				}
				_ = fh.Release(ctx)
				nodeID, _ := rfs.ResolveNodeID(attr.Ino)

				srv.hookMu.Lock()
				srv.beforeCommitWrite = func(w http.ResponseWriter, _ client.V2MetaCommitWriteRequest) bool {
					writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "node or upload not found")
					return true
				}
				srv.beforeGetAttr = func(w http.ResponseWriter, req client.V2MetaGetAttrRequest) bool {
					if req.NodeID == nodeID {
						writeV2Err(w, http.StatusServiceUnavailable, tc.code, tc.errno, "backend unavailable")
						return true
					}
					return false
				}
				srv.hookMu.Unlock()

				wctx := ctx
				if tc.strict {
					wctx = inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
						ExpectedRevision: attr.Revision,
						Strict:           true,
						IdempotencyKey:   "idem-503",
					})
				}
				getAttrBefore := srv.getAttrCalls.Load()
				sz := int64(len(payload))
				_, err = rfs.WriteSegments(wctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
				if err == nil {
					t.Fatal("WriteSegments = nil, want non-nil error")
				}
				if errors.Is(err, inofs.ErrNotFound) {
					t.Fatalf("WriteSegments err = %v, must NOT match inofs.ErrNotFound when getattr fails with 503", err)
				}
				if got := srv.getAttrCalls.Load() - getAttrBefore; got < 1 {
					t.Fatalf("expected >= 1 V2MetaGetAttr probe, got %d", got)
				}
				if got := srv.allocWriteCalls.Load(); got != 1 {
					t.Fatalf("expected 1 alloc-write attempt (no retry), got %d", got)
				}
			})
		}
	})

	t.Run("commit_write_real_deleted_node_returns_not_found", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "deleted.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, _ client.V2MetaCommitWriteRequest) bool {
			srv.mu.Lock()
			delete(srv.nodes, nodeID)
			srv.mu.Unlock()
			writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "node or upload not found")
			return true
		}
		srv.hookMu.Unlock()

		getAttrBefore := srv.getAttrCalls.Load()
		sz := int64(len(payload))
		_, err = rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("WriteSegments err = %v, want errors.Is(_, inofs.ErrNotFound)", err)
		}
		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 1 {
			t.Fatalf("expected 1 V2MetaGetAttr confirmation probe, got %d", got)
		}
	})

	t.Run("alloc_write_refresh_missing_upload_live_node_returns_stale", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "refresh-live.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		srv.expirePutOnce.Store(1)
		srv.hookMu.Lock()
		srv.beforeAllocWriteRefresh = func(w http.ResponseWriter, _ client.V2MetaAllocWriteRefreshRequest) bool {
			writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "node or upload not found")
			return true
		}
		srv.hookMu.Unlock()

		getAttrBefore := srv.getAttrCalls.Load()
		sz := int64(len(payload))
		_, err = rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if !errors.Is(err, inofs.ErrStale) {
			t.Fatalf("WriteSegments err = %v, want errors.Is(_, inofs.ErrStale)", err)
		}
		if errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("WriteSegments err = %v, must NOT match inofs.ErrNotFound for live node", err)
		}
		if got := srv.refreshCalls.Load(); got != 1 {
			t.Fatalf("expected 1 refresh call, got %d", got)
		}
		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 1 {
			t.Fatalf("expected 1 V2MetaGetAttr probe, got %d", got)
		}
	})

	t.Run("alloc_write_refresh_missing_upload_getattr_503_not_errnotfound", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "refresh-503.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		srv.expirePutOnce.Store(1)
		srv.hookMu.Lock()
		srv.beforeAllocWriteRefresh = func(w http.ResponseWriter, _ client.V2MetaAllocWriteRefreshRequest) bool {
			writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "node or upload not found")
			return true
		}
		srv.beforeGetAttr = func(w http.ResponseWriter, req client.V2MetaGetAttrRequest) bool {
			if req.NodeID == nodeID {
				writeV2Err(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", 0, "backend unavailable")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		sz := int64(len(payload))
		_, err = rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err == nil {
			t.Fatal("WriteSegments = nil, want non-nil error")
		}
		if errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("WriteSegments err = %v, must NOT match inofs.ErrNotFound when getattr fails with 503", err)
		}
		if got := srv.allocWriteCalls.Load(); got != 1 {
			t.Fatalf("expected 1 alloc-write attempt (no retry), got %d", got)
		}
	})

	t.Run("alloc_write_refresh_real_deleted_node_returns_not_found", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "refresh-deleted.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		srv.expirePutOnce.Store(1)
		srv.hookMu.Lock()
		srv.beforeAllocWriteRefresh = func(w http.ResponseWriter, _ client.V2MetaAllocWriteRefreshRequest) bool {
			srv.mu.Lock()
			delete(srv.nodes, nodeID)
			srv.mu.Unlock()
			writeV2Err(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "node or upload not found")
			return true
		}
		srv.hookMu.Unlock()

		sz := int64(len(payload))
		_, err = rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("WriteSegments err = %v, want errors.Is(_, inofs.ErrNotFound)", err)
		}
	})

	t.Run("inline_commit_write_deleted_node_returns_not_found_directly", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "inline-deleted.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		srv.mu.Lock()
		delete(srv.nodes, nodeID)
		srv.mu.Unlock()

		getAttrBefore := srv.getAttrCalls.Load()
		inlineData := []byte("small")
		sz := int64(len(inlineData))
		_, err = rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: inlineData}}, &sz)
		if !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("inline WriteSegments err = %v, want errors.Is(_, inofs.ErrNotFound)", err)
		}
		if got := srv.getAttrCalls.Load() - getAttrBefore; got != 0 {
			t.Fatalf("inline commit-write should not issue extra V2MetaGetAttr probe, got %d", got)
		}
	})
}

func TestRemoteBatchCreateDeferredMtime(t *testing.T) {
	ctx := context.Background()

	t.Run("auto_stamped_mtime_skips_post_write_setattr", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		var (
			mu        sync.Mutex
			batchReqs []client.V2MetaBatchCreateRequest
		)
		srv.hookMu.Lock()
		srv.onBatchCreate = func(req client.V2MetaBatchCreateRequest) {
			mu.Lock()
			batchReqs = append(batchReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		payload := bytes.Repeat([]byte("A"), 96) // > InlineThreshold (64) -> deferred WriteSegments
		stamp := time.UnixMilli(1700000123456)
		results, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{{
			ParentIno:     inofs.RootIno,
			Name:          "deferred-auto.bin",
			Kind:          inofs.KindRegular,
			Mode:          0o644,
			Exclusive:     true,
			Data:          payload,
			Mtime:         &stamp,
			MtimeExplicit: false,
		}})
		if err != nil {
			t.Fatalf("BatchCreate: %v", err)
		}
		if len(results) != 1 || results[0].Err != nil {
			t.Fatalf("BatchCreate results = %+v, want 1 ok result", results)
		}

		mu.Lock()
		if len(batchReqs) != 1 || len(batchReqs[0].Items) != 1 {
			mu.Unlock()
			t.Fatalf("captured batch-create requests = %+v, want 1 item", batchReqs)
		}
		wireMtime := batchReqs[0].Items[0].MtimeMs
		mu.Unlock()
		if wireMtime == nil || *wireMtime != stamp.UnixMilli() {
			t.Fatalf("wire.MtimeMs = %v, want %d", wireMtime, stamp.UnixMilli())
		}
		if got := srv.extentCommitCalls.Load(); got != 1 {
			t.Fatalf("extentCommitCalls = %d, want 1", got)
		}
		if got := srv.setAttrCalls.Load(); got != 0 {
			t.Fatalf("setAttrCalls = %d, want 0 for non-explicit mtime", got)
		}

		buf := make([]byte, len(payload))
		n, err := rfs.ReadAt(ctx, results[0].Attr.Ino, 0, buf)
		if err != nil || n != len(payload) || !bytes.Equal(buf, payload) {
			t.Fatalf("ReadAt deferred-auto.bin = (%d, %v), want %d matching bytes", n, err, len(payload))
		}
	})

	t.Run("explicit_mtime_folds_into_commit_write_without_extra_setattr", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		var (
			mu         sync.Mutex
			batchReqs  []client.V2MetaBatchCreateRequest
			commitReqs []client.V2MetaCommitWriteRequest
		)
		srv.hookMu.Lock()
		srv.onBatchCreate = func(req client.V2MetaBatchCreateRequest) {
			mu.Lock()
			batchReqs = append(batchReqs, req)
			mu.Unlock()
		}
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			mu.Lock()
			commitReqs = append(commitReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		payload := bytes.Repeat([]byte("B"), 96) // > InlineThreshold (64) -> deferred WriteSegments
		explicitMtime := time.UnixMilli(1690000654321)
		results, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{{
			ParentIno:     inofs.RootIno,
			Name:          "deferred-explicit.bin",
			Kind:          inofs.KindRegular,
			Mode:          0o644,
			Exclusive:     true,
			Data:          payload,
			Mtime:         &explicitMtime,
			MtimeExplicit: true,
		}})
		if err != nil {
			t.Fatalf("BatchCreate: %v", err)
		}
		if len(results) != 1 || results[0].Err != nil {
			t.Fatalf("BatchCreate results = %+v, want 1 ok result", results)
		}

		mu.Lock()
		if len(batchReqs) != 1 || len(batchReqs[0].Items) != 1 {
			mu.Unlock()
			t.Fatalf("captured batch-create requests = %+v, want 1 item", batchReqs)
		}
		wireMtime := batchReqs[0].Items[0].MtimeMs
		capturedCommits := append([]client.V2MetaCommitWriteRequest(nil), commitReqs...)
		mu.Unlock()

		if wireMtime == nil || *wireMtime != explicitMtime.UnixMilli() {
			t.Fatalf("wire.MtimeMs = %v, want %d", wireMtime, explicitMtime.UnixMilli())
		}
		if got := srv.extentCommitCalls.Load(); got != 1 {
			t.Fatalf("extentCommitCalls = %d, want 1", got)
		}
		if len(capturedCommits) != 1 || capturedCommits[0].MtimeMs == nil || *capturedCommits[0].MtimeMs != explicitMtime.UnixMilli() {
			t.Fatalf("captured commit-write requests = %+v, want 1 with MtimeMs=%d", capturedCommits, explicitMtime.UnixMilli())
		}
		if got := srv.setAttrCalls.Load(); got != 0 {
			t.Fatalf("setAttrCalls = %d, want 0 when commit-write honors mtime_ms", got)
		}
		if got := results[0].Attr.Mtime.UnixMilli(); got != explicitMtime.UnixMilli() {
			t.Fatalf("returned attr Mtime = %d, want %d", got, explicitMtime.UnixMilli())
		}

		buf := make([]byte, len(payload))
		n, err := rfs.ReadAt(ctx, results[0].Attr.Ino, 0, buf)
		if err != nil || n != len(payload) || !bytes.Equal(buf, payload) {
			t.Fatalf("ReadAt deferred-explicit.bin = (%d, %v), want %d matching bytes", n, err, len(payload))
		}
	})

	t.Run("explicit_mtime_falls_back_to_setattr_on_legacy_server", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.ignoreCommitMtime = true
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		var (
			mu          sync.Mutex
			setAttrReqs []client.V2MetaSetAttrRequest
		)
		srv.hookMu.Lock()
		srv.onSetAttr = func(req client.V2MetaSetAttrRequest) {
			mu.Lock()
			setAttrReqs = append(setAttrReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		payload := bytes.Repeat([]byte("C"), 96)
		explicitMtime := time.UnixMilli(1690000654321)
		results, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{{
			ParentIno:     inofs.RootIno,
			Name:          "deferred-legacy.bin",
			Kind:          inofs.KindRegular,
			Mode:          0o644,
			Exclusive:     true,
			Data:          payload,
			Mtime:         &explicitMtime,
			MtimeExplicit: true,
		}})
		if err != nil || len(results) != 1 || results[0].Err != nil {
			t.Fatalf("BatchCreate legacy = (%+v, %v)", results, err)
		}
		if got := srv.setAttrCalls.Load(); got != 1 {
			t.Fatalf("setAttrCalls = %d, want 1 fallback when server ignores commit-write mtime_ms", got)
		}
		mu.Lock()
		capturedSetAttrs := append([]client.V2MetaSetAttrRequest(nil), setAttrReqs...)
		mu.Unlock()
		if len(capturedSetAttrs) != 1 || capturedSetAttrs[0].MtimeMs == nil || *capturedSetAttrs[0].MtimeMs != explicitMtime.UnixMilli() {
			t.Fatalf("captured SetAttr requests = %+v, want 1 with MtimeMs=%d", capturedSetAttrs, explicitMtime.UnixMilli())
		}
		if got := results[0].Attr.Mtime.UnixMilli(); got != explicitMtime.UnixMilli() {
			t.Fatalf("returned attr Mtime = %d, want %d", got, explicitMtime.UnixMilli())
		}
	})
}

func TestRemoteOpMetricClassification(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)

	var (
		mu  sync.Mutex
		ops []string
	)
	takeCounts := func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		counts := make(map[string]int, len(ops))
		for _, op := range ops {
			counts[op]++
		}
		ops = ops[:0]
		return counts
	}

	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive: true,
		OnRemoteOp: func(name string, _ error, _ time.Duration, _ uint64) {
			mu.Lock()
			ops = append(ops, name)
			mu.Unlock()
		},
	})
	// Discard Start() stat ops.
	takeCounts()

	// 1. Regular-file Create emits "write", not "mutation".
	fAttr, fh, err := rfs.Create(ctx, inofs.RootIno, "created.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	_ = fh.Release(ctx)
	counts := takeCounts()
	if counts["write"] != 1 || counts["mutation"] != 0 {
		t.Fatalf("Create ops = %v, want write=1 mutation=0", counts)
	}

	// 2. Create layout-conflict retry also emits "write", not "mutation".
	srv.seedSparseExtent("root", "existing-ext.bin", 128, map[int64][]byte{0: bytes.Repeat([]byte("E"), 32)})
	_, fhExt, err := rfs.Create(ctx, inofs.RootIno, "existing-ext.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create layout-conflict retry: %v", err)
	}
	_ = fhExt.Release(ctx)
	counts = takeCounts()
	if counts["write"] != 2 || counts["mutation"] != 0 {
		t.Fatalf("Create layout-conflict ops = %v, want write=2 mutation=0", counts)
	}

	// 3. Regular-file BatchCreate (explicit KindRegular, empty default Kind, and mixed file+dir) emits "write".
	bres, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{
		{ParentIno: inofs.RootIno, Name: "batch-reg.txt", Kind: inofs.KindRegular, Mode: 0o644, Exclusive: true, Data: []byte("abc")},
		{ParentIno: inofs.RootIno, Name: "batch-default.txt", Mode: 0o644, Exclusive: true, Data: []byte("def")},
		{ParentIno: inofs.RootIno, Name: "batch-mixed-dir", Kind: inofs.KindDir, Mode: 0o755},
	})
	if err != nil {
		t.Fatalf("BatchCreate regular/mixed: %v", err)
	}
	for i, r := range bres {
		if r.Err != nil {
			t.Fatalf("BatchCreate regular/mixed[%d]: %v", i, r.Err)
		}
	}
	counts = takeCounts()
	if counts["write"] != 1 || counts["mutation"] != 0 {
		t.Fatalf("regular-file BatchCreate ops = %v, want write=1 mutation=0", counts)
	}

	// 4. Directory-only BatchCreate emits "mutation", not "write".
	dirRes, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{
		{ParentIno: inofs.RootIno, Name: "dir-only-1", Kind: inofs.KindDir, Mode: 0o755},
		{ParentIno: inofs.RootIno, Name: "dir-only-2", Kind: inofs.KindDir, Mode: 0o755},
	})
	if err != nil {
		t.Fatalf("BatchCreate dir-only: %v", err)
	}
	for i, r := range dirRes {
		if r.Err != nil {
			t.Fatalf("BatchCreate dir-only[%d]: %v", i, r.Err)
		}
	}
	counts = takeCounts()
	if counts["mutation"] != 1 || counts["write"] != 0 {
		t.Fatalf("dir-only BatchCreate ops = %v, want mutation=1 write=0", counts)
	}

	// 5. Mkdir emits "mutation".
	if _, err := rfs.Mkdir(ctx, inofs.RootIno, "mk-dir", 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	counts = takeCounts()
	if counts["mutation"] != 1 || counts["write"] != 0 {
		t.Fatalf("Mkdir ops = %v, want mutation=1 write=0", counts)
	}

	// 6. SetAttr emits "mutation".
	mode := uint32(0o600)
	if _, err := rfs.SetAttr(ctx, fAttr.Ino, inofs.SetAttrRequest{Mode: &mode}); err != nil {
		t.Fatalf("SetAttr: %v", err)
	}
	counts = takeCounts()
	if counts["mutation"] != 1 || counts["write"] != 0 {
		t.Fatalf("SetAttr ops = %v, want mutation=1 write=0", counts)
	}

	// 7. Rename emits "mutation" (plus pre-lookup "stat"), not "write".
	if err := rfs.Rename(ctx, inofs.RootIno, "created.txt", inofs.RootIno, "renamed.txt", 0); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	counts = takeCounts()
	if counts["mutation"] != 1 || counts["write"] != 0 {
		t.Fatalf("Rename ops = %v, want mutation=1 write=0", counts)
	}

	// 8. Unlink emits "mutation".
	if err := rfs.Unlink(ctx, inofs.RootIno, "renamed.txt"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	counts = takeCounts()
	if counts["mutation"] != 1 || counts["write"] != 0 {
		t.Fatalf("Unlink ops = %v, want mutation=1 write=0", counts)
	}
}

func TestRemoteCommitWriteMtimePropagation(t *testing.T) {
	ctx := context.Background()

	t.Run("replace_inline_patch_inline_and_patch_extent", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		var (
			mu         sync.Mutex
			commitReqs []client.V2MetaCommitWriteRequest
		)
		srv.hookMu.Lock()
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			mu.Lock()
			commitReqs = append(commitReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "mtime-file.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		// 1. replace_inline propagates millisecond-precision MtimeMs and returns matching Attr.Mtime.
		mt1 := time.UnixMilli(1700000111222)
		payload1 := []byte("hello-inline")
		sz1 := int64(len(payload1))
		got1, err := rfs.WriteSegments(
			inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt1}),
			attr.Ino,
			[]inofs.WriteSegment{{Offset: 0, Data: payload1}},
			&sz1,
		)
		if err != nil {
			t.Fatalf("replace_inline WriteSegments: %v", err)
		}
		if got1.Mtime.UnixMilli() != mt1.UnixMilli() {
			t.Fatalf("replace_inline attr.Mtime = %d, want %d", got1.Mtime.UnixMilli(), mt1.UnixMilli())
		}

		// 2. patch_inline propagates millisecond-precision MtimeMs and returns matching Attr.Mtime.
		mt2 := time.UnixMilli(1700000222333)
		got2, err := rfs.WriteSegments(
			inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt2}),
			attr.Ino,
			[]inofs.WriteSegment{{Offset: 6, Data: []byte("PATCH!")}},
			nil,
		)
		if err != nil {
			t.Fatalf("patch_inline WriteSegments: %v", err)
		}
		if got2.Mtime.UnixMilli() != mt2.UnixMilli() {
			t.Fatalf("patch_inline attr.Mtime = %d, want %d", got2.Mtime.UnixMilli(), mt2.UnixMilli())
		}

		// 3. patch_extent (> InlineThreshold 64) propagates MtimeMs and returns matching Attr.Mtime.
		mt3 := time.UnixMilli(1700000333444)
		payload3 := bytes.Repeat([]byte("E"), 96)
		sz3 := int64(len(payload3))
		got3, err := rfs.WriteSegments(
			inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt3}),
			attr.Ino,
			[]inofs.WriteSegment{{Offset: 0, Data: payload3}},
			&sz3,
		)
		if err != nil {
			t.Fatalf("patch_extent WriteSegments: %v", err)
		}
		if got3.Mtime.UnixMilli() != mt3.UnixMilli() {
			t.Fatalf("patch_extent attr.Mtime = %d, want %d", got3.Mtime.UnixMilli(), mt3.UnixMilli())
		}
		statAfter, err := rfs.GetAttr(ctx, attr.Ino)
		if err != nil || statAfter.Mtime.UnixMilli() != mt3.UnixMilli() {
			t.Fatalf("GetAttr after patch_extent = (%d, %v), want %d", statAfter.Mtime.UnixMilli(), err, mt3.UnixMilli())
		}

		// 4. Epoch-zero mtime_ms=0 is preserved (not ignored as missing), while omitted mtime_ms keeps cached mtime.
		mtZero := time.UnixMilli(0)
		gotZero, err := rfs.WriteSegments(
			inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mtZero}),
			attr.Ino,
			[]inofs.WriteSegment{{Offset: 0, Data: payload3}},
			&sz3,
		)
		if err != nil {
			t.Fatalf("epoch-zero patch_extent WriteSegments: %v", err)
		}
		if gotZero.Mtime.IsZero() || gotZero.Mtime.UnixMilli() != 0 {
			t.Fatalf("epoch-zero attr.Mtime = %v (ms=%d), want Unix epoch 0", gotZero.Mtime, gotZero.Mtime.UnixMilli())
		}
		statZero, err := rfs.GetAttr(ctx, attr.Ino)
		if err != nil || statZero.Mtime.IsZero() || statZero.Mtime.UnixMilli() != 0 {
			t.Fatalf("GetAttr after epoch-zero commit = (%v, %v), want Unix epoch 0", statZero.Mtime, err)
		}

		// Verify V2MetaAttr JSON presence distinction between "mtime_ms":0 and omitted "mtime_ms".
		var decZero, decOmit client.V2MetaAttr
		if err := json.Unmarshal([]byte(`{"node_id":"n1","kind":"file","mtime_ms":0}`), &decZero); err != nil {
			t.Fatalf("unmarshal zero mtime_ms: %v", err)
		}
		if !decZero.HasMtimeMs || decZero.MtimeMs != 0 {
			t.Fatalf("decZero = %+v, want HasMtimeMs=true MtimeMs=0", decZero)
		}
		if err := json.Unmarshal([]byte(`{"node_id":"n1","kind":"file"}`), &decOmit); err != nil {
			t.Fatalf("unmarshal omitted mtime_ms: %v", err)
		}
		if decOmit.HasMtimeMs || decOmit.MtimeMs != 0 {
			t.Fatalf("decOmit = %+v, want HasMtimeMs=false MtimeMs=0", decOmit)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(commitReqs) != 4 {
			t.Fatalf("commit-write calls = %d, want 4", len(commitReqs))
		}
		wantModes := []string{client.V2MetaCommitReplaceInline, client.V2MetaCommitPatchInline, client.V2MetaCommitPatchExtent, client.V2MetaCommitPatchExtent}
		wantMtimes := []int64{mt1.UnixMilli(), mt2.UnixMilli(), mt3.UnixMilli(), 0}
		for i := range wantModes {
			if commitReqs[i].Mode != wantModes[i] {
				t.Fatalf("commitReqs[%d].Mode = %q, want %q", i, commitReqs[i].Mode, wantModes[i])
			}
			if commitReqs[i].MtimeMs == nil || *commitReqs[i].MtimeMs != wantMtimes[i] {
				t.Fatalf("commitReqs[%d].MtimeMs = %v, want %d", i, commitReqs[i].MtimeMs, wantMtimes[i])
			}
		}
	})

	t.Run("nil_zero_and_negative_mtime_omitted", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		var (
			mu         sync.Mutex
			commitReqs []client.V2MetaCommitWriteRequest
		)
		srv.hookMu.Lock()
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			mu.Lock()
			commitReqs = append(commitReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "omit-mtime.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		zeroTime := time.Time{}
		negTime := time.UnixMilli(-100)
		for i, mt := range []*time.Time{nil, &zeroTime, &negTime} {
			data := []byte(fmt.Sprintf("v%d", i))
			sz := int64(len(data))
			if _, err := rfs.WriteSegments(
				inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: mt}),
				attr.Ino,
				[]inofs.WriteSegment{{Offset: 0, Data: data}},
				&sz,
			); err != nil {
				t.Fatalf("case %d WriteSegments: %v", i, err)
			}
		}

		mu.Lock()
		defer mu.Unlock()
		if len(commitReqs) != 3 {
			t.Fatalf("commitReqs = %d, want 3", len(commitReqs))
		}
		for i, req := range commitReqs {
			if req.MtimeMs != nil {
				t.Fatalf("case %d sent unexpected MtimeMs=%d", i, *req.MtimeMs)
			}
		}
	})

	t.Run("truncate_only_forwards_cas_mtime", func(t *testing.T) {
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "trunc-mtime.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		want := time.UnixMilli(1700000444555)
		zeroSz := int64(0)
		got, err := rfs.WriteSegments(
			inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &want}),
			attr.Ino,
			nil,
			&zeroSz,
		)
		if err != nil {
			t.Fatalf("truncate WriteSegments: %v", err)
		}
		if got.Mtime.UnixMilli() != want.UnixMilli() {
			t.Fatalf("truncate attr.Mtime = %d, want %d", got.Mtime.UnixMilli(), want.UnixMilli())
		}
	})
}

func TestRemotePutBlocksParallelHardening(t *testing.T) {
	ctx := context.Background()

	makeBlock := func(baseURL, label string, data []byte) (client.V2MetaWriteBlock, []byte) {
		sum := sha256.Sum256(data)
		sha := hex.EncodeToString(sum[:])
		return client.V2MetaWriteBlock{
			SHA256:   sha,
			Size:     int64(len(data)),
			BlockKey: "x/" + sha,
			URL:      baseURL + "/put/" + label,
		}, data
	}

	// 1. Recovering from transient 503/SlowDown, EOF, and per-request client timeout on
	// separate blocks in parallel without cancelling healthy sibling blocks.
	t.Run("recover_503_eof_timeout_without_cancelling_siblings", func(t *testing.T) {
		var (
			mu          sync.Mutex
			attempts    = make(map[string]int)
			uploaded    = make(map[string][]byte)
			siblingCanc atomic.Bool
		)
		first503Sent := make(chan struct{})
		var first503Once sync.Once

		s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			label := strings.TrimPrefix(r.URL.Path, "/put/")
			mu.Lock()
			attempts[label]++
			att := attempts[label]
			mu.Unlock()

			switch label {
			case "blk-503":
				if att == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code></Error>")
					first503Once.Do(func() { close(first503Sent) })
					return
				}
			case "blk-eof":
				if att == 1 {
					if hj, ok := w.(http.Hijacker); ok {
						if conn, _, herr := hj.Hijack(); herr == nil {
							_ = conn.Close()
							return
						}
					}
					w.WriteHeader(http.StatusBadGateway)
					return
				}
			case "blk-timeout":
				if att == 1 {
					select {
					case <-time.After(160 * time.Millisecond):
					case <-r.Context().Done():
					}
					return
				}
			case "blk-sibling":
				// Remain in-flight until blk-503 has returned its first 503 error;
				// sibling context MUST stay active rather than getting canceled.
				select {
				case <-first503Sent:
				case <-r.Context().Done():
					siblingCanc.Store(true)
					return
				}
			}

			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			uploaded[label] = body
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		defer s3Srv.Close()

		c := client.New(s3Srv.URL, "key")
		rfs, err := New(Config{
			Client:            c,
			Exclusive:         true,
			UploadConcurrency: 4,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		rfs.testReqTimeout = 80 * time.Millisecond

		b503, p503 := makeBlock(s3Srv.URL, "blk-503", bytes.Repeat([]byte("1"), 16))
		bEOF, pEOF := makeBlock(s3Srv.URL, "blk-eof", bytes.Repeat([]byte("2"), 16))
		bTO, pTO := makeBlock(s3Srv.URL, "blk-timeout", bytes.Repeat([]byte("3"), 16))
		bSib, pSib := makeBlock(s3Srv.URL, "blk-sibling", bytes.Repeat([]byte("4"), 16))

		payloads := map[string][]byte{
			b503.SHA256: p503,
			bEOF.SHA256: pEOF,
			bTO.SHA256:  pTO,
			bSib.SHA256: pSib,
		}
		expired, err := rfs.putBlocksParallel(ctx, []client.V2MetaWriteBlock{b503, bEOF, bTO, bSib}, payloads)
		if err != nil || len(expired) != 0 {
			t.Fatalf("putBlocksParallel = (expired=%v, err=%v), want (nil, nil)", expired, err)
		}
		if siblingCanc.Load() {
			t.Fatal("healthy sibling block was unexpectedly canceled during transient retry")
		}

		mu.Lock()
		defer mu.Unlock()
		if attempts["blk-sibling"] != 1 {
			t.Fatalf("blk-sibling attempts = %d, want 1", attempts["blk-sibling"])
		}
		for _, lbl := range []string{"blk-503", "blk-eof", "blk-timeout"} {
			if attempts[lbl] != 2 {
				t.Fatalf("%s attempts = %d, want 2", lbl, attempts[lbl])
			}
		}
		if !bytes.Equal(uploaded["blk-503"], p503) ||
			!bytes.Equal(uploaded["blk-eof"], pEOF) ||
			!bytes.Equal(uploaded["blk-timeout"], pTO) ||
			!bytes.Equal(uploaded["blk-sibling"], pSib) {
			t.Fatalf("uploaded payloads mismatch: %v", uploaded)
		}
	})

	// 2. Non-retryable 403 aborts immediately on attempt 1 without retrying in place.
	t.Run("aborts_fast_on_non_retryable_403", func(t *testing.T) {
		var calls403 atomic.Int32
		s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/blk-403") {
				calls403.Add(1)
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		}))
		defer s3Srv.Close()

		rfs, err := New(Config{
			Client:            client.New(s3Srv.URL, "key"),
			Exclusive:         true,
			UploadConcurrency: 2,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		b403, p403 := makeBlock(s3Srv.URL, "blk-403", []byte("forbidden-block"))
		bOK, pOK := makeBlock(s3Srv.URL, "blk-ok", []byte("allowed-block"))
		expired, err := rfs.putBlocksParallel(ctx, []client.V2MetaWriteBlock{b403, bOK}, map[string][]byte{
			b403.SHA256: p403,
			bOK.SHA256:  pOK,
		})
		if err == nil {
			t.Fatal("expected 403 error, got nil")
		}
		if calls403.Load() != 1 {
			t.Fatalf("403 PUT attempts = %d, want 1 (no per-block retries)", calls403.Load())
		}
		if len(expired) != 1 || expired[0] != b403.SHA256 {
			t.Fatalf("expiredSHAs = %v, want [%s]", expired, b403.SHA256)
		}
	})

	// 3. Non-retryable 400 aborts fast AND cancels in-flight sibling uploads.
	t.Run("aborts_fast_and_cancels_siblings_on_400", func(t *testing.T) {
		var (
			calls400    atomic.Int32
			sibCanceled atomic.Bool
		)
		sibStarted := make(chan struct{})
		sibDone := make(chan struct{})
		releaseHandler := make(chan struct{})
		s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if strings.HasSuffix(r.URL.Path, "/blk-400") {
				<-sibStarted
				calls400.Add(1)
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, "<Error><Code>InvalidArgument</Code></Error>")
				return
			}
			close(sibStarted)
			defer close(sibDone)
			select {
			case <-r.Context().Done():
				sibCanceled.Store(true)
			case <-releaseHandler:
			}
		}))
		defer func() {
			close(releaseHandler)
			s3Srv.Close()
		}()

		rfs, err := New(Config{
			Client:            client.New(s3Srv.URL, "key"),
			Exclusive:         true,
			UploadConcurrency: 2,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		b400, p400 := makeBlock(s3Srv.URL, "blk-400", []byte("bad-request-block"))
		bSib, pSib := makeBlock(s3Srv.URL, "blk-sib", []byte("sibling-block"))
		expired, err := rfs.putBlocksParallel(ctx, []client.V2MetaWriteBlock{b400, bSib}, map[string][]byte{
			b400.SHA256: p400,
			bSib.SHA256: pSib,
		})
		if err == nil || len(expired) != 0 {
			t.Fatalf("putBlocksParallel 400 = (expired=%v, err=%v), want hard error", expired, err)
		}
		if calls400.Load() != 1 {
			t.Fatalf("400 PUT attempts = %d, want 1", calls400.Load())
		}
		select {
		case <-sibDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for sibling handler cancellation")
		}
		if !sibCanceled.Load() {
			t.Fatal("expected sibling PUT to be canceled on non-retryable 400")
		}
	})

	// 4. Caller ctx cancel aborts fast both before start and mid-retry.
	t.Run("aborts_fast_on_caller_ctx_cancel", func(t *testing.T) {
		var calls atomic.Int32
		hit503 := make(chan struct{}, 1)
		s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				select {
				case hit503 <- struct{}{}:
				default:
				}
			}
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer s3Srv.Close()

		rfs, err := New(Config{
			Client:            client.New(s3Srv.URL, "key"),
			Exclusive:         true,
			UploadConcurrency: 2,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		b1, p1 := makeBlock(s3Srv.URL, "blk-cancel-1", []byte("cancel-block-1"))
		b2, p2 := makeBlock(s3Srv.URL, "blk-cancel-2", []byte("cancel-block-2"))

		// Pre-canceled ctx performs 0 PUTs and returns context.Canceled.
		preCanceled, preCancel := context.WithCancel(ctx)
		preCancel()
		if _, err := rfs.putBlocksParallel(preCanceled, []client.V2MetaWriteBlock{b1, b2}, map[string][]byte{
			b1.SHA256: p1,
			b2.SHA256: p2,
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled putBlocksParallel err = %v, want context.Canceled", err)
		}
		if calls.Load() != 0 {
			t.Fatalf("pre-canceled calls = %d, want 0", calls.Load())
		}

		// Cancel while waiting on Retry-After backoff: aborts well before 1s.
		runCtx, cancelRun := context.WithCancel(ctx)
		go func() {
			<-hit503
			time.Sleep(20 * time.Millisecond)
			cancelRun()
		}()
		start := time.Now()
		_, err = rfs.putBlocksParallel(runCtx, []client.V2MetaWriteBlock{b1, b2}, map[string][]byte{
			b1.SHA256: p1,
			b2.SHA256: p2,
		})
		elapsed := time.Since(start)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled putBlocksParallel err = %v, want context.Canceled", err)
		}
		if elapsed >= 500*time.Millisecond {
			t.Fatalf("canceled putBlocksParallel took %v, want fast abort", elapsed)
		}
	})

	// 5. alloc-write and commit-write retry on per-request DeadlineExceeded while preserving IdempotencyKey.
	t.Run("alloc_and_commit_retry_on_per_request_timeout", func(t *testing.T) {
		srv := newMockV2Server(t)
		c := client.New(srv.srv.URL, "test-key")
		rfs, err := New(Config{
			Client:    c,
			Exclusive: true,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		rfs.testReqTimeout = 60 * time.Millisecond
		if err := rfs.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = rfs.Stop(context.Background()) })

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "timeout-extent.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		var (
			mu         sync.Mutex
			idemKeys   []string
			allocSlow  atomic.Int32
			commitSlow atomic.Int32
		)
		srv.hookMu.Lock()
		srv.beforeAllocWrite = func(w http.ResponseWriter, req client.V2MetaAllocWriteRequest) bool {
			mu.Lock()
			idemKeys = append(idemKeys, req.IdempotencyKey)
			mu.Unlock()
			if allocSlow.Add(1) == 1 {
				time.Sleep(110 * time.Millisecond)
				return true
			}
			return false
		}
		srv.beforeCommitWrite = func(w http.ResponseWriter, req client.V2MetaCommitWriteRequest) bool {
			if req.Mode == client.V2MetaCommitPatchExtent && commitSlow.Add(1) == 1 {
				time.Sleep(110 * time.Millisecond)
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		payload := bytes.Repeat([]byte("T"), 96)
		sz := int64(len(payload))
		strictCtx := inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: 1,
			Strict:           true,
			IdempotencyKey:   "idem-per-req-timeout",
		})
		updated, err := rfs.WriteSegments(strictCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz)
		if err != nil {
			t.Fatalf("WriteSegments after per-request timeouts: %v", err)
		}
		if updated.Revision != 2 || updated.Size != sz {
			t.Fatalf("updated = %+v, want rev=2 size=%d", updated, sz)
		}
		if allocSlow.Load() < 2 || commitSlow.Load() < 2 {
			t.Fatalf("expected timeout retries on alloc (%d) and commit (%d)", allocSlow.Load(), commitSlow.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		for i, k := range idemKeys {
			if k != "idem-per-req-timeout:b0" {
				t.Fatalf("idemKeys[%d] = %q, want idem-per-req-timeout:b0", i, k)
			}
		}
	})

	// 6. Exhausting per-block retry budget (maxBlockPutRetries=4) cancels siblings and returns error.
	t.Run("exhausted_retries_cancels_siblings", func(t *testing.T) {
		var (
			failCalls   atomic.Int32
			sibCanceled atomic.Bool
		)
		sibStarted := make(chan struct{})
		sibDone := make(chan struct{})
		releaseHandler := make(chan struct{})
		s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if strings.HasSuffix(r.URL.Path, "/blk-fail") {
				<-sibStarted
				failCalls.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "<Error><Code>ServiceUnavailable</Code></Error>")
				return
			}
			close(sibStarted)
			defer close(sibDone)
			select {
			case <-r.Context().Done():
				sibCanceled.Store(true)
			case <-releaseHandler:
			}
		}))
		defer func() {
			close(releaseHandler)
			s3Srv.Close()
		}()

		rfs, err := New(Config{
			Client:            client.New(s3Srv.URL, "key"),
			Exclusive:         true,
			UploadConcurrency: 2,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		bFail, pFail := makeBlock(s3Srv.URL, "blk-fail", []byte("always-503"))
		bSib, pSib := makeBlock(s3Srv.URL, "blk-sib", []byte("slow-sibling"))
		_, err = rfs.putBlocksParallel(ctx, []client.V2MetaWriteBlock{bFail, bSib}, map[string][]byte{
			bFail.SHA256: pFail,
			bSib.SHA256:  pSib,
		})
		if err == nil {
			t.Fatal("expected error after exhausting per-block retry budget")
		}
		if got := failCalls.Load(); got != maxBlockPutRetries {
			t.Fatalf("blk-fail attempts = %d, want %d", got, maxBlockPutRetries)
		}
		select {
		case <-sibDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for sibling cancellation after retry exhaustion")
		}
		if !sibCanceled.Load() {
			t.Fatal("expected sibling PUT to be canceled after per-block retry budget exhausted")
		}
	})

	// 7. retryDelayWithJitter honors Retry-After (capped at 1s) and jitters exponential backoff.
	t.Run("retry_delay_with_jitter_and_retry_after", func(t *testing.T) {
		raErr := &client.V2MetaError{StatusCode: http.StatusTooManyRequests, RetryAfter: 250 * time.Millisecond}
		if got := retryDelayWithJitter(0, raErr); got != 250*time.Millisecond {
			t.Fatalf("retryDelayWithJitter(RetryAfter=250ms) = %v, want 250ms", got)
		}
		largeRA := &client.V2MetaError{StatusCode: http.StatusTooManyRequests, RetryAfter: 5 * time.Second}
		if got := retryDelayWithJitter(0, largeRA); got != time.Second {
			t.Fatalf("retryDelayWithJitter(RetryAfter=5s) = %v, want 1s cap", got)
		}
		for attempt, wantBase := range []time.Duration{25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond} {
			for i := 0; i < 16; i++ {
				got := retryDelayWithJitter(attempt, errors.New("transient"))
				if got < wantBase/2 || got > wantBase {
					t.Fatalf("attempt=%d jitter delay = %v, want in [%v, %v]", attempt, got, wantBase/2, wantBase)
				}
			}
		}
	})
}

func TestRemoteCommitWriteMtimeStrictLegacyAndRollback(t *testing.T) {
	ctx := context.Background()

	t.Run("strict_pre665_server_omits_mtime_across_all_modes", func(t *testing.T) {
		srv := newMockV2Server(t)
		srv.caps.CommitWriteMtime = false
		srv.strictLegacyCommitDecode.Store(true)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

		var (
			mu          sync.Mutex
			commitReqs  []client.V2MetaCommitWriteRequest
			setAttrReqs []client.V2MetaSetAttrRequest
		)
		srv.hookMu.Lock()
		srv.onCommitWrite = func(req client.V2MetaCommitWriteRequest) {
			mu.Lock()
			commitReqs = append(commitReqs, req)
			mu.Unlock()
		}
		srv.onSetAttr = func(req client.V2MetaSetAttrRequest) {
			mu.Lock()
			setAttrReqs = append(setAttrReqs, req)
			mu.Unlock()
		}
		srv.hookMu.Unlock()

		// 1. replace_inline
		f1, fh1, err := rfs.Create(ctx, inofs.RootIno, "strict-replace.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create replace: %v", err)
		}
		_ = fh1.Release(ctx)
		mt1 := time.UnixMilli(1700000111000)
		sz1 := int64(5)
		if _, err := rfs.WriteSegments(inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt1}), f1.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("hello")}}, &sz1); err != nil {
			t.Fatalf("replace_inline against strict legacy server: %v", err)
		}

		// 2. patch_inline
		mt2 := time.UnixMilli(1700000222000)
		if _, err := rfs.WriteSegments(inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt2}), f1.Ino, []inofs.WriteSegment{{Offset: 1, Data: []byte("E")}}, nil); err != nil {
			t.Fatalf("patch_inline against strict legacy server: %v", err)
		}

		// 3. patch_extent (larger than mock InlineThreshold=64)
		f2, fh2, err := rfs.Create(ctx, inofs.RootIno, "strict-extent.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create extent: %v", err)
		}
		_ = fh2.Release(ctx)
		big := bytes.Repeat([]byte("Z"), 96)
		mt3 := time.UnixMilli(1700000333000)
		sz3 := int64(len(big))
		if _, err := rfs.WriteSegments(inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt3}), f2.Ino, []inofs.WriteSegment{{Offset: 0, Data: big}}, &sz3); err != nil {
			t.Fatalf("patch_extent against strict legacy server: %v", err)
		}

		// 4. BatchCreate oversized deferred extent + explicit mtime falls back to SetAttr without 400.
		mt4 := time.UnixMilli(1700000444000)
		res, err := rfs.BatchCreate(ctx, []inofs.BatchCreateItem{{
			ParentIno:     inofs.RootIno,
			Name:          "strict-batch.bin",
			Kind:          inofs.KindRegular,
			Mode:          0o644,
			Exclusive:     true,
			Data:          big,
			Mtime:         &mt4,
			MtimeExplicit: true,
		}})
		if err != nil || len(res) != 1 || res[0].Err != nil {
			t.Fatalf("BatchCreate against strict legacy server: (%+v, %v)", res, err)
		}
		if res[0].Attr.Mtime.UnixMilli() != mt4.UnixMilli() {
			t.Fatalf("BatchCreate fallback mtime = %d, want %d", res[0].Attr.Mtime.UnixMilli(), mt4.UnixMilli())
		}

		if got := srv.strictCommit400Calls.Load(); got != 0 {
			t.Fatalf("strictCommit400Calls = %d, want 0 (client should omit mtime_ms when CommitWriteMtime=false)", got)
		}
		mu.Lock()
		for i, cr := range commitReqs {
			if cr.MtimeMs != nil {
				mu.Unlock()
				t.Fatalf("commitReq[%d] mode=%s sent MtimeMs=%d to pre-#665 server", i, cr.Mode, *cr.MtimeMs)
			}
		}
		saCount := len(setAttrReqs)
		mu.Unlock()
		if saCount != 1 {
			t.Fatalf("setAttrReqs = %d, want 1 explicit SetAttr fallback for BatchCreate", saCount)
		}
	})

	t.Run("mid_session_rollback_auto_downgrades_and_retries", func(t *testing.T) {
		srv := newMockV2Server(t)
		// Session starts against a #665 server advertising commit_write_mtime=true.
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
		if !rfs.commitWriteMtimeSupported() {
			t.Fatal("expected CommitWriteMtime=true after Start()")
		}

		f1, fh1, err := rfs.Create(ctx, inofs.RootIno, "rollback-inline.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create inline: %v", err)
		}
		_ = fh1.Release(ctx)
		f2, fh2, err := rfs.Create(ctx, inofs.RootIno, "rollback-extent.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create extent: %v", err)
		}
		_ = fh2.Release(ctx)

		// Server rolls back mid-session to a pre-#665 strict decoder rejecting mtime_ms!
		srv.strictLegacyCommitDecode.Store(true)

		mt := time.UnixMilli(1700000555000)
		sz := int64(5)
		if _, err := rfs.WriteSegments(inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt}), f1.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("hello")}}, &sz); err != nil {
			t.Fatalf("replace_inline during server rollback failed: %v", err)
		}
		if got := srv.strictCommit400Calls.Load(); got != 1 {
			t.Fatalf("strictCommit400Calls after first rollback write = %d, want 1", got)
		}
		if rfs.commitWriteMtimeSupported() {
			t.Fatal("expected CommitWriteMtime latched off after rollback 400 retry succeeded")
		}

		// Subsequent patch_inline and patch_extent writes must omit mtime_ms with 0 extra 400s.
		if _, err := rfs.WriteSegments(inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt}), f1.Ino, []inofs.WriteSegment{{Offset: 1, Data: []byte("A")}}, nil); err != nil {
			t.Fatalf("subsequent patch_inline after rollback latch: %v", err)
		}
		big := bytes.Repeat([]byte("R"), 96)
		szBig := int64(len(big))
		if _, err := rfs.WriteSegments(inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: &mt}), f2.Ino, []inofs.WriteSegment{{Offset: 0, Data: big}}, &szBig); err != nil {
			t.Fatalf("subsequent patch_extent after rollback latch: %v", err)
		}
		if got := srv.strictCommit400Calls.Load(); got != 1 {
			t.Fatalf("strictCommit400Calls after subsequent writes = %d, want still 1", got)
		}
	})
}

func TestRemoteFreshMountPreservesExplicitRootMode0000(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)

	// Mount 1: chmod 0000 on root and on a child file.
	rfs1 := newTestRemoteFS(t, srv, Config{Exclusive: true})
	zero := uint32(0)
	rootAttr1, err := rfs1.SetAttr(ctx, inofs.RootIno, inofs.SetAttrRequest{Mode: &zero})
	if err != nil {
		t.Fatalf("mount1 SetAttr(root, 0000): %v", err)
	}
	if rootAttr1.Mode != 0 {
		t.Fatalf("mount1 root mode = %04o, want 0000", rootAttr1.Mode)
	}
	childAttr, fh, err := rfs1.Create(ctx, inofs.RootIno, "zero-mode.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("mount1 Create: %v", err)
	}
	_ = fh.Release(ctx)
	if _, err := rfs1.SetAttr(ctx, childAttr.Ino, inofs.SetAttrRequest{Mode: &zero}); err != nil {
		t.Fatalf("mount1 SetAttr(child, 0000): %v", err)
	}

	// Mount 2 (fresh nodeTable, no local zero-mode history): Start() + GetAttr(RootIno) + Lookup(child).
	rfs2 := newTestRemoteFS(t, srv, Config{Exclusive: true})
	rootAttr2, err := rfs2.GetAttr(ctx, inofs.RootIno)
	if err != nil {
		t.Fatalf("mount2 GetAttr(RootIno): %v", err)
	}
	if rootAttr2.Mode != 0 {
		t.Fatalf("mount2 GetAttr(RootIno).Mode = %04o, want 0000", rootAttr2.Mode)
	}
	childAttr2, err := rfs2.Lookup(ctx, inofs.RootIno, "zero-mode.txt")
	if err != nil {
		t.Fatalf("mount2 Lookup(child): %v", err)
	}
	if childAttr2.Mode != 0 {
		t.Fatalf("mount2 Lookup(child).Mode = %04o, want 0000", childAttr2.Mode)
	}

	// Mount 3 (fresh remote.FS without Start()): direct GetAttr(RootIno) must also preserve explicit 0000.
	rfs3, err := New(Config{
		Client:    client.New(srv.srv.URL, "test-key"),
		Exclusive: true,
	})
	if err != nil {
		t.Fatalf("New mount3: %v", err)
	}
	rootAttr3, err := rfs3.GetAttr(ctx, inofs.RootIno)
	if err != nil {
		t.Fatalf("mount3 GetAttr(RootIno): %v", err)
	}
	if rootAttr3.Mode != 0 {
		t.Fatalf("mount3 GetAttr(RootIno).Mode = %04o, want 0000", rootAttr3.Mode)
	}

	// Omitted JSON "mode" field must still default to 0755 for directories.
	var omitted client.V2MetaAttr
	if err := json.Unmarshal([]byte(`{"node_id":"root","kind":"dir","revision":1}`), &omitted); err != nil {
		t.Fatalf("unmarshal omitted mode: %v", err)
	}
	if omitted.HasMode {
		t.Fatal("omitted JSON mode should set HasMode=false")
	}
	nt := newNodeTable(16, 0, 0)
	omittedAttr := nt.pinRoot("root", omitted)
	if omittedAttr.Mode != 0o755 {
		t.Fatalf("omitted mode default = %04o, want 0755", omittedAttr.Mode)
	}
}

func TestRemoteOpenTruncateRecordsOpenAttrReceipt(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: false})

	attr0, fh, err := rfs.Create(ctx, inofs.RootIno, "trunc-receipt.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := fh.WriteAt(ctx, 0, []byte("initial-payload")); err != nil {
		_ = fh.Release(ctx)
		t.Fatalf("WriteAt: %v", err)
	}
	_ = fh.Release(ctx)

	beforeAttr, err := rfs.GetAttr(ctx, attr0.Ino)
	if err != nil {
		t.Fatalf("GetAttr before trunc: %v", err)
	}

	// Non-truncating Open does not record a truncate receipt.
	plainReceipt := inofs.NewOpenAttrReceipt()
	plainFH, err := rfs.Open(inofs.WithOpenAttrReceipt(ctx, plainReceipt), attr0.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open(O_RDWR): %v", err)
	}
	_ = plainFH.Release(ctx)
	if _, ok := plainReceipt.Attr(); ok {
		t.Fatalf("non-truncating Open unexpectedly populated OpenAttrReceipt")
	}

	// Open(O_TRUNC) records the exact post-truncate Attr returned by V2MetaSetAttr.
	truncReceipt := inofs.NewOpenAttrReceipt()
	truncFH, err := rfs.Open(inofs.WithOpenAttrReceipt(ctx, truncReceipt), attr0.Ino, uint32(os.O_RDWR|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Open(O_TRUNC): %v", err)
	}
	_ = truncFH.Release(ctx)

	gotAttr, ok := truncReceipt.Attr()
	if !ok {
		t.Fatalf("Open(O_TRUNC) did not populate OpenAttrReceipt")
	}
	afterAttr, err := rfs.GetAttr(ctx, attr0.Ino)
	if err != nil {
		t.Fatalf("GetAttr after trunc: %v", err)
	}
	if gotAttr.Ino != attr0.Ino || gotAttr.Size != 0 || gotAttr.Revision <= beforeAttr.Revision || gotAttr.Revision != afterAttr.Revision {
		t.Fatalf("OpenAttrReceipt = %+v, want Ino=%d Size=0 Revision=%d (>%d)",
			gotAttr, attr0.Ino, afterAttr.Revision, beforeAttr.Revision)
	}
}
