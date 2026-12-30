package fuse

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fuse/adapter"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/inofs"
	inofscache "github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	inofsposix "github.com/mem9-ai/drive9/pkg/inofs/extensions/posix"
	inofswb "github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

/* Minimal In-Process /v2/meta/* + SSE Mock for pkg/fuse Tests */

type v2TestNode struct {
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
	target        string
	children      map[string]string
}

type v2MockMetaServer struct {
	srv     *httptest.Server
	mu      sync.Mutex
	nextID  int
	nodes   map[string]*v2TestNode
	objects map[string][]byte

	capProbes        atomic.Int32
	remoteMutations  atomic.Int64
	statusCalls      atomic.Int32
	rootGetAttrCalls atomic.Int32
	rejectCommitKey  atomic.Value
	sseMu            sync.Mutex
	sseChans         map[chan string]struct{}

	statusCode        int
	status            string
	statusRaw         string
	readOnlyMutations atomic.Bool
	requests          []string
}

func newV2MockMetaServer(t *testing.T) *v2MockMetaServer {
	t.Helper()
	nowMs := time.Now().UnixMilli()
	m := &v2MockMetaServer{
		nodes: map[string]*v2TestNode{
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
		objects:    make(map[string][]byte),
		sseChans:   make(map[chan string]struct{}),
		statusCode: http.StatusOK,
		status:     "active",
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *v2MockMetaServer) setStatus(code int, status, raw string) {
	m.mu.Lock()
	m.statusCode = code
	m.status = status
	m.statusRaw = raw
	m.mu.Unlock()
}

func (m *v2MockMetaServer) requestsSnapshot() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.requests...)
}

func (m *v2MockMetaServer) waitSSE(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		m.sseMu.Lock()
		n := len(m.sseChans)
		m.sseMu.Unlock()
		if n > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for SSE subscriber")
}

func (m *v2MockMetaServer) pushSSE(eventType string, payload any) {
	raw, _ := json.Marshal(payload)
	msg := fmt.Sprintf("event: %s\ndata: %s\n\n", eventType, raw)
	m.sseMu.Lock()
	for ch := range m.sseChans {
		select {
		case ch <- msg:
		default:
		}
	}
	m.sseMu.Unlock()
}

func (m *v2MockMetaServer) mutateFileExternally(nodeID string, newData []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n, ok := m.nodes[nodeID]; ok {
		n.data = append([]byte(nil), newData...)
		n.revision++
		n.mtimeMs = time.Now().UnixMilli()
		n.ctimeMs = n.mtimeMs
	}
}

func (m *v2MockMetaServer) rootFileData(name string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	root := m.nodes["root"]
	if root == nil {
		return nil, false
	}
	cid, ok := root.children[name]
	if !ok {
		return nil, false
	}
	n, ok := m.nodes[cid]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), n.data...), true
}

func (m *v2MockMetaServer) setRejectCommitAPIKey(key string) {
	m.rejectCommitKey.Store(key)
}

func (m *v2MockMetaServer) isCommitRejected(r *http.Request) bool {
	v, _ := m.rejectCommitKey.Load().(string)
	if v == "" {
		return false
	}
	if r.Header.Get("X-API-Key") == v {
		return true
	}
	return r.Header.Get("Authorization") == "Bearer "+v
}

func (m *v2MockMetaServer) attrLocked(n *v2TestNode) client.V2MetaAttr {
	sz := int64(len(n.data))
	switch n.kind {
	case client.V2MetaKindSymlink:
		sz = int64(len(n.target))
	case client.V2MetaKindDir:
		sz = 0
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

func writeV2TestJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeV2TestErr(w http.ResponseWriter, status int, code string, errno int, msg string) {
	writeV2TestJSON(w, status, client.V2MetaErrorResponse{Code: code, Errno: errno, Message: msg})
}

func (m *v2MockMetaServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.requests = append(m.requests, r.URL.Path)
	m.mu.Unlock()
	if r.URL.Path == "/v1/status" && r.Method == http.MethodGet {
		m.statusCalls.Add(1)
		m.mu.Lock()
		code, status, raw := m.statusCode, m.status, m.statusRaw
		m.mu.Unlock()
		if code == 0 {
			code = http.StatusOK
		}
		if code != http.StatusOK {
			if raw != "" {
				http.Error(w, raw, code)
			} else {
				http.Error(w, "status unavailable", code)
			}
			return
		}
		if raw != "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = io.WriteString(w, raw)
			return
		}
		writeV2TestJSON(w, code, map[string]any{
			"status":           status,
			"max_upload_bytes": 1 << 30,
			"inline_threshold": 64 << 10,
		})
		return
	}
	if strings.HasPrefix(r.URL.Path, "/s3/") {
		key := strings.TrimPrefix(r.URL.Path, "/s3/")
		if r.Method == http.MethodPut {
			data, _ := io.ReadAll(r.Body)
			m.mu.Lock()
			m.objects[key] = data
			m.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		m.mu.Lock()
		data, ok := m.objects[key]
		m.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
			parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
			s, _ := strconv.ParseInt(parts[0], 10, 64)
			e, _ := strconv.ParseInt(parts[1], 10, 64)
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data[s : e+1])
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}

	if r.URL.Path == "/v1/events" {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		if fl != nil {
			fl.Flush()
		}
		ch := make(chan string, 16)
		m.sseMu.Lock()
		m.sseChans[ch] = struct{}{}
		m.sseMu.Unlock()
		defer func() {
			m.sseMu.Lock()
			delete(m.sseChans, ch)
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

	if r.URL.Path == "/v1/git-workspaces" || r.URL.Path == "/v1/git/workspaces" {
		writeV2TestJSON(w, http.StatusOK, map[string]any{"workspaces": []any{}})
		return
	}
	switch r.URL.Path {
	case "/v2/meta/setattr", "/v2/meta/create", "/v2/meta/mkdir", "/v2/meta/link",
		"/v2/meta/unlink", "/v2/meta/rename-file", "/v2/meta/batch-create",
		"/v2/meta/alloc-write", "/v2/meta/commit-write":
		if m.readOnlyMutations.Load() {
			m.remoteMutations.Add(1)
			writeV2TestErr(w, http.StatusForbidden, client.V2MetaErrCodeReadOnly, 30, "tenant is read-only")
			return
		}
	}

	switch r.URL.Path {
	case "/v2/meta/capabilities":
		m.capProbes.Add(1)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaCapabilitiesResponse{
			DriveID:        "drv_fuse_test",
			View:           client.V2MetaView{Kind: client.V2MetaViewMain},
			BaseRootPath:   "/",
			SupportedViews: []string{"main"},
			RootID:         "root",
			EventSeq:       1,
			Capabilities: client.V2MetaCapabilities{
				InlineThreshold:      64 << 10,
				MaxInlineBytes:       4 << 20,
				MaxBlockSize:         4 << 20,
				ChunkWindowSize:      64 << 20,
				MaxPresignTTLSeconds: 600,
				MaxReadPlanBlocks:    512,
				MaxCommitWrites:      1000,
				MaxBatchReadItems:    128,
				MaxBatchReadBytes:    4 << 20,
				MaxBatchCreateItems:  64,
				MaxBatchCreateBytes:  4 << 20,
				LookupRelPath:        true,
				Symlink:              true,
			},
		})
	case "/v2/meta/lookup":
		var req client.V2MetaLookupRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		p, ok := m.nodes[req.ParentID]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		cid, exists := p.children[req.Name]
		if !exists {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaLookupResponse{Attr: m.attrLocked(m.nodes[cid])})
	case "/v2/meta/getattr":
		var req client.V2MetaGetAttrRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.NodeID == "root" {
			m.rootGetAttrCalls.Add(1)
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		n, ok := m.nodes[req.NodeID]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaGetAttrResponse{Attr: m.attrLocked(n)})
	case "/v2/meta/setattr":
		m.remoteMutations.Add(1)
		var req client.V2MetaSetAttrRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		n, ok := m.nodes[req.NodeID]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		if req.Mode != nil {
			n.mode = *req.Mode & 0o7777
		}
		if req.MtimeMs != nil {
			n.mtimeMs = *req.MtimeMs
		}
		if req.Size != nil {
			sz := *req.Size
			if sz < int64(len(n.data)) {
				n.data = append([]byte(nil), n.data[:sz]...)
			} else if sz > int64(len(n.data)) {
				g := make([]byte, sz)
				copy(g, n.data)
				n.data = g
			}
			n.revision++
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(n)})
	case "/v2/meta/readdir":
		var req client.V2MetaReadDirRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		d, ok := m.nodes[req.DirID]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		names := make([]string, 0, len(d.children))
		for name := range d.children {
			names = append(names, name)
		}
		sort.Strings(names)
		entries := make([]client.V2MetaDirEntry, 0, len(names))
		for _, name := range names {
			c := m.nodes[d.children[name]]
			a := m.attrLocked(c)
			entries = append(entries, client.V2MetaDirEntry{Name: name, NodeID: c.id, Kind: c.kind, Attr: &a})
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaReadDirResponse{Entries: entries})
	case "/v2/meta/create":
		m.remoteMutations.Add(1)
		var req client.V2MetaCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		p := m.nodes[req.ParentID]
		if existing, exists := p.children[req.Name]; exists {
			if req.Exclusive {
				writeV2TestErr(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "exists")
				return
			}
			writeV2TestJSON(w, http.StatusOK, client.V2MetaCreateResponse{Attr: m.attrLocked(m.nodes[existing])})
			return
		}
		m.nextID++
		id := fmt.Sprintf("f_%d", m.nextID)
		perm := uint32(0o644)
		if req.Mode != nil {
			perm = *req.Mode & 0o7777
		}
		nowMs := time.Now().UnixMilli()
		n := &v2TestNode{id: id, kind: client.V2MetaKindFile, mode: perm, nlink: 1, revision: 1, storageType: "db9", contentLayout: "single", mtimeMs: nowMs, ctimeMs: nowMs}
		m.nodes[id] = n
		p.children[req.Name] = id
		writeV2TestJSON(w, http.StatusOK, client.V2MetaCreateResponse{Attr: m.attrLocked(n)})
	case "/v2/meta/mkdir":
		m.remoteMutations.Add(1)
		var req client.V2MetaMkdirRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		p := m.nodes[req.ParentID]
		if _, exists := p.children[req.Name]; exists {
			writeV2TestErr(w, http.StatusConflict, client.V2MetaErrCodeAlreadyExists, 17, "exists")
			return
		}
		m.nextID++
		id := fmt.Sprintf("d_%d", m.nextID)
		perm := uint32(0o755)
		if req.Mode != nil {
			perm = *req.Mode & 0o7777
		}
		nowMs := time.Now().UnixMilli()
		n := &v2TestNode{id: id, kind: client.V2MetaKindDir, mode: perm, nlink: 2, revision: 1, mtimeMs: nowMs, ctimeMs: nowMs, children: make(map[string]string)}
		m.nodes[id] = n
		p.children[req.Name] = id
		p.nlink++
		writeV2TestJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(n)})
	case "/v2/meta/link":
		m.remoteMutations.Add(1)
		var req client.V2MetaLinkRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		src := m.nodes[req.SrcNodeID]
		dp := m.nodes[req.DstParentID]
		dp.children[req.DstName] = src.id
		src.nlink++
		writeV2TestJSON(w, http.StatusOK, client.V2MetaAttrResponse{Attr: m.attrLocked(src)})
	case "/v2/meta/unlink":
		m.remoteMutations.Add(1)
		var req client.V2MetaUnlinkRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		p := m.nodes[req.ParentID]
		cid, ok := p.children[req.Name]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		delete(p.children, req.Name)
		c := m.nodes[cid]
		if c.nlink > 0 {
			c.nlink--
		}
		if c.nlink == 0 {
			delete(m.nodes, cid)
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaOKResponse{OK: true})
	case "/v2/meta/rename-file":
		m.remoteMutations.Add(1)
		var req client.V2MetaRenameFileRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		sp := m.nodes[req.SrcParentID]
		dp := m.nodes[req.DstParentID]
		cid := sp.children[req.SrcName]
		delete(sp.children, req.SrcName)
		dp.children[req.DstName] = cid
		writeV2TestJSON(w, http.StatusOK, client.V2MetaOKResponse{OK: true})
	case "/v2/meta/read-plan":
		var req client.V2MetaReadPlanRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		n, ok := m.nodes[req.NodeID]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		size := int64(len(n.data))
		if req.Offset > 0 && req.Offset >= size {
			writeV2TestErr(w, http.StatusRequestedRangeNotSatisfiable, client.V2MetaErrCodeRangeNotSatisfiable, 22, "eof")
			return
		}
		end := size
		if req.Length > 0 && req.Offset+req.Length < end {
			end = req.Offset + req.Length
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaReadPlanResponse{
			Attr:             m.attrLocked(n),
			InlineDataBase64: base64.StdEncoding.EncodeToString(n.data[req.Offset:end]),
			Extents:          []client.V2MetaReadExtent{},
		})
	case "/v2/meta/batch-create":
		m.remoteMutations.Add(1)
		var req client.V2MetaBatchCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		res := make([]client.V2MetaBatchCreateResult, len(req.Items))
		for i, it := range req.Items {
			p, ok := m.nodes[it.ParentID]
			if !ok {
				res[i] = client.V2MetaBatchCreateResult{Error: &client.V2MetaErrorResponse{Code: client.V2MetaErrCodeNotFound, Errno: 2, Message: "parent not found"}}
				continue
			}
			m.nextID++
			id := fmt.Sprintf("f_%d", m.nextID)
			perm := uint32(0o644)
			if it.Mode != nil {
				perm = *it.Mode & 0o7777
			}
			var data []byte
			if it.InitialInlineDataBase64 != "" {
				data, _ = base64.StdEncoding.DecodeString(it.InitialInlineDataBase64)
			}
			nowMs := time.Now().UnixMilli()
			n := &v2TestNode{id: id, kind: client.V2MetaKindFile, mode: perm, nlink: 1, revision: 1, storageType: "db9", contentLayout: "single", mtimeMs: nowMs, ctimeMs: nowMs, data: data}
			m.nodes[id] = n
			p.children[it.Name] = id
			a := m.attrLocked(n)
			res[i] = client.V2MetaBatchCreateResult{Attr: &a}
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaBatchCreateResponse{Items: res})
	case "/v2/meta/batch-read":
		var req client.V2MetaBatchReadRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		items := make([]client.V2MetaBatchItem, len(req.NodeIDs))
		for i, id := range req.NodeIDs {
			if n, ok := m.nodes[id]; ok && n.kind == client.V2MetaKindFile {
				items[i] = client.V2MetaBatchItem{
					NodeID:           id,
					Status:           client.V2MetaBatchStatusOK,
					InlineDataBase64: base64.StdEncoding.EncodeToString(n.data),
					Revision:         n.revision,
				}
			} else {
				items[i] = client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusNotFound}
			}
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaBatchReadResponse{Items: items})
	case "/v2/meta/alloc-write":
		m.remoteMutations.Add(1)
		var req client.V2MetaAllocWriteRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		out := make([]client.V2MetaWriteBlock, len(req.Blocks))
		for i, blk := range req.Blocks {
			bk := "x/" + blk.SHA256
			out[i] = client.V2MetaWriteBlock{
				Chunk: blk.Chunk, Off: blk.Off, Size: blk.Size, SHA256: blk.SHA256,
				BlockKey: bk, URL: m.srv.URL + "/s3/" + bk,
			}
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaAllocWriteResponse{
			UploadID: "up_1", ExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
			URLExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(), Blocks: out,
		})
	case "/v2/meta/commit-write":
		m.remoteMutations.Add(1)
		if m.isCommitRejected(r) {
			writeV2TestErr(w, http.StatusInternalServerError, "internal_error", 5, "simulated crash outage")
			return
		}
		var req client.V2MetaCommitWriteRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		defer m.mu.Unlock()
		n, ok := m.nodes[req.NodeID]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		switch req.Mode {
		case client.V2MetaCommitReplaceInline:
			n.data, _ = base64.StdEncoding.DecodeString(req.InlineDataBase64)
			n.revision++
		case client.V2MetaCommitPatchInline:
			patch, _ := base64.StdEncoding.DecodeString(req.InlineDataBase64)
			end := req.InlineOffset + int64(len(patch))
			if end > int64(len(n.data)) {
				g := make([]byte, end)
				copy(g, n.data)
				n.data = g
			}
			copy(n.data[req.InlineOffset:], patch)
			n.revision++
		case client.V2MetaCommitPatchExtent:
			buf := make([]byte, req.NewSize)
			copy(buf, n.data)
			for _, sl := range req.Slices {
				blk := m.objects[sl.BlockKey]
				fileOff := int64(sl.Chunk)*(64<<20) + int64(sl.Off)
				copy(buf[fileOff:], blk[sl.BOff:sl.BOff+sl.Len])
			}
			n.data = buf
			n.storageType = "extent"
			n.contentLayout = "extent"
			n.revision++
		}
		a := m.attrLocked(n)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaCommitWriteResponse{Attr: &a, CommittedRevision: n.revision, FileID: n.id})
	default:
		http.NotFound(w, r)
	}
}

/* Routing Matrix Tests */

func TestShouldUseV2MainRuntime(t *testing.T) {
	ctx := context.Background()
	v2Srv := newV2MockMetaServer(t)
	v2Client := client.New(v2Srv.srv.URL, "test-key")

	legacy404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	t.Cleanup(legacy404.Close)

	legacy501 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeV2TestErr(w, http.StatusNotImplemented, client.V2MetaErrCodeViewNotImplemented, 38, "not implemented")
	}))
	t.Cleanup(legacy501.Close)

	noMainView := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeV2TestJSON(w, http.StatusOK, client.V2MetaCapabilitiesResponse{
			SupportedViews: []string{"working"},
		})
	}))
	t.Cleanup(noMainView.Close)

	toolsPtr := new(atomic.Pointer[toolMounts])
	emptyTools := toolMounts{}
	toolsPtr.Store(&emptyTools)

	const testMountHash = "testhash01234567"

	// Fresh cache dir: no legacy directories exist before or after probe.
	freshCacheDir := t.TempDir()

	// Clean/empty legacy staging dir (simulating clean umount before upgrade).
	cleanLegacyCacheDir := t.TempDir()
	cleanSt, err := staging.NewStaging(filepath.Join(cleanLegacyCacheDir, testMountHash))
	if err != nil {
		t.Fatalf("seed clean legacy staging: %v", err)
	}
	if err := cleanSt.Shadow.WriteFull("/done.txt", []byte("committed"), 0); err != nil {
		t.Fatalf("seed clean shadow: %v", err)
	}
	if _, err := cleanSt.Pending.Put("/done.txt", 9, staging.PendingNew); err != nil {
		t.Fatalf("seed clean pending: %v", err)
	}
	if err := cleanSt.Journal.Append(staging.JournalEntry{Op: staging.JournalCommit, Path: "/done.txt"}); err != nil {
		t.Fatalf("seed clean journal commit: %v", err)
	}
	cleanSt.Pending.Remove("/done.txt")
	cleanSt.Shadow.Remove("/done.txt")
	cleanSt.Close()

	// Crashed legacy staging dir with a pending uncommitted entry.
	crashedLegacyCacheDir := t.TempDir()
	crashedSt, err := staging.NewStaging(filepath.Join(crashedLegacyCacheDir, testMountHash))
	if err != nil {
		t.Fatalf("seed crashed legacy staging: %v", err)
	}
	if err := crashedSt.Shadow.WriteFull("/uncommitted.txt", []byte("must-not-lose"), 0); err != nil {
		t.Fatalf("seed crashed shadow: %v", err)
	}
	if _, err := crashedSt.Pending.Put("/uncommitted.txt", 13, staging.PendingNew); err != nil {
		t.Fatalf("seed crashed pending: %v", err)
	}
	crashedSt.Close()

	t.Run("persisted binding refuses legacy recovery fallback", func(t *testing.T) {
		cfg := MountConfig{
			Server:           v2Srv.srv.URL,
			publishedBinding: &publishedBindingInput{Path: "/deps/go", FSID: "drive_a"},
		}
		_, useV2, err := resolveV2Startup(context.Background(), cfg, v2Client, "/", crashedLegacyCacheDir, testMountHash, mountstate.SwitchBinding{})
		if useV2 || err == nil {
			t.Fatalf("resolveV2Startup = (useV2=%v, %v), want explicit startup failure", useV2, err)
		}
		requireMountExitCode(t, err, ExitStartupTransient)
	})

	// Legacy writecache leftover (.meta/.dat).
	leftoverWCCacheDir := t.TempDir()
	wcDir := cacheScopedDir(leftoverWCCacheDir, testMountHash, "writecache")
	if err := os.MkdirAll(wcDir, 0o755); err != nil {
		t.Fatalf("mkdir writecache: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wcDir, "abc.meta"), []byte("{}"), 0o600); err != nil {
		t.Fatalf("write legacy .meta: %v", err)
	}

	tests := []struct {
		name        string
		cfg         MountConfig
		cl          *client.Client
		cacheBase   string
		mountHash   string
		binding     mountstate.SwitchBinding
		wantV2      bool
		wantNoProbe bool
	}{
		{
			name:   "pure main with v2 server selects V2MainRuntime",
			cfg:    MountConfig{Server: v2Srv.srv.URL},
			cl:     v2Client,
			wantV2: true,
		},
		{
			name: "coding-agent main with local-root and git workspaces selects V2MainRuntime",
			cfg: MountConfig{
				Server:              v2Srv.srv.URL,
				Profile:             "coding-agent",
				LocalRoot:           t.TempDir(),
				EnableGitWorkspaces: true,
			},
			cl:        v2Client,
			cacheBase: freshCacheDir,
			mountHash: testMountHash,
			wantV2:    true,
		},
		{
			name:      "clean empty legacy staging dir upgrades to V2MainRuntime",
			cfg:       MountConfig{Server: v2Srv.srv.URL},
			cl:        v2Client,
			cacheBase: cleanLegacyCacheDir,
			mountHash: testMountHash,
			wantV2:    true,
		},
		{
			name:      "non-empty crashed legacy staging dir stays on LegacyRuntime after v2 probe and status",
			cfg:       MountConfig{Server: v2Srv.srv.URL},
			cl:        v2Client,
			cacheBase: crashedLegacyCacheDir,
			mountHash: testMountHash,
			wantV2:    false,
		},
		{
			name:      "legacy writecache leftover stays on LegacyRuntime after v2 probe and status",
			cfg:       MountConfig{Server: v2Srv.srv.URL},
			cl:        v2Client,
			cacheBase: leftoverWCCacheDir,
			mountHash: testMountHash,
			wantV2:    false,
		},
		{
			name:      "read-only mount ignores legacy staging and selects V2MainRuntime",
			cfg:       MountConfig{Server: v2Srv.srv.URL, ReadOnly: true},
			cl:        v2Client,
			cacheBase: crashedLegacyCacheDir,
			mountHash: testMountHash,
			wantV2:    true,
		},
		{
			name:   "legacy server 404 falls back to LegacyRuntime",
			cfg:    MountConfig{Server: legacy404.URL},
			cl:     client.New(legacy404.URL, "k"),
			wantV2: false,
		},
		{
			name:   "legacy server 501 falls back to LegacyRuntime",
			cfg:    MountConfig{Server: legacy501.URL},
			cl:     client.New(legacy501.URL, "k"),
			wantV2: false,
		},
		{
			name:   "server without main in supported_views falls back to LegacyRuntime",
			cfg:    MountConfig{Server: noMainView.URL},
			cl:     client.New(noMainView.URL, "k"),
			wantV2: false,
		},
		{
			name:        "working or published layer stays on LegacyRuntime without probing",
			cfg:         MountConfig{Server: v2Srv.srv.URL},
			cl:          v2Client,
			binding:     mountstate.SwitchBinding{LayerID: "layer_01"},
			wantV2:      false,
			wantNoProbe: true,
		},
		{
			name:        "published tools overlay stays on LegacyRuntime without probing",
			cfg:         MountConfig{Server: v2Srv.srv.URL, publishedTools: toolsPtr},
			cl:          v2Client,
			wantV2:      false,
			wantNoProbe: true,
		},
		{
			name:        "explicit extensions stay on LegacyRuntime without probing",
			cfg:         MountConfig{Server: v2Srv.srv.URL, Extensions: []string{"core", "cache"}},
			cl:          v2Client,
			wantV2:      false,
			wantNoProbe: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := v2Srv.capProbes.Load()
			caps, got, err := shouldUseV2MainRuntime(ctx, tc.cfg, tc.cl, "/", tc.cacheBase, tc.mountHash, tc.binding)
			if err != nil {
				t.Fatalf("shouldUseV2MainRuntime unexpected error: %v", err)
			}
			if got != tc.wantV2 {
				t.Fatalf("shouldUseV2MainRuntime = %v, want %v", got, tc.wantV2)
			}
			if got && caps == nil {
				t.Fatal("expected non-nil capabilities when V2MainRuntime is selected")
			}
			if tc.wantNoProbe && v2Srv.capProbes.Load() != before {
				t.Fatalf("expected 0 /v2/meta/capabilities probes for ineligible mount, got +%d", v2Srv.capProbes.Load()-before)
			}
		})
	}

	// Verify fresh cache dir had zero legacy or v2 staging directories created.
	for _, rel := range []string{"pending", "shadow", "journal.wal", "writecache", "v2-stage"} {
		p := filepath.Join(freshCacheDir, testMountHash, rel)
		if _, statErr := os.Stat(p); !os.IsNotExist(statErr) {
			t.Fatalf("expected %s not to be created during fresh staging probe", p)
		}
	}
}

func TestShouldUseV2MainRuntimeV2PendingWALFailClosed(t *testing.T) {
	ctx := context.Background()
	v2Srv := newV2MockMetaServer(t)
	v2Client := client.New(v2Srv.srv.URL, "test-key")

	transient503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(transient503.Close)
	transientClient := client.New(transient503.URL, "test-key")

	legacy404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	t.Cleanup(legacy404.Close)

	const testMountHash = "v2walhash0123456"

	// 1. Absent v2-stage/staging dir + transient 503 falls back cleanly to LegacyRuntime.
	absentBase := t.TempDir()
	if caps, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: transient503.URL}, transientClient, "/", absentBase, testMountHash, mountstate.SwitchBinding{}); err != nil || useV2 || caps != nil {
		t.Fatalf("absent v2 staging + transient 503 = (%v, %v, %v), want (nil, false, nil)", caps, useV2, err)
	}
	if _, statErr := os.Stat(filepath.Join(absentBase, testMountHash, "v2-stage")); !os.IsNotExist(statErr) {
		t.Fatalf("expected v2-stage not to be created when absent, statErr=%v", statErr)
	}

	// 2. Empty v2-stage/staging dir (no .wal files) + transient 503 falls back cleanly to LegacyRuntime.
	emptyStageBase := t.TempDir()
	emptyStageDir := v2StagingDir(emptyStageBase, testMountHash)
	if err := os.MkdirAll(emptyStageDir, 0o755); err != nil {
		t.Fatalf("mkdir empty v2 stage: %v", err)
	}
	if err := os.WriteFile(filepath.Join(emptyStageDir, "orphan.wal.tmp"), []byte("tmp"), 0o600); err != nil {
		t.Fatalf("write tmp file: %v", err)
	}
	if caps, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: transient503.URL}, transientClient, "/", emptyStageBase, testMountHash, mountstate.SwitchBinding{}); err != nil || useV2 || caps != nil {
		t.Fatalf("empty v2 staging + transient 503 = (%v, %v, %v), want (nil, false, nil)", caps, useV2, err)
	}

	// 3. Pending .wal file in v2-stage/staging must refuse fallback to LegacyRuntime!
	walBase := t.TempDir()
	walDir := v2StagingDir(walBase, testMountHash)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir v2 wal dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "00000000000000000001-00000001.wal"), []byte("D9WBWAL\x00"), 0o600); err != nil {
		t.Fatalf("seed v2 .wal: %v", err)
	}

	// 3a. Transient 503 probe failure -> error (never silent fallback).
	if _, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: transient503.URL}, transientClient, "/", walBase, testMountHash, mountstate.SwitchBinding{}); err == nil || useV2 {
		t.Fatalf("pending v2 .wal + transient 503 = (useV2=%v, err=%v), want (false, non-nil err)", useV2, err)
	}
	// 3b. Legacy 404 server -> error.
	if _, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: legacy404.URL}, client.New(legacy404.URL, "k"), "/", walBase, testMountHash, mountstate.SwitchBinding{}); err == nil || useV2 {
		t.Fatalf("pending v2 .wal + 404 = (useV2=%v, err=%v), want (false, non-nil err)", useV2, err)
	}
	// 3c. Explicit --extensions / layer binding -> error.
	if _, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: v2Srv.srv.URL, Extensions: []string{"core"}}, v2Client, "/", walBase, testMountHash, mountstate.SwitchBinding{}); err == nil || useV2 {
		t.Fatalf("pending v2 .wal + explicit extensions = (useV2=%v, err=%v), want (false, non-nil err)", useV2, err)
	}
	if _, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: v2Srv.srv.URL}, v2Client, "/", walBase, testMountHash, mountstate.SwitchBinding{LayerID: "layer_01"}); err == nil || useV2 {
		t.Fatalf("pending v2 .wal + layer binding = (useV2=%v, err=%v), want (false, non-nil err)", useV2, err)
	}
	// 3d. Healthy V2 server selects V2MainRuntime so startup recovery replays the WAL.
	if caps, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: v2Srv.srv.URL}, v2Client, "/", walBase, testMountHash, mountstate.SwitchBinding{}); err != nil || !useV2 || caps == nil {
		t.Fatalf("pending v2 .wal + healthy v2 server = (%v, %v, %v), want (caps, true, nil)", caps, useV2, err)
	}

	// 4. Non-ErrNotExist ReadDir failure on v2-stage/staging fails closed.
	corruptBase := t.TempDir()
	corruptStagePath := v2StagingDir(corruptBase, testMountHash)
	if err := os.MkdirAll(filepath.Dir(corruptStagePath), 0o755); err != nil {
		t.Fatalf("mkdir parent: %v", err)
	}
	if err := os.WriteFile(corruptStagePath, []byte("not-a-dir"), 0o600); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	if _, useV2, err := shouldUseV2MainRuntime(ctx, MountConfig{Server: transient503.URL}, transientClient, "/", corruptBase, testMountHash, mountstate.SwitchBinding{}); err == nil || useV2 {
		t.Fatalf("unreadable v2 staging + transient 503 = (useV2=%v, err=%v), want (false, non-nil err)", useV2, err)
	}

	// 5. End-to-end buildViewRuntime check with a REAL V2 WAL produced by SyncInteractive Fsync.
	realCacheDir := t.TempDir()
	realMP := t.TempDir()
	cfg1 := MountConfig{
		Server:                 v2Srv.srv.URL,
		APIKey:                 "wal-guard-session-1",
		MountPoint:             realMP,
		CacheDir:               realCacheDir,
		WritePolicy:            "writeback",
		SyncMode:               "interactive",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	cl1 := client.New(v2Srv.srv.URL, cfg1.APIKey)
	cl1.SetActor(cfg1.APIKey)
	rt1, err := buildViewRuntime(cfg1, cl1, "/", cfg1.APIKey, mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime session 1: %v", err)
	}
	v2rt1, ok := rt1.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt1.runtimeFS())
	}
	v2rt1.Init2(ctx)
	if err := v2rt1.StartErr(); err != nil {
		t.Fatalf("Init2 session 1: %v", err)
	}

	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 88}
	var cOut gofuse.CreateOut
	if st := v2rt1.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "guard.txt", &cOut); st != gofuse.OK {
		t.Fatalf("Create guard.txt: %v", st)
	}
	v2Srv.setRejectCommitAPIKey(cfg1.APIKey)
	if _, st := v2rt1.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: caller},
		Fh:       cOut.Fh,
		Offset:   0,
	}, []byte("must-recover-on-v2")); st != gofuse.OK {
		t.Fatalf("Write guard.txt: %v", st)
	}
	if st := v2rt1.Fsync(nil, &gofuse.FsyncIn{
		InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: caller},
		Fh:       cOut.Fh,
	}); st != gofuse.OK {
		t.Fatalf("Fsync guard.txt: %v", st)
	}
	_ = rt1.stop(context.Background())

	// Remount with the same mountPoint+cacheDir+server URL when /v2/meta/capabilities fails transiently
	// (we point the HTTP client at transient503 while preserving cfg1.Server so mountHash matches!).
	if _, err := buildViewRuntime(cfg1, transientClient, "/", "wal-guard-session-2", mountstate.SwitchBinding{}, nil, nil, nil, nil); err == nil {
		t.Fatal("expected buildViewRuntime to fail closed when real V2 WAL exists and capabilities probe fails")
	}
}

/* End-to-End V2MainRuntime RawFileSystem + Drain + Control + SSE Tests */

func TestV2RuntimeEndToEndRawFileSystem(t *testing.T) {
	ctx := context.Background()
	srv := newV2MockMetaServer(t)
	cl := client.New(srv.srv.URL, "test-key")
	cl.SetActor("mount-self")

	mp := t.TempDir()
	cfg := MountConfig{
		Server:            srv.srv.URL,
		APIKey:            "test-key",
		MountPoint:        mp,
		CacheDir:          t.TempDir(),
		WritePolicy:       "close-sync",
		SyncMode:          "strict",
		Exclusive:         false,
		ReadDirPrefetch:   true,
		UploadConcurrency: 4,
		ReadConcurrency:   4,
		DefaultOwner:      &Owner{UID: 1000, GID: 1000},
		PerfCounters:      true,
	}

	rt, err := buildViewRuntime(cfg, cl, "/", "mount-self", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	if rt.fs != nil {
		t.Fatal("expected V2MainRuntime to leave legacy rt.fs nil")
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok || v2 == nil {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
	}

	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2 StartErr: %v", err)
	}
	t.Cleanup(func() {
		_ = rt.stop(context.Background())
	})
	srv.waitSSE(t)

	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 42}

	// 1. Mkdir + Create + Write + Flush + Read.
	var dirOut gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: 1, Caller: caller}, Mode: 0o755}, "proj", &dirOut); st != gofuse.OK {
		t.Fatalf("Mkdir: %v", st)
	}

	var createOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "hello.txt", &createOut); st != gofuse.OK {
		t.Fatalf("Create: %v", st)
	}
	if n, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller},
		Fh:       createOut.Fh,
		Offset:   0,
	}, []byte("hello-v2-fuse")); st != gofuse.OK || n != 13 {
		t.Fatalf("Write: n=%d st=%v", n, st)
	}
	if st := v2.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: createOut.Fh}); st != gofuse.OK {
		t.Fatalf("Flush: %v", st)
	}
	buf := make([]byte, 32)
	res, st := v2.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: createOut.Fh, Offset: 0, Size: 32}, buf)
	if st != gofuse.OK {
		t.Fatalf("Read: %v", st)
	}
	gotBytes, _ := res.Bytes(buf)
	if string(gotBytes) != "hello-v2-fuse" {
		t.Fatalf("Read got %q, want hello-v2-fuse", string(gotBytes))
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: createOut.Fh})

	// 2. Hardlink shares exact NodeId and Nlink=2.
	var linkOut gofuse.EntryOut
	if st := v2.Link(nil, &gofuse.LinkIn{
		InHeader:  gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller},
		Oldnodeid: createOut.NodeId,
	}, "hello-alias.txt", &linkOut); st != gofuse.OK {
		t.Fatalf("Link: %v", st)
	}
	if linkOut.NodeId != createOut.NodeId || linkOut.Nlink != 2 {
		t.Fatalf("expected hardlink same ino=%d nlink=2, got ino=%d nlink=%d", createOut.NodeId, linkOut.NodeId, linkOut.Nlink)
	}

	// 3. SetAttr chmod + Rename.
	var attrOut gofuse.AttrOut
	if st := v2.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o600,
		},
	}, &attrOut); st != gofuse.OK || attrOut.Mode&0o7777 != 0o600 {
		t.Fatalf("SetAttr mode: st=%v mode=%o", st, attrOut.Mode)
	}
	if st := v2.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller},
		Newdir:   dirOut.NodeId,
	}, "hello-alias.txt", "hello-renamed.txt"); st != gofuse.OK {
		t.Fatalf("Rename: %v", st)
	}

	// 4. SSE invalidation: foreign mutation updates cached content on shared inode.
	nodeID, ok := v2.remote.ResolveNodeID(createOut.NodeId)
	if !ok {
		t.Fatalf("expected node_id for ino %d", createOut.NodeId)
	}
	srv.mutateFileExternally(nodeID, []byte("from-remote-sse"))
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:    10,
		Op:     "write",
		Actor:  "foreign-mount",
		NodeID: nodeID,
	})
	deadline := time.Now().Add(3 * time.Second)
	for {
		var openOut gofuse.OpenOut
		if st := v2.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Flags: uint32(syscall.O_RDONLY)}, &openOut); st != gofuse.OK {
			t.Fatalf("Open after SSE: %v", st)
		}
		res, st := v2.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: openOut.Fh, Offset: 0, Size: 32}, buf)
		v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: openOut.Fh})
		if st == gofuse.OK {
			b, _ := res.Bytes(buf)
			if string(b) == "from-remote-sse" {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for SSE cache invalidation on ino %d", createOut.NodeId)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// 5. Deleted-open orphan: unlink last link while open, keep reading & writing, then release.
	if st := v2.Unlink(nil, &gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller}, "hello-renamed.txt"); st != gofuse.OK {
		t.Fatalf("Unlink alias: %v", st)
	}
	var orphanOpen gofuse.OpenOut
	if st := v2.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Flags: uint32(syscall.O_RDWR)}, &orphanOpen); st != gofuse.OK {
		t.Fatalf("Open before unlink: %v", st)
	}
	if st := v2.Unlink(nil, &gofuse.InHeader{NodeId: dirOut.NodeId, Caller: caller}, "hello.txt"); st != gofuse.OK {
		t.Fatalf("Unlink last link while open: %v", st)
	}
	if _, st := v2.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: orphanOpen.Fh, Offset: 0}, []byte("ORPH")); st != gofuse.OK {
		t.Fatalf("Write to deleted-open orphan: %v", st)
	}
	res, st = v2.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: orphanOpen.Fh, Offset: 0, Size: 32}, buf)
	if st != gofuse.OK {
		t.Fatalf("Read from deleted-open orphan: %v", st)
	}
	ob, _ := res.Bytes(buf)
	if !bytes.HasPrefix(ob, []byte("ORPH")) {
		t.Fatalf("unexpected orphan bytes: %q", string(ob))
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId, Caller: caller}, Fh: orphanOpen.Fh})

	// 6. Drain + QueueStats + StatFs.
	drainResp := v2.Drain(ctx)
	if !drainResp.OK {
		t.Fatalf("Drain failed: %+v", drainResp)
	}
	if qs := rt.queueStats(); qs == nil || qs.OpenFileHandles != 0 || qs.CommitPending != 0 {
		t.Fatalf("unexpected QueueStats after drain: %+v", qs)
	}
	var statfsOut gofuse.StatfsOut
	if st := v2.StatFs(nil, &gofuse.InHeader{NodeId: 1}, &statfsOut); st != gofuse.OK || statfsOut.Bsize != 4096 {
		t.Fatalf("StatFs: st=%v out=%+v", st, statfsOut)
	}

	// 7. ViewSwitchPreflight + ViewCachePlan + Forget drop kernel lookup refs cleanly.
	if v2.NonRootKernelLookupCount() == 0 {
		t.Fatal("expected positive kernel lookup refs before Forget")
	}
	plan, err := v2.ViewCachePlan()
	if err != nil || len(plan.inodes) < 2 {
		t.Fatalf("ViewCachePlan: err=%v plan=%+v", err, plan)
	}
	v2.Forget(createOut.NodeId, 10)
	v2.Forget(dirOut.NodeId, 10)
	if got := v2.NonRootKernelLookupCount(); got != 0 {
		t.Fatalf("expected 0 non-root kernel lookup refs after Forget, got %d", got)
	}
	if pre := v2.ViewSwitchPreflight(); !pre.OK {
		t.Fatalf("expected clean ViewSwitchPreflight, got %+v", pre)
	}
}

func TestV2RuntimeReadOnlyOmitsWriteback(t *testing.T) {
	ctx := context.Background()
	srv := newV2MockMetaServer(t)
	cl := client.New(srv.srv.URL, "test-key")

	cfg := MountConfig{
		Server:     srv.srv.URL,
		APIKey:     "test-key",
		MountPoint: t.TempDir(),
		CacheDir:   t.TempDir(),
		ReadOnly:   true,
		Exclusive:  true,
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "ro-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime RO: %v", err)
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
	}
	if v2.wb != nil {
		t.Fatal("expected ReadOnly V2MainRuntime to omit writeback layer")
	}
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2 RO: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })

	var out gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: 1}, Mode: 0o755}, "denied", &out); st != gofuse.EROFS {
		t.Fatalf("expected EROFS on ReadOnly Mkdir, got %v", st)
	}
	var rootAttr gofuse.AttrOut
	if st := v2.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 1}}, &rootAttr); st != gofuse.OK {
		t.Fatalf("expected OK on ReadOnly root GetAttr, got %v", st)
	}
}

func TestV2RuntimeCodingAgentOverlayAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	srv := newV2MockMetaServer(t)
	cl := client.New(srv.srv.URL, "test-key")
	cl.SetActor("coding-agent-actor")

	mp := t.TempDir()
	localRoot := t.TempDir()
	cacheDir := t.TempDir()
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "test-key",
		MountPoint:             mp,
		CacheDir:               cacheDir,
		LocalRoot:              localRoot,
		Profile:                "coding-agent",
		EnableGitWorkspaces:    true,
		WritePolicy:            "writeback",
		SyncMode:               "interactive",
		WriteCacheFreeRatio:    -1,
		LocalizeFreeRatio:      -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
		PerfCounters:           true,
	}

	rt, err := buildViewRuntime(cfg, cl, "/", "coding-agent-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime coding-agent: %v", err)
	}
	if rt.fs != nil {
		t.Fatal("expected coding-agent Main mount to select V2MainRuntime (rt.fs == nil)")
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok || v2 == nil {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
	}
	if v2.wb == nil || v2.git == nil || v2.localize == nil {
		t.Fatalf("expected complete 6-layer stack (wb=%v git=%v localize=%v)", v2.wb != nil, v2.git != nil, v2.localize != nil)
	}

	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	t.Cleanup(func() {
		_ = rt.stop(context.Background())
	})

	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 77}

	// 1. Normal remote file (main.go) commits via /v2/meta/* and survives Drain.
	var mainOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "main.go", &mainOut); st != gofuse.OK {
		t.Fatalf("Create main.go: %v", st)
	}
	mainBody := []byte("package main\nfunc main() {}\n")
	if n, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: mainOut.NodeId, Caller: caller},
		Fh:       mainOut.Fh,
		Offset:   0,
	}, mainBody); st != gofuse.OK || int(n) != len(mainBody) {
		t.Fatalf("Write main.go: n=%d st=%v", n, st)
	}
	if st := v2.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: mainOut.NodeId, Caller: caller}, Fh: mainOut.Fh}); st != gofuse.OK {
		t.Fatalf("Flush main.go: %v", st)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: mainOut.NodeId, Caller: caller}, Fh: mainOut.Fh})

	drainResp := v2.Drain(ctx)
	if !drainResp.OK {
		t.Fatalf("Drain after main.go: %+v", drainResp)
	}
	if drainResp.Pending.UploaderCachedBytes != 0 {
		t.Fatalf("expected 0 spilled bytes after drain, got %d", drainResp.Pending.UploaderCachedBytes)
	}
	gotMain, ok := srv.rootFileData("main.go")
	if !ok || !bytes.Equal(gotMain, mainBody) {
		t.Fatalf("remote main.go = (%q, %v), want %q", string(gotMain), ok, string(mainBody))
	}

	// 2. Local-only node_modules/pkg/index.js stays on host overlay with zero remote mutations.
	mutsBeforeLocal := srv.remoteMutations.Load()
	var nmOut gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: 1, Caller: caller}, Mode: 0o755}, "node_modules", &nmOut); st != gofuse.OK {
		t.Fatalf("Mkdir node_modules: %v", st)
	}
	var pkgOut gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: nmOut.NodeId, Caller: caller}, Mode: 0o755}, "pkg", &pkgOut); st != gofuse.OK {
		t.Fatalf("Mkdir node_modules/pkg: %v", st)
	}
	var idxOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: pkgOut.NodeId, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "index.js", &idxOut); st != gofuse.OK {
		t.Fatalf("Create node_modules/pkg/index.js: %v", st)
	}
	idxBody := []byte("module.exports = 42;\n")
	if n, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: idxOut.NodeId, Caller: caller},
		Fh:       idxOut.Fh,
		Offset:   0,
	}, idxBody); st != gofuse.OK || int(n) != len(idxBody) {
		t.Fatalf("Write index.js: n=%d st=%v", n, st)
	}
	if st := v2.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: idxOut.NodeId, Caller: caller}, Fh: idxOut.Fh}); st != gofuse.OK {
		t.Fatalf("Flush index.js: %v", st)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: idxOut.NodeId, Caller: caller}, Fh: idxOut.Fh})

	if gotMuts := srv.remoteMutations.Load(); gotMuts != mutsBeforeLocal {
		t.Fatalf("expected 0 remote mutations for local-only node_modules, got +%d", gotMuts-mutsBeforeLocal)
	}
	hostIdxPath := filepath.Join(localRoot, "overlay", "node_modules", "pkg", "index.js")
	hostIdxBytes, err := os.ReadFile(hostIdxPath)
	if err != nil {
		t.Fatalf("read host overlay file %s: %v", hostIdxPath, err)
	}
	if !bytes.Equal(hostIdxBytes, idxBody) {
		t.Fatalf("host overlay index.js = %q, want %q", string(hostIdxBytes), string(idxBody))
	}

	// Verify hybrid ReadDir merges remote main.go and local node_modules.
	dirEntries, err := v2.localize.ReadDir(ctx, 1)
	if err != nil {
		t.Fatalf("hybrid ReadDir(/): %v", err)
	}
	seen := make(map[string]bool, len(dirEntries))
	for _, de := range dirEntries {
		seen[de.Name] = true
	}
	if !seen["main.go"] || !seen["node_modules"] {
		t.Fatalf("hybrid ReadDir(/) missing expected entries: got %v", seen)
	}

	// 3. SQLite app.db (remote) + app.db-shm (transient local plane, zero remote mutations).
	var dbOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "app.db", &dbOut); st != gofuse.OK {
		t.Fatalf("Create app.db: %v", st)
	}
	dbBody := []byte("SQLite format 3\x00")
	if n, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: dbOut.NodeId, Caller: caller},
		Fh:       dbOut.Fh,
		Offset:   0,
	}, dbBody); st != gofuse.OK || int(n) != len(dbBody) {
		t.Fatalf("Write app.db: n=%d st=%v", n, st)
	}
	if resp := v2.Drain(ctx); !resp.OK {
		t.Fatalf("Drain app.db: %+v", resp)
	}
	if gotDB, ok := srv.rootFileData("app.db"); !ok || !bytes.Equal(gotDB, dbBody) {
		t.Fatalf("remote app.db = (%q, %v), want %q", string(gotDB), ok, string(dbBody))
	}

	// Keep app.db open while creating and using transient app.db-shm.
	mutsBeforeSHM := srv.remoteMutations.Load()
	var shmOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "app.db-shm", &shmOut); st != gofuse.OK {
		t.Fatalf("Create app.db-shm: %v", st)
	}
	shmBody := []byte("wal-index-shm-bytes")
	if n, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: shmOut.NodeId, Caller: caller},
		Fh:       shmOut.Fh,
		Offset:   0,
	}, shmBody); st != gofuse.OK || int(n) != len(shmBody) {
		t.Fatalf("Write app.db-shm: n=%d st=%v", n, st)
	}
	shmBuf := make([]byte, 64)
	shmRes, st := v2.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: shmOut.NodeId, Caller: caller},
		Fh:       shmOut.Fh,
		Offset:   0,
		Size:     64,
	}, shmBuf)
	if st != gofuse.OK {
		t.Fatalf("Read app.db-shm: %v", st)
	}
	shmGot, _ := shmRes.Bytes(shmBuf)
	if !bytes.Equal(shmGot, shmBody) {
		t.Fatalf("Read app.db-shm = %q, want %q", string(shmGot), string(shmBody))
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: shmOut.NodeId, Caller: caller}, Fh: shmOut.Fh})

	if gotMuts := srv.remoteMutations.Load(); gotMuts != mutsBeforeSHM {
		t.Fatalf("expected 0 remote mutations for transient app.db-shm, got +%d", gotMuts-mutsBeforeSHM)
	}
	if _, ok := srv.rootFileData("app.db-shm"); ok {
		t.Fatal("app.db-shm must not appear on remote server")
	}
	if trRoot := v2.localize.TransientOverlayRoot(); trRoot == "" {
		t.Fatal("expected non-empty TransientOverlayRoot")
	} else if _, err := os.Stat(filepath.Join(trRoot, "app.db-shm")); err != nil {
		t.Fatalf("expected app.db-shm in transient overlay %s: %v", trRoot, err)
	}

	// ViewSwitchPreflight must surface localize refusal while app.db / transient -shm exist.
	pre := v2.ViewSwitchPreflight()
	if pre.OK {
		t.Fatal("expected ViewSwitchPreflight to refuse while app.db and transient app.db-shm exist")
	}
	hasExtRefusal := false
	for _, ref := range pre.Refusals {
		if ref.Gate == "extension_state" {
			hasExtRefusal = true
			break
		}
	}
	if !hasExtRefusal {
		t.Fatalf("expected extension_state refusal from localize in ViewSwitchPreflight, got %+v", pre.Refusals)
	}

	// Unlink transient -shm and release app.db with zero remote mutations for -shm.
	if st := v2.Unlink(nil, &gofuse.InHeader{NodeId: 1, Caller: caller}, "app.db-shm"); st != gofuse.OK {
		t.Fatalf("Unlink app.db-shm: %v", st)
	}
	if gotMuts := srv.remoteMutations.Load(); gotMuts != mutsBeforeSHM {
		t.Fatalf("expected 0 remote mutations for Unlink app.db-shm, got +%d", gotMuts-mutsBeforeSHM)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dbOut.NodeId, Caller: caller}, Fh: dbOut.Fh})

	// 4. Simulated crash recovery: write crash.txt + Fsync (SyncInteractive) -> drop
	// without Drain -> fresh V2MainRuntime Init2 replays WAL and commits exact bytes.
	crashCacheDir := t.TempDir()
	crashLocalRoot := t.TempDir()
	crashMP := t.TempDir()

	crashCfg1 := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "crash-session-1",
		MountPoint:             crashMP,
		CacheDir:               crashCacheDir,
		LocalRoot:              crashLocalRoot,
		Profile:                "coding-agent",
		EnableGitWorkspaces:    true,
		WritePolicy:            "writeback",
		SyncMode:               "interactive",
		WriteCacheFreeRatio:    -1,
		LocalizeFreeRatio:      -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	cl1 := client.New(srv.srv.URL, "crash-session-1")
	cl1.SetActor("crash-session-1")
	rtCrash1, err := buildViewRuntime(crashCfg1, cl1, "/", "crash-session-1", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime crash session 1: %v", err)
	}
	v2Crash1, ok := rtCrash1.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS for crash session 1, got %T", rtCrash1.runtimeFS())
	}
	v2Crash1.Init2(ctx)
	if err := v2Crash1.StartErr(); err != nil {
		t.Fatalf("Init2 crash session 1: %v", err)
	}

	var crashOut gofuse.CreateOut
	if st := v2Crash1.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "crash.txt", &crashOut); st != gofuse.OK {
		t.Fatalf("Create crash.txt: %v", st)
	}

	// Reject remote commits for session 1 so Fsync stages to local WAL without uploading.
	srv.setRejectCommitAPIKey("crash-session-1")
	crashPayload := []byte("survives-crash-via-v2-wal-replay")
	if n, st := v2Crash1.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: crashOut.NodeId, Caller: caller},
		Fh:       crashOut.Fh,
		Offset:   0,
	}, crashPayload); st != gofuse.OK || int(n) != len(crashPayload) {
		t.Fatalf("Write crash.txt: n=%d st=%v", n, st)
	}
	if st := v2Crash1.Fsync(nil, &gofuse.FsyncIn{
		InHeader: gofuse.InHeader{NodeId: crashOut.NodeId, Caller: caller},
		Fh:       crashOut.Fh,
	}); st != gofuse.OK {
		t.Fatalf("Fsync crash.txt (SyncInteractive): %v", st)
	}
	if staged := v2Crash1.wb.StagedCount(); staged == 0 {
		t.Fatal("expected durable .wal staged on disk after SyncInteractive Fsync")
	}

	// Tear down session 1 while commits remain rejected so crash.txt never commits
	// remotely and its .wal stays intact on disk for session 2 recovery.
	_ = rtCrash1.stop(context.Background())

	if remoteBefore, ok := srv.rootFileData("crash.txt"); !ok || len(remoteBefore) != 0 {
		t.Fatalf("expected crash.txt empty on server before recovery, got (%q, %v)", string(remoteBefore), ok)
	}

	// Construct fresh V2MainRuntime with the same CacheDir & mock server.
	crashCfg2 := crashCfg1
	crashCfg2.APIKey = "crash-session-2"
	cl2 := client.New(srv.srv.URL, "crash-session-2")
	cl2.SetActor("crash-session-2")
	rtCrash2, err := buildViewRuntime(crashCfg2, cl2, "/", "crash-session-2", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime crash session 2: %v", err)
	}
	v2Crash2, ok := rtCrash2.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS for crash session 2, got %T", rtCrash2.runtimeFS())
	}
	v2Crash2.Init2(ctx)
	if err := v2Crash2.StartErr(); err != nil {
		t.Fatalf("Init2 crash session 2 (WAL replay): %v", err)
	}
	t.Cleanup(func() {
		_ = rtCrash2.stop(context.Background())
	})

	if recStats := v2Crash2.wb.RecoverStats(); recStats.RecoveredNodes < 1 {
		t.Fatalf("expected Init2 WAL recovery to replay >= 1 node, got %+v", recStats)
	}
	if staged := v2Crash2.wb.StagedCount(); staged != 0 {
		t.Fatalf("expected 0 .wal files remaining after recovery, got %d", staged)
	}
	gotCrash, ok := srv.rootFileData("crash.txt")
	if !ok || !bytes.Equal(gotCrash, crashPayload) {
		t.Fatalf("recovered remote crash.txt = (%q, %v), want %q", string(gotCrash), ok, string(crashPayload))
	}
}

func TestV2RuntimeFullStackKernelParityFeatures(t *testing.T) {
	srv := newV2MockMetaServer(t)
	localRoot := t.TempDir()
	cacheDir := t.TempDir()

	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "v2-parity-key",
		MountPoint:             t.TempDir(),
		Profile:                "coding-agent",
		LocalRoot:              localRoot,
		LocalizeFreeRatio:      -1,
		EnableGitWorkspaces:    true,
		CacheDir:               cacheDir,
		DiskReadCacheSize:      16 << 20,
		DiskReadCacheFreeRatio: -1,
		WriteCacheFreeRatio:    -1,
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		Exclusive:              true,
	}
	cl := client.New(srv.srv.URL, cfg.APIKey)
	cl.SetActor("v2-parity-actor")

	rt, err := buildViewRuntime(cfg, cl, "/", "v2-parity-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
	}
	ctx := context.Background()
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	t.Cleanup(func() {
		_ = rt.stop(context.Background())
	})

	// 1. Exclusive OpenDir sets FOPEN_KEEP_CACHE | FOPEN_CACHE_DIR.
	var dirOut gofuse.OpenOut
	if st := v2.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}}, &dirOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}
	wantDirFlags := uint32(gofuse.FOPEN_KEEP_CACHE | gofuse.FOPEN_CACHE_DIR)
	if dirOut.OpenFlags&wantDirFlags != wantDirFlags {
		t.Fatalf("OpenDir flags = %#x, want bits %#x", dirOut.OpenFlags, wantDirFlags)
	}
	v2.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, Fh: dirOut.Fh})

	// 2. Remote file Create + Write + Drain + CopyFileRange + Lseek through all 6 layers.
	var srcOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "src.bin", &srcOut); st != gofuse.OK {
		t.Fatalf("Create src.bin: %v", st)
	}
	srcData := []byte("0123456789abcdef-copy-range-payload")
	if _, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: srcOut.NodeId},
		Fh:       srcOut.Fh,
		Offset:   0,
	}, srcData); st != gofuse.OK {
		t.Fatalf("Write src.bin: %v", st)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: srcOut.NodeId}, Fh: srcOut.Fh})

	var dstOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "dst.bin", &dstOut); st != gofuse.OK {
		t.Fatalf("Create dst.bin: %v", st)
	}
	copied, st := v2.CopyFileRange(nil, &gofuse.CopyFileRangeIn{
		InHeader:  gofuse.InHeader{NodeId: srcOut.NodeId},
		FhIn:      0,
		OffIn:     4,
		NodeIdOut: dstOut.NodeId,
		FhOut:     dstOut.Fh,
		OffOut:    2,
		Len:       12,
	})
	if st != gofuse.OK || copied != 12 {
		t.Fatalf("CopyFileRange = (%d, %v), want (12, OK)", copied, st)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dstOut.NodeId}, Fh: dstOut.Fh})

	// Verify Lseek(SEEK_DATA / SEEK_HOLE / ENXIO) through all 6 layers.
	var lseekOut gofuse.LseekOut
	if st := v2.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Offset:   2,
		Whence:   3, // SEEK_DATA
	}, &lseekOut); st != gofuse.OK || lseekOut.Offset != 2 {
		t.Fatalf("Lseek SEEK_DATA = (%d, %v), want (2, OK)", lseekOut.Offset, st)
	}
	if st := v2.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Offset:   2,
		Whence:   4, // SEEK_HOLE
	}, &lseekOut); st != gofuse.OK || lseekOut.Offset != 14 {
		t.Fatalf("Lseek SEEK_HOLE = (%d, %v), want (14, OK)", lseekOut.Offset, st)
	}
	if st := v2.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Offset:   14,
		Whence:   3, // SEEK_DATA at EOF -> ENXIO
	}, &lseekOut); st != gofuse.Status(syscall.ENXIO) {
		t.Fatalf("Lseek SEEK_DATA at EOF = %v, want ENXIO", st)
	}

	if resp := v2.Drain(ctx); !resp.OK {
		t.Fatalf("Drain failed: %+v", resp)
	}
	gotDst, ok := srv.rootFileData("dst.bin")
	wantDst := append([]byte{0, 0}, srcData[4:16]...)
	if !ok || !bytes.Equal(gotDst, wantDst) {
		t.Fatalf("remote dst.bin = (%x, %v), want %x", gotDst, ok, wantDst)
	}

	// 3. Local overlay file uses zero-copy ReadResultFd via Adapter.Read.
	var nmOut gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID},
		Mode:     0o755,
	}, "node_modules", &nmOut); st != gofuse.OK {
		t.Fatalf("Mkdir node_modules: %v", st)
	}
	var locOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: nmOut.NodeId},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "bundle.js", &locOut); st != gofuse.OK {
		t.Fatalf("Create node_modules/bundle.js: %v", st)
	}
	locPayload := []byte("export const zeroCopy = true;\n")
	if _, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: locOut.NodeId},
		Fh:       locOut.Fh,
		Offset:   0,
	}, locPayload); st != gofuse.OK {
		t.Fatalf("Write local file: %v", st)
	}
	readBuf := make([]byte, len(locPayload))
	res, st := v2.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: locOut.NodeId},
		Fh:       locOut.Fh,
		Offset:   0,
		Size:     uint32(len(locPayload)),
	}, readBuf)
	if st != gofuse.OK {
		t.Fatalf("Read local file: %v", st)
	}
	gotLocal, bst := res.Bytes(readBuf)
	if bst != gofuse.OK || !bytes.Equal(gotLocal, locPayload) {
		t.Fatalf("ReadResultFd bytes = (%q, %v), want %q", string(gotLocal), bst, string(locPayload))
	}
	res.Done()
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: locOut.NodeId}, Fh: locOut.Fh})
}

func TestV2POSIXComplianceZeroModeOwnerFallocateRename(t *testing.T) {
	srv := newV2MockMetaServer(t)
	cacheDir := t.TempDir()
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "v2-posix-key",
		MountPoint:             t.TempDir(),
		CacheDir:               cacheDir,
		DiskReadCacheSize:      16 << 20,
		DiskReadCacheFreeRatio: -1,
		WriteCacheFreeRatio:    -1,
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		Exclusive:              true,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	cl := client.New(srv.srv.URL, cfg.APIKey)
	cl.SetActor("v2-posix-actor")

	rt, err := buildViewRuntime(cfg, cl, "/", "v2-posix-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
	}
	ctx := context.Background()
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })

	// 1. Explicit mode 0000 round-trip through Adapter -> Localize -> Posix -> Writeback -> Cache -> Remote.
	var zOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{
			NodeId: gofuse.FUSE_ROOT_ID,
			Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 0, Gid: 0}},
		},
		Flags: uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
		Mode:  0,
	}, "zero0000.txt", &zOut); st != gofuse.OK {
		t.Fatalf("Create zero0000.txt: %v", st)
	}
	if zOut.Mode&0o7777 != 0 || zOut.Uid != 0 || zOut.Gid != 0 {
		t.Fatalf("Create zero0000.txt: mode=%#o owner=%d:%d, want 0 and 0:0", zOut.Mode&0o7777, zOut.Uid, zOut.Gid)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: zOut.NodeId}, Fh: zOut.Fh})
	if resp := v2.Drain(ctx); !resp.OK {
		t.Fatalf("Drain after zero0000 create: %+v", resp)
	}
	var zAttr gofuse.AttrOut
	if st := v2.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: zOut.NodeId}}, &zAttr); st != gofuse.OK {
		t.Fatalf("GetAttr zero0000.txt: %v", st)
	}
	if zAttr.Mode&0o7777 != 0 || zAttr.Uid != 0 || zAttr.Gid != 0 {
		t.Fatalf("post-drain GetAttr zero0000.txt: mode=%#o owner=%d:%d, want 0 and 0:0", zAttr.Mode&0o7777, zAttr.Uid, zAttr.Gid)
	}

	// 2. Fast local chown issues 0 remote mutations.
	mutBefore := srv.remoteMutations.Load()
	if st := v2.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{
				NodeId: zOut.NodeId,
				Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 0, Gid: 0}},
			},
			Valid: gofuse.FATTR_UID | gofuse.FATTR_GID,
			Owner: gofuse.Owner{Uid: 65534, Gid: 65533},
		},
	}, &zAttr); st != gofuse.OK || zAttr.Uid != 65534 || zAttr.Gid != 65533 {
		t.Fatalf("chown zero0000.txt: st=%v owner=%d:%d", st, zAttr.Uid, zAttr.Gid)
	}
	if srv.remoteMutations.Load() != mutBefore {
		t.Fatalf("fast local chown triggered %d remote mutations, want 0", srv.remoteMutations.Load()-mutBefore)
	}

	// 3. Fallocate FALLOC_FL_ZERO_RANGE + EOPNOTSUPP on unsupported mode + RENAME_EXCHANGE EINVAL.
	var fOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "fa.bin", &fOut); st != gofuse.OK {
		t.Fatalf("Create fa.bin: %v", st)
	}
	if _, st := v2.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: fOut.NodeId}, Fh: fOut.Fh}, []byte("abcdefgh")); st != gofuse.OK {
		t.Fatalf("Write fa.bin: %v", st)
	}
	if st := v2.Fallocate(nil, &gofuse.FallocateIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId},
		Offset:   2,
		Length:   10,
		Mode:     0x10, // FALLOC_FL_ZERO_RANGE
	}); st != gofuse.OK {
		t.Fatalf("Fallocate ZERO_RANGE = %v, want OK", st)
	}
	if st := v2.Fallocate(nil, &gofuse.FallocateIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId},
		Offset:   0,
		Length:   4,
		Mode:     0x08, // FALLOC_FL_COLLAPSE_RANGE
	}); st != gofuse.Status(syscall.EOPNOTSUPP) {
		t.Fatalf("Fallocate COLLAPSE_RANGE = %v, want EOPNOTSUPP", st)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fOut.NodeId}, Fh: fOut.Fh})
	if resp := v2.Drain(ctx); !resp.OK {
		t.Fatalf("Drain after fallocate: %+v", resp)
	}
	if st := v2.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID},
		Newdir:   gofuse.FUSE_ROOT_ID,
		Flags:    2, // RENAME_EXCHANGE
	}, "fa.bin", "zero0000.txt"); st != gofuse.EINVAL {
		t.Fatalf("Rename RENAME_EXCHANGE = %v, want EINVAL", st)
	}

	// 4. Rename dir onto dir containing a mount-local special file returns ENOTEMPTY.
	var d1, d2, fifo gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, Mode: 0o755}, "d1", &d1); st != gofuse.OK {
		t.Fatalf("Mkdir d1: %v", st)
	}
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, Mode: 0o755}, "d2", &d2); st != gofuse.OK {
		t.Fatalf("Mkdir d2: %v", st)
	}
	if st := v2.Mknod(nil, &gofuse.MknodIn{
		InHeader: gofuse.InHeader{NodeId: d2.NodeId},
		Mode:     syscall.S_IFIFO | 0o644,
	}, "p", &fifo); st != gofuse.OK {
		t.Fatalf("Mknod d2/p: %v", st)
	}
	if st := v2.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID},
		Newdir:   gofuse.FUSE_ROOT_ID,
	}, "d1", "d2"); st != gofuse.Status(syscall.ENOTEMPTY) {
		t.Fatalf("Rename d1 -> non-empty(special) d2 = %v, want ENOTEMPTY", st)
	}
}

func TestV2RuntimeUserspacePermissionsFullStack(t *testing.T) {
	srv := newV2MockMetaServer(t)
	cfg := MountConfig{
		Server:                 srv.srv.URL,
		APIKey:                 "v2-perm-key",
		MountPoint:             t.TempDir(),
		CacheDir:               t.TempDir(),
		LocalRoot:              t.TempDir(),
		Profile:                "coding-agent",
		EnableGitWorkspaces:    true,
		AllowOther:             false,
		WritePolicy:            "writeback",
		SyncMode:               "strict",
		WriteCacheFreeRatio:    -1,
		LocalizeFreeRatio:      -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
	}
	cl := client.New(srv.srv.URL, cfg.APIKey)
	cl.SetActor("v2-perm-actor")

	rt, err := buildViewRuntime(cfg, cl, "/", "v2-perm-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
	}
	ctx := context.Background()
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })

	user := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// 1. chmod 0000 dir -> OpenDir returns EACCES through Localize -> Git -> Posix!
	var dOut gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: user},
		Mode:     0o755,
	}, "locked-dir", &dOut); st != gofuse.OK {
		t.Fatalf("Mkdir locked-dir: %v", st)
	}
	var aOut gofuse.AttrOut
	if st := v2.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: user},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o000,
		},
	}, &aOut); st != gofuse.OK {
		t.Fatalf("chmod 0000 locked-dir: %v", st)
	}
	var dirOpen gofuse.OpenOut
	if st := v2.OpenDir(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: user},
	}, &dirOpen); st != gofuse.EACCES {
		t.Fatalf("OpenDir on 0000 dir through full stack = %v, want EACCES", st)
	}
	var subOut gofuse.EntryOut
	if st := v2.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: user},
		Mode:     0o755,
	}, "child", &subOut); st != gofuse.EACCES {
		t.Fatalf("Mkdir inside 0000 dir = %v, want EACCES", st)
	}

	// Drain step 1's background chmod(0000) SetAttr before measuring step 2's
	// deferred Create so the earlier metadata flush cannot land mid-check.
	if resp := v2.Drain(ctx); !resp.OK {
		t.Fatalf("Drain after locked-dir chmod: %+v", resp)
	}

	// 2. 0444 file -> Access(W_OK) returns EACCES, Open(O_WRONLY) returns EACCES,
	// path truncate returns EACCES, while non-O_EXCL Create was deferred with 0 immediate RPCs!
	mutsBefore := srv.remoteMutations.Load()
	var fOut gofuse.CreateOut
	if st := v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: user},
		Mode:     0o444,
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
	}, "readonly.txt", &fOut); st != gofuse.OK {
		t.Fatalf("Create readonly.txt: %v", st)
	}
	if srv.remoteMutations.Load() != mutsBefore {
		t.Fatalf("non-O_EXCL Create in PolicyWriteBack hit server synchronously (+%d mutations)", srv.remoteMutations.Load()-mutsBefore)
	}
	if _, st := v2.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId, Caller: user},
		Fh:       fOut.Fh,
	}, []byte("hello")); st != gofuse.OK {
		t.Fatalf("Write to creating fd of 0444 file: %v", st)
	}
	v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fOut.NodeId, Caller: user}, Fh: fOut.Fh})

	if st := v2.Access(nil, &gofuse.AccessIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId, Caller: user},
		Mask:     gofuse.W_OK,
	}); st != gofuse.EACCES {
		t.Fatalf("Access(W_OK) on 0444 file = %v, want EACCES", st)
	}
	var openOut gofuse.OpenOut
	if st := v2.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId, Caller: user},
		Flags:    uint32(os.O_WRONLY),
	}, &openOut); st != gofuse.EACCES {
		t.Fatalf("Open(O_WRONLY) on 0444 file = %v, want EACCES", st)
	}
	if st := v2.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: fOut.NodeId, Caller: user},
			Valid:    gofuse.FATTR_SIZE,
			Size:     1,
		},
	}, &aOut); st != gofuse.EACCES {
		t.Fatalf("path truncate on 0444 file = %v, want EACCES", st)
	}
	if resp := v2.Drain(ctx); !resp.OK {
		t.Fatalf("Drain: %+v", resp)
	}
	if got, ok := srv.rootFileData("readonly.txt"); !ok || string(got) != "hello" {
		t.Fatalf("readonly.txt on server = (%q, %v), want hello", string(got), ok)
	}
}

func TestV2RuntimeOnUnmountPerfSummary(t *testing.T) {
	t.Run("enabled", func(t *testing.T) {
		ctx := context.Background()
		srv := newV2MockMetaServer(t)
		cl := client.New(srv.srv.URL, "v2-perf-key")
		cl.SetActor("v2-perf-actor")

		cfg := MountConfig{
			Server:       srv.srv.URL,
			APIKey:       "v2-perf-key",
			MountPoint:   t.TempDir(),
			CacheDir:     t.TempDir(),
			WritePolicy:  "close-sync",
			SyncMode:     "strict",
			DefaultOwner: &Owner{UID: 1000, GID: 1000},
			PerfCounters: true,
		}
		rt, err := buildViewRuntime(cfg, cl, "/", "v2-perf-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("buildViewRuntime: %v", err)
		}
		v2, ok := rt.runtimeFS().(*v2RuntimeFS)
		if !ok {
			t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
		}
		v2.Init2(ctx)
		if err := v2.StartErr(); err != nil {
			t.Fatalf("Init2: %v", err)
		}
		t.Cleanup(func() { _ = rt.stop(context.Background()) })

		caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 99}
		var out gofuse.CreateOut
		if st := v2.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: caller},
			Mode:     0o644,
			Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
		}, "perf.txt", &out); st != gofuse.OK {
			t.Fatalf("Create perf.txt: %v", st)
		}
		if _, st := v2.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
			Offset:   0,
		}, []byte("perf-payload")); st != gofuse.OK {
			t.Fatalf("Write perf.txt: %v", st)
		}
		if st := v2.Flush(nil, &gofuse.FlushIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		}); st != gofuse.OK {
			t.Fatalf("Flush perf.txt: %v", st)
		}
		v2.Release(nil, &gofuse.ReleaseIn{
			InHeader: gofuse.InHeader{NodeId: out.NodeId, Caller: caller},
			Fh:       out.Fh,
		})
		if resp := v2.Drain(ctx); !resp.OK {
			t.Fatalf("Drain: %+v", resp)
		}

		v2.perf.RecordGitWorkspaceRefresh(false)
		v2.perf.RecordGitWorkspaceRefresh(true)

		var buf bytes.Buffer
		v2.stderr = &buf
		v2.OnUnmount()

		if !v2.Unmounted() {
			t.Fatal("expected v2.Unmounted() to be true after OnUnmount")
		}
		got := buf.String()

		const wantGitLine = "drive9: perf git_workspace refresh=2 forced_refresh=1\n"
		if !strings.Contains(got, "drive9: FUSE perf summary uptime=") {
			t.Fatalf("missing FUSE perf summary header in OnUnmount output:\n%s", got)
		}
		if !strings.Contains(got, "fuse perf summary (uptime ") {
			t.Fatalf("missing perf summary body in OnUnmount output:\n%s", got)
		}
		if !strings.Contains(got, wantGitLine) {
			t.Fatalf("missing %q in OnUnmount output:\n%s", wantGitLine, got)
		}
		if !strings.Contains(got, "drive9: perf remote ") {
			t.Fatalf("missing remote perf line in OnUnmount output:\n%s", got)
		}
		if !strings.Contains(got, "drive9: perf fuse ") {
			t.Fatalf("missing fuse perf line in OnUnmount output:\n%s", got)
		}
		commitRE := regexp.MustCompile(`(?m)^drive9: perf commit enqueue=\d+ enqueue_errors=0 retries=\d+ success=\d+ failure=0$`)
		if !commitRE.MatchString(got) {
			t.Fatalf("missing commit perf line matching %s in OnUnmount output:\n%s", commitRE, got)
		}

		idxSummary := strings.Index(got, "drive9: FUSE perf summary uptime=")
		idxGit := strings.Index(got, "drive9: perf git_workspace ")
		idxRemote := strings.Index(got, "drive9: perf remote ")
		idxFuse := strings.Index(got, "drive9: perf fuse ")
		idxCommit := strings.Index(got, "drive9: perf commit ")
		if idxSummary < 0 || idxSummary >= idxGit || idxGit >= idxRemote || idxRemote >= idxFuse || idxFuse >= idxCommit {
			t.Fatalf("unexpected perf summary section order (summary=%d git=%d remote=%d fuse=%d commit=%d):\n%s",
				idxSummary, idxGit, idxRemote, idxFuse, idxCommit, got)
		}
	})

	t.Run("disabled", func(t *testing.T) {
		ctx := context.Background()
		srv := newV2MockMetaServer(t)
		cl := client.New(srv.srv.URL, "v2-noperf-key")

		cfg := MountConfig{
			Server:       srv.srv.URL,
			APIKey:       "v2-noperf-key",
			MountPoint:   t.TempDir(),
			CacheDir:     t.TempDir(),
			WritePolicy:  "close-sync",
			SyncMode:     "strict",
			PerfCounters: false,
		}
		rt, err := buildViewRuntime(cfg, cl, "/", "v2-noperf-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("buildViewRuntime: %v", err)
		}
		v2, ok := rt.runtimeFS().(*v2RuntimeFS)
		if !ok {
			t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
		}
		v2.Init2(ctx)
		if err := v2.StartErr(); err != nil {
			t.Fatalf("Init2: %v", err)
		}
		t.Cleanup(func() { _ = rt.stop(context.Background()) })

		var buf bytes.Buffer
		v2.stderr = &buf
		v2.OnUnmount()

		if !v2.Unmounted() {
			t.Fatal("expected v2.Unmounted() to be true after OnUnmount")
		}
		if buf.Len() != 0 {
			t.Fatalf("expected no perf output when PerfCounters=false, got:\n%s", buf.String())
		}
	})
}

/* Full-Stack Exclusive Adapter + Writeback + Cache Concurrency Tests */

// delayedWriteSegmentsFS adds a small latency to remote writes and implements
// BatchWriter so the full adapter -> posix -> writeback -> cache stack exercises
// the real WriteSegments + flushInode + GetAttr/ReadDirPlus overlap window.
type delayedWriteSegmentsFS struct {
	*inofs.MemFS
	writeDelay time.Duration
}

var _ inofs.BatchWriter = (*delayedWriteSegmentsFS)(nil)

func (d *delayedWriteSegmentsFS) WriteSegments(
	ctx context.Context,
	ino uint64,
	segments []inofs.WriteSegment,
	expectedSize *int64,
) (inofs.Attr, error) {
	if d.writeDelay > 0 {
		timer := time.NewTimer(d.writeDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return inofs.Attr{}, ctx.Err()
		}
	}
	for _, seg := range segments {
		if _, err := d.WriteAt(ctx, ino, seg.Offset, seg.Data); err != nil {
			return inofs.Attr{}, err
		}
	}
	if expectedSize != nil {
		if _, err := d.SetAttr(ctx, ino, inofs.SetAttrRequest{Size: expectedSize}); err != nil {
			return inofs.Attr{}, err
		}
	}
	return d.GetAttr(ctx, ino)
}

func parseAdapterDirPlusEntries(buf []byte) []struct {
	name string
	out  gofuse.EntryOut
} {
	const direntSize = 24
	entryOutSize := int(unsafe.Sizeof(gofuse.EntryOut{}))
	var res []struct {
		name string
		out  gofuse.EntryOut
	}
	for pos := 0; pos+entryOutSize+direntSize <= len(buf); {
		var eo gofuse.EntryOut
		copy(unsafe.Slice((*byte)(unsafe.Pointer(&eo)), entryOutSize), buf[pos:pos+entryOutSize])
		dp := pos + entryOutSize
		off := binary.LittleEndian.Uint64(buf[dp+8 : dp+16])
		nameLen := int(binary.LittleEndian.Uint32(buf[dp+16 : dp+20]))
		if off == 0 || nameLen == 0 || nameLen > inofs.MaxNameLen || dp+direntSize+nameLen > len(buf) {
			break
		}
		name := string(buf[dp+direntSize : dp+direntSize+nameLen])
		res = append(res, struct {
			name string
			out  gofuse.EntryOut
		}{name: name, out: eo})
		padding := (8 - (nameLen & 7)) & 7
		pos = dp + direntSize + nameLen + padding
	}
	return res
}

func buildExclusiveV2Stack(t *testing.T, backend inofs.Filesystem) *adapter.Adapter {
	t.Helper()
	ctx := context.Background()

	cacheFS := inofscache.New(backend, inofscache.Config{
		Exclusive:   true,
		AttrTTL:     time.Hour,
		EntryTTL:    time.Hour,
		DirTTL:      time.Hour,
		NegativeTTL: time.Hour,
	})
	wbFS, err := inofswb.New(cacheFS, inofswb.Config{
		Policy:    inofswb.PolicyWriteBack,
		SyncMode:  inofswb.SyncStrict,
		Exclusive: true,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	posixFS := inofsposix.New(wbFS, inofsposix.Config{})
	a := adapter.New(posixFS, adapter.Config{
		FSName:    "drive9-v2-stack-test",
		Exclusive: true,
		AttrTTL:   time.Hour,
		EntryTTL:  time.Hour,
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("adapter.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = a.Stop(stopCtx)
	})
	return a
}

// TestV2FullStackAppendNeverRegressesSizeUnderConcurrentGetAttrAndReadDirPlus
// exercises the full adapter -> posix -> writeback -> cache stack under
// exclusive mode (AttrTTL=1h, SyncStrict, non-KWB) and verifies that concurrent
// GetAttr and ReadDirPlus calls during Fsync never report a pre-flush size that
// would roll kernel i_size backwards and corrupt O_APPEND writes.
func TestV2FullStackAppendNeverRegressesSizeUnderConcurrentGetAttrAndReadDirPlus(t *testing.T) {
	backend := &delayedWriteSegmentsFS{
		MemFS:      inofs.NewMemFS(),
		writeDelay: 2 * time.Millisecond,
	}
	a := buildExclusiveV2Stack(t, backend)

	var appendDirOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Mode:     0o755,
	}, "append", &appendDirOut); st != gofuse.OK {
		t.Fatalf("Mkdir append: %v", st)
	}

	const (
		workers   = 4
		appendCnt = 12
	)
	type fileState struct {
		mu        sync.Mutex
		ino       uint64
		committed uint64 // kernel i_size committed by sequential O_APPEND + Fsync
		name      string
	}
	files := make([]fileState, workers)
	for w := range workers {
		files[w].name = fmt.Sprintf("w%d.log", w)
	}

	var (
		stopReaders atomic.Bool
		readDirOps  atomic.Int64
		getAttrOps  atomic.Int64
		errMu       sync.Mutex
		errs        []string
		wgReaders   sync.WaitGroup
	)
	recordErr := func(format string, args ...any) {
		errMu.Lock()
		errs = append(errs, fmt.Sprintf(format, args...))
		errMu.Unlock()
	}

	// Concurrent readers hammering OpenDir+ReadDirPlus and GetAttr on append/.
	for range 2 {
		wgReaders.Add(1)
		go func() {
			defer wgReaders.Done()
			buf := make([]byte, 8192)
			for !stopReaders.Load() {
				var committedSnap [workers]uint64
				for i := range files {
					files[i].mu.Lock()
					committedSnap[i] = files[i].committed
					files[i].mu.Unlock()
				}
				var dirOut gofuse.OpenOut
				if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId}}, &dirOut); st != gofuse.OK {
					recordErr("reader OpenDir failed: %v", st)
				} else {
					clear(buf)
					dlist := gofuse.NewDirEntryList(buf, 0)
					if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
						InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId},
						Fh:       dirOut.Fh,
						Offset:   0,
					}, dlist); st != gofuse.OK {
						recordErr("reader ReadDirPlus failed: %v", st)
					} else {
						readDirOps.Add(1)
						for _, pe := range parseAdapterDirPlusEntries(buf) {
							if pe.out.NodeId == 0 {
								continue
							}
							for i := range files {
								if pe.name != files[i].name {
									continue
								}
								if pe.out.Size < committedSnap[i] {
									recordErr("ReadDirPlus returned stale EntryOut for %s: size=%d < committed=%d", pe.name, pe.out.Size, committedSnap[i])
								}
							}
						}
					}
					a.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId}, Fh: dirOut.Fh})
				}

				for i := range files {
					files[i].mu.Lock()
					ino := files[i].ino
					committedBefore := files[i].committed
					files[i].mu.Unlock()
					if ino == 0 {
						continue
					}
					var attrOut gofuse.AttrOut
					if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: ino}}, &attrOut); st != gofuse.OK {
						recordErr("reader GetAttr(%s) failed: %v", files[i].name, st)
					} else {
						getAttrOps.Add(1)
						if attrOut.Size < committedBefore {
							recordErr("GetAttr regressed size for %s: got %d < committedBefore %d", files[i].name, attrOut.Size, committedBefore)
						}
					}
				}
			}
		}()
	}

	var wgWriters sync.WaitGroup
	for w := range workers {
		wgWriters.Add(1)
		go func(worker int) {
			defer wgWriters.Done()
			var expected bytes.Buffer
			for i := range appendCnt {
				line := fmt.Appendf(nil, "worker=%d index=%02d append-ok\n", worker, i)
				var fh uint64
				var ino uint64
				if i == 0 {
					var cOut gofuse.CreateOut
					if st := a.Create(nil, &gofuse.CreateIn{
						InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId},
						Flags:    uint32(os.O_WRONLY | os.O_CREATE | os.O_APPEND),
						Mode:     0o644,
					}, files[worker].name, &cOut); st != gofuse.OK {
						recordErr("worker %d Create: %v", worker, st)
						return
					}
					ino = cOut.NodeId
					fh = cOut.Fh
					files[worker].mu.Lock()
					files[worker].ino = ino
					files[worker].mu.Unlock()
				} else {
					files[worker].mu.Lock()
					ino = files[worker].ino
					files[worker].mu.Unlock()
					var oOut gofuse.OpenOut
					if st := a.Open(nil, &gofuse.OpenIn{
						InHeader: gofuse.InHeader{NodeId: ino},
						Flags:    uint32(os.O_WRONLY | os.O_APPEND),
					}, &oOut); st != gofuse.OK {
						recordErr("worker %d Open iter %d: %v", worker, i, st)
						return
					}
					fh = oOut.Fh
				}

				// Simulate kernel computing O_APPEND offset from GetAttr.
				var attrOut gofuse.AttrOut
				if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: ino}}, &attrOut); st != gofuse.OK {
					recordErr("worker %d GetAttr iter %d: %v", worker, i, st)
					return
				}
				off := attrOut.Size
				if n, st := a.Write(nil, &gofuse.WriteIn{
					InHeader: gofuse.InHeader{NodeId: ino},
					Fh:       fh,
					Offset:   off,
				}, line); st != gofuse.OK || int(n) != len(line) {
					recordErr("worker %d Write iter %d: (%d, %v)", worker, i, n, st)
					return
				}
				expected.Write(line)
				files[worker].mu.Lock()
				files[worker].committed = uint64(expected.Len())
				files[worker].mu.Unlock()
				if st := a.Fsync(nil, &gofuse.FsyncIn{
					InHeader: gofuse.InHeader{NodeId: ino},
					Fh:       fh,
				}); st != gofuse.OK {
					recordErr("worker %d Fsync iter %d: %v", worker, i, st)
					return
				}
				a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh})
			}

			// Verify full persisted file content matches expected byte-for-byte.
			files[worker].mu.Lock()
			ino := files[worker].ino
			files[worker].mu.Unlock()
			var rOut gofuse.OpenOut
			if st := a.Open(nil, &gofuse.OpenIn{
				InHeader: gofuse.InHeader{NodeId: ino},
				Flags:    uint32(os.O_RDONLY),
			}, &rOut); st != gofuse.OK {
				recordErr("worker %d final Open: %v", worker, st)
				return
			}
			defer a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: rOut.Fh})
			rr, st := a.Read(nil, &gofuse.ReadIn{
				InHeader: gofuse.InHeader{NodeId: ino},
				Fh:       rOut.Fh,
				Offset:   0,
				Size:     uint32(expected.Len() + 128),
			}, make([]byte, expected.Len()+128))
			if st != gofuse.OK {
				recordErr("worker %d final Read: %v", worker, st)
				return
			}
			got, _ := rr.Bytes(nil)
			if !bytes.Equal(got, expected.Bytes()) {
				recordErr("worker %d content mismatch: got %d bytes, want %d bytes", worker, len(got), expected.Len())
			}
		}(w)
	}

	wgWriters.Wait()
	stopReaders.Store(true)
	wgReaders.Wait()

	if len(errs) > 0 {
		t.Fatalf("full-stack O_APPEND + concurrent GetAttr/ReadDirPlus failures (%d): %s", len(errs), errs[0])
	}
	if readDirOps.Load() == 0 || getAttrOps.Load() == 0 {
		t.Fatalf("expected concurrent reads to exercise assertions: readDirOps=%d getAttrOps=%d", readDirOps.Load(), getAttrOps.Load())
	}
}

// TestV2FullStackDeepMkdirOpenDirRmdirUnderSiblingRenameLoop reproduces the
// pjdfstest rename/02.t + rename/09.t concurrency pattern across the full
// adapter -> posix -> writeback -> cache stack and verifies zero EAGAIN errors.
func TestV2FullStackDeepMkdirOpenDirRmdirUnderSiblingRenameLoop(t *testing.T) {
	backend := inofs.NewMemFS()
	a := buildExclusiveV2Stack(t, backend)

	var sibDir, deepRoot, dAOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "sibling", &sibDir); st != gofuse.OK {
		t.Fatalf("Mkdir sibling: %v", st)
	}
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: sibDir.NodeId}, Mode: 0o755}, "dA", &dAOut); st != gofuse.OK {
		t.Fatalf("Mkdir dA: %v", st)
	}
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "deep", &deepRoot); st != gofuse.OK {
		t.Fatalf("Mkdir deep: %v", st)
	}

	var (
		stop      atomic.Bool
		renames   atomic.Int64
		renameErr atomic.Value
		wg        sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		from, to := "dA", "dB"
		for !stop.Load() {
			if st := a.Rename(nil, &gofuse.RenameIn{
				InHeader: gofuse.InHeader{NodeId: sibDir.NodeId},
				Newdir:   sibDir.NodeId,
			}, from, to); st != gofuse.OK {
				renameErr.Store(fmt.Sprintf("sibling Rename(%s -> %s): %v", from, to, st))
				return
			}
			from, to = to, from
			renames.Add(1)
		}
	}()

	// Wait until sibling renames are actively running.
	deadline := time.Now().Add(2 * time.Second)
	for renames.Load() < 5 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	const (
		rounds = 5
		depth  = 15
	)
	buf := make([]byte, 4096)
	for round := range rounds {
		parent := deepRoot.NodeId
		chain := make([]struct {
			parent uint64
			ino    uint64
			name   string
		}, 0, depth)

		for lvl := range depth {
			name := fmt.Sprintf("r%d_l%02d", round, lvl)
			var out gofuse.EntryOut
			if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: parent}, Mode: 0o755}, name, &out); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d level %d Mkdir(%s): %v", round, lvl, name, st)
			}
			// Mimic GNU mkdir -p opening each newly created directory via O_DIRECTORY.
			var dirOut gofuse.OpenOut
			if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}}, &dirOut); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d level %d OpenDir(%s): %v (must not return EAGAIN)", round, lvl, name, st)
			}
			dlist := gofuse.NewDirEntryList(buf, 0)
			if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: dirOut.Fh, Offset: 0}, dlist); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d level %d ReadDirPlus(%s): %v", round, lvl, name, st)
			}
			a.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: dirOut.Fh})
			chain = append(chain, struct {
				parent uint64
				ino    uint64
				name   string
			}{parent: parent, ino: out.NodeId, name: name})
			parent = out.NodeId
		}

		// Mimic GNU rm -rf walking bottom-up with OpenDir + ReadDirPlus + Rmdir.
		for i := len(chain) - 1; i >= 0; i-- {
			node := chain[i]
			var dirOut gofuse.OpenOut
			if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: node.ino}}, &dirOut); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d rm-rf OpenDir(%s): %v", round, node.name, st)
			}
			dlist := gofuse.NewDirEntryList(buf, 0)
			if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: node.ino}, Fh: dirOut.Fh, Offset: 0}, dlist); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d rm-rf ReadDirPlus(%s): %v", round, node.name, st)
			}
			a.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: node.ino}, Fh: dirOut.Fh})
			if st := a.Rmdir(nil, &gofuse.InHeader{NodeId: node.parent}, node.name); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d Rmdir(%s): %v", round, node.name, st)
			}
		}
	}

	stop.Store(true)
	wg.Wait()
	if errMsg, ok := renameErr.Load().(string); ok && errMsg != "" {
		t.Fatalf("sibling rename worker failed: %s", errMsg)
	}
	if renames.Load() == 0 {
		t.Fatal("expected concurrent sibling renames to run")
	}
}
