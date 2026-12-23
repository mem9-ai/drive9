package fuse

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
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

	capProbes atomic.Int32
	sseMu     sync.Mutex
	sseChans  map[chan string]struct{}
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
		objects:  make(map[string][]byte),
		sseChans: make(map[chan string]struct{}),
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.srv.Close)
	return m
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
		m.mu.Lock()
		defer m.mu.Unlock()
		n, ok := m.nodes[req.NodeID]
		if !ok {
			writeV2TestErr(w, http.StatusNotFound, client.V2MetaErrCodeNotFound, 2, "not found")
			return
		}
		writeV2TestJSON(w, http.StatusOK, client.V2MetaGetAttrResponse{Attr: m.attrLocked(n)})
	case "/v2/meta/setattr":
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

func TestV2MainRuntimeSelectionMatrix(t *testing.T) {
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

	tests := []struct {
		name          string
		cfg           MountConfig
		cl            *client.Client
		viewLocalRoot string
		binding       mountstate.SwitchBinding
		wantV2        bool
		wantNoProbe   bool
	}{
		{
			name:   "pure main with v2 server selects V2MainRuntime",
			cfg:    MountConfig{Server: v2Srv.srv.URL},
			cl:     v2Client,
			wantV2: true,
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
			name:          "local-root overlay stays on LegacyRuntime without probing",
			cfg:           MountConfig{Server: v2Srv.srv.URL, LocalRoot: "/tmp/local"},
			cl:            v2Client,
			viewLocalRoot: "/tmp/local",
			wantV2:        false,
			wantNoProbe:   true,
		},
		{
			name:        "git workspace overlay stays on LegacyRuntime without probing",
			cfg:         MountConfig{Server: v2Srv.srv.URL, EnableGitWorkspaces: true},
			cl:          v2Client,
			wantV2:      false,
			wantNoProbe: true,
		},
		{
			name:        "append-log patterns stay on LegacyRuntime without probing",
			cfg:         MountConfig{Server: v2Srv.srv.URL, AppendLogPatterns: []string{"*.log"}},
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
			caps, got := shouldUseV2MainRuntime(ctx, tc.cfg, tc.cl, "/", tc.viewLocalRoot, tc.binding)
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
	nodeID, ok := v2.remote.NodeIDForIno(createOut.NodeId)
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
