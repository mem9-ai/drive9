package git

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/gitcache"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/localize"
)

/* Mock Git Workspace HTTP Server */

type mockGitServer struct {
	mu                sync.RWMutex
	workspaces        []client.GitWorkspace
	trees             map[string]map[string][]client.GitTreeNode   // wsID -> commitSHA -> nodes
	overlays          map[string]map[string]client.GitOverlayEntry // wsID -> relPath -> entry
	states            map[string]client.GitState                   // wsID -> state
	packs             map[string][]client.GitObjectPack            // wsID -> packs
	indexRev          int64
	noIndex           bool
	listCalls         atomic.Int64
	putCalls          atomic.Int64
	renameCalls       atomic.Int64
	renameStatusCalls atomic.Int64
	renameAbortCalls  atomic.Int64
	failState         atomic.Bool
}

const (
	mockRenameOpPrefix      = "rename-op:"
	mockRenameDstOpPrefix   = "rename-dst-op:"
	mockRenameAbortOpPrefix = "rename-abort-op:"
)

func isMockInternalStorageRef(storageType, storageRef string) bool {
	return strings.TrimSpace(storageType) == "" &&
		(strings.HasPrefix(storageRef, mockRenameOpPrefix) ||
			strings.HasPrefix(storageRef, mockRenameDstOpPrefix) ||
			strings.HasPrefix(storageRef, mockRenameAbortOpPrefix))
}

func sanitizeMockStorageRef(storageType, storageRef string) string {
	if isMockInternalStorageRef(storageType, storageRef) {
		return ""
	}
	return storageRef
}

func sanitizeMockOverlayEntry(e client.GitOverlayEntry) client.GitOverlayEntry {
	e.StorageRef = sanitizeMockStorageRef(e.StorageType, e.StorageRef)
	return e
}

func parseMockRenameMarker(e client.GitOverlayEntry) (opID, fp string, ok bool) {
	if e.Op != "whiteout" || strings.TrimSpace(e.StorageType) != "" || !strings.HasPrefix(e.StorageRef, mockRenameOpPrefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(e.StorageRef, mockRenameOpPrefix)
	opID, fp, ok = strings.Cut(rest, ":")
	if !ok || opID == "" || fp == "" {
		return "", "", false
	}
	return opID, fp, true
}

func parseMockRenameDstMarker(e client.GitOverlayEntry) (opID, fp string, ok bool) {
	if e.Op == "whiteout" || strings.TrimSpace(e.StorageType) != "" || !strings.HasPrefix(e.StorageRef, mockRenameDstOpPrefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(e.StorageRef, mockRenameDstOpPrefix)
	opID, fp, ok = strings.Cut(rest, ":")
	if !ok || opID == "" || fp == "" {
		return "", "", false
	}
	return opID, fp, true
}

func parseMockRenameAbortMarker(e client.GitOverlayEntry) (opID string, ok bool) {
	if strings.TrimSpace(e.StorageType) != "" || !strings.HasPrefix(e.StorageRef, mockRenameAbortOpPrefix) {
		return "", false
	}
	opID = strings.TrimPrefix(e.StorageRef, mockRenameAbortOpPrefix)
	if opID == "" {
		return "", false
	}
	return opID, true
}

func mockNextMonotonicMillis(prevs ...*client.GitOverlayEntry) time.Time {
	next := time.Now().UTC().Truncate(time.Millisecond)
	for _, p := range prevs {
		if p == nil || p.UpdatedAt.IsZero() {
			continue
		}
		minNext := p.UpdatedAt.UTC().Truncate(time.Millisecond).Add(time.Millisecond)
		if minNext.After(next) {
			next = minNext
		}
	}
	return next
}

func mockEffectiveChecksum(e client.GitOverlayEntry) string {
	if cs := strings.TrimSpace(e.ChecksumSHA256); cs != "" {
		return strings.ToLower(cs)
	}
	if e.Op == "whiteout" || e.StorageType != "" {
		return ""
	}
	if e.SizeBytes == int64(len(e.Content)) {
		sum := sha256.Sum256(e.Content)
		return hex.EncodeToString(sum[:])
	}
	return ""
}

func mockComputeRenameFingerprint(req client.GitOverlayRenameRequest, dstOp, dstKind, dstStorageType, dstStorageRef, dstChecksum string, dstSize int64, srcWhiteoutKind string) string {
	contentSum := sha256.Sum256(req.DstEntry.Content)
	raw, _ := json.Marshal([]any{
		req.SrcPath,
		req.DstPath,
		dstOp,
		dstKind,
		strings.TrimSpace(req.DstEntry.Mode),
		dstStorageType,
		dstStorageRef,
		strings.TrimSpace(req.DstEntry.StorageRefHash),
		dstChecksum,
		dstSize,
		strings.TrimSpace(req.DstEntry.BaseObjectSHA),
		hex.EncodeToString(contentSum[:]),
		srcWhiteoutKind,
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func mockCheckPrecondition(exp *client.GitOverlayPrecondition, actual client.GitOverlayEntry, exists bool) bool {
	if exp == nil {
		return true
	}
	if !exp.Exists {
		return !exists
	}
	if !exists {
		return false
	}
	sanitized := sanitizeMockOverlayEntry(actual)
	if exp.Op != "" && sanitized.Op != exp.Op {
		return false
	}
	if exp.Mode != "" && sanitized.Mode != exp.Mode {
		return false
	}
	if exp.StorageType != "" && sanitized.StorageType != exp.StorageType {
		return false
	}
	if exp.StorageRef != "" && sanitized.StorageRef != exp.StorageRef {
		return false
	}
	if exp.ChecksumSHA256 != "" && !strings.EqualFold(mockEffectiveChecksum(sanitized), exp.ChecksumSHA256) {
		return false
	}
	if exp.SizeBytes != nil && sanitized.SizeBytes != *exp.SizeBytes {
		return false
	}
	if exp.UpdatedAt != "" {
		expT, err := time.Parse(time.RFC3339Nano, exp.UpdatedAt)
		if err != nil {
			return false
		}
		if sanitized.UpdatedAt.IsZero() || expT.UnixMilli() != sanitized.UpdatedAt.UnixMilli() {
			return false
		}
	}
	return true
}

func newMockGitServer(t *testing.T) (*mockGitServer, *httptest.Server) {
	t.Helper()
	m := &mockGitServer{
		trees:    make(map[string]map[string][]client.GitTreeNode),
		overlays: make(map[string]map[string]client.GitOverlayEntry),
		states:   make(map[string]client.GitState),
		packs:    make(map[string][]client.GitObjectPack),
	}
	srv := httptest.NewServer(m)
	t.Cleanup(srv.Close)
	return m, srv
}

func (m *mockGitServer) addWorkspace(ws client.GitWorkspace) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ws.Status == "" {
		ws.Status = "active"
	}
	if ws.CreatedAt.IsZero() {
		ws.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	m.indexRev++
	for i := range m.workspaces {
		if m.workspaces[i].WorkspaceID == ws.WorkspaceID {
			m.workspaces[i] = ws
			return
		}
	}
	m.workspaces = append(m.workspaces, ws)
}

func (m *mockGitServer) serveWorkspaceIndex(w http.ResponseWriter, r *http.Request) {
	m.mu.RLock()
	noIndex := m.noIndex
	rev := m.indexRev
	var entries []client.GitWorkspaceIndexEntry
	for _, ws := range m.workspaces {
		if ws.Status == "deleted" || ws.WorkspaceID == "" || strings.TrimSpace(ws.RootPath) == "" {
			continue
		}
		kind := ws.WorkspaceKind
		if kind == "" {
			kind = "main"
		}
		entries = append(entries, client.GitWorkspaceIndexEntry{
			WorkspaceID:   ws.WorkspaceID,
			RootPath:      ws.RootPath,
			WorkspaceKind: kind,
		})
	}
	m.mu.RUnlock()
	if noIndex || len(entries) == 0 {
		http.NotFound(w, r)
		return
	}
	body, err := json.Marshal(client.GitWorkspaceIndex{
		Version:    1,
		Workspaces: entries,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if rev <= 0 {
		rev = 1
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Dat9-Revision", strconv.FormatInt(rev, 10))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func (m *mockGitServer) setTree(wsID, commitSHA string, nodes []client.GitTreeNode) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.trees[wsID] == nil {
		m.trees[wsID] = make(map[string][]client.GitTreeNode)
	}
	m.trees[wsID][commitSHA] = append([]client.GitTreeNode(nil), nodes...)
}

func (m *mockGitServer) setOverlay(wsID string, entry client.GitOverlayEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.overlays[wsID] == nil {
		m.overlays[wsID] = make(map[string]client.GitOverlayEntry)
	}
	entry.WorkspaceID = wsID
	if entry.Op == "" {
		entry.Op = "upsert"
	}
	if entry.Kind == "" {
		entry.Kind = "file"
	}
	entry.StorageType = strings.TrimSpace(entry.StorageType)
	entry.StorageRef = sanitizeMockStorageRef(entry.StorageType, strings.TrimSpace(entry.StorageRef))
	if entry.Op == "whiteout" {
		entry.SizeBytes = 0
		entry.ChecksumSHA256 = ""
	} else {
		if entry.SizeBytes == 0 && len(entry.Content) > 0 {
			entry.SizeBytes = int64(len(entry.Content))
		}
		if entry.ChecksumSHA256 == "" && entry.StorageType == "" && entry.SizeBytes == int64(len(entry.Content)) {
			sum := sha256.Sum256(entry.Content)
			entry.ChecksumSHA256 = hex.EncodeToString(sum[:])
		}
	}
	rel := strings.TrimPrefix(entry.Path, "/")
	prev, hasPrev := m.overlays[wsID][rel]
	if entry.UpdatedAt.IsZero() {
		var prevPtr *client.GitOverlayEntry
		if hasPrev {
			prevPtr = &prev
		}
		entry.UpdatedAt = mockNextMonotonicMillis(prevPtr)
	}
	if entry.CreatedAt.IsZero() {
		if hasPrev && !prev.CreatedAt.IsZero() {
			entry.CreatedAt = prev.CreatedAt
		} else {
			entry.CreatedAt = entry.UpdatedAt
		}
	}
	m.overlays[wsID][rel] = entry
}

func (m *mockGitServer) overlaySnapshot(wsID string) map[string]client.GitOverlayEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	src := m.overlays[wsID]
	out := make(map[string]client.GitOverlayEntry, len(src))
	for k, v := range src {
		out[k] = sanitizeMockOverlayEntry(v)
	}
	return out
}

func (m *mockGitServer) hasState(wsID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.states[wsID]
	return ok
}

func (m *mockGitServer) packCount(wsID string) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.packs[wsID])
}

func (m *mockGitServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if path == "/v1/fs"+client.GitWorkspaceIndexPath {
		m.serveWorkspaceIndex(w, r)
		return
	}
	if path == "/v1/git-workspaces" && r.Method == http.MethodGet {
		m.listCalls.Add(1)
		m.mu.RLock()
		ws := append([]client.GitWorkspace(nil), m.workspaces...)
		m.mu.RUnlock()
		writeJSON(w, http.StatusOK, map[string]any{"workspaces": ws})
		return
	}

	if !strings.HasPrefix(path, "/v1/git-workspaces/") {
		http.NotFound(w, r)
		return
	}
	rest := strings.TrimPrefix(path, "/v1/git-workspaces/")
	parts := strings.Split(rest, "/")
	if len(parts) < 2 {
		http.NotFound(w, r)
		return
	}
	wsID, sub := parts[0], parts[1]

	switch sub {
	case "tree":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		sha := r.URL.Query().Get("commit_sha")
		m.mu.RLock()
		var nodes []client.GitTreeNode
		if byCommit := m.trees[wsID]; byCommit != nil {
			nodes = append([]client.GitTreeNode(nil), byCommit[sha]...)
		}
		m.mu.RUnlock()
		writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})

	case "overlay":
		if len(parts) == 3 && parts[2] == "rename" {
			m.serveOverlayRename(w, r, wsID)
			return
		}
		if len(parts) == 4 && parts[2] == "rename" && parts[3] == "abort" {
			m.serveOverlayRenameAbort(w, r, wsID)
			return
		}
		switch r.Method {
		case http.MethodGet:
			if p := strings.TrimPrefix(r.URL.Query().Get("path"), "/"); p != "" {
				m.mu.RLock()
				entry, ok := m.overlays[wsID][p]
				m.mu.RUnlock()
				if !ok {
					http.NotFound(w, r)
					return
				}
				writeJSON(w, http.StatusOK, sanitizeMockOverlayEntry(entry))
				return
			}
			m.mu.RLock()
			byPath := m.overlays[wsID]
			entries := make([]client.GitOverlayEntry, 0, len(byPath))
			for _, e := range byPath {
				entries = append(entries, sanitizeMockOverlayEntry(e))
			}
			m.mu.RUnlock()
			writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
		case http.MethodPost:
			var req client.GitOverlayEntryRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			m.putCalls.Add(1)
			entry := client.GitOverlayEntry{
				WorkspaceID:    wsID,
				Path:           strings.TrimPrefix(req.Path, "/"),
				Op:             req.Op,
				Kind:           req.Kind,
				Mode:           req.Mode,
				StorageType:    req.StorageType,
				StorageRef:     req.StorageRef,
				StorageRefHash: req.StorageRefHash,
				ChecksumSHA256: req.ChecksumSHA256,
				SizeBytes:      req.SizeBytes,
				BaseObjectSHA:  req.BaseObjectSHA,
				Content:        append([]byte(nil), req.Content...),
			}
			m.setOverlay(wsID, entry)
			m.mu.RLock()
			stored := sanitizeMockOverlayEntry(m.overlays[wsID][entry.Path])
			m.mu.RUnlock()
			writeJSON(w, http.StatusOK, stored)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}

	case "git-state":
		switch r.Method {
		case http.MethodGet:
			m.mu.RLock()
			st, ok := m.states[wsID]
			m.mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, http.StatusOK, st)
		case http.MethodPost:
			if m.failState.Load() {
				http.Error(w, "git state upload unavailable", http.StatusServiceUnavailable)
				return
			}
			var req client.GitStateRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			st := client.GitState{
				WorkspaceID:      wsID,
				CheckpointCommit: req.CheckpointCommit,
				StorageType:      req.StorageType,
				ChecksumSHA256:   req.ChecksumSHA256,
				SizeBytes:        req.SizeBytes,
				Content:          append([]byte(nil), req.Content...),
				UpdatedAt:        time.Now().UTC(),
			}
			m.mu.Lock()
			m.states[wsID] = st
			m.mu.Unlock()
			writeJSON(w, http.StatusOK, st)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}

	case "object-packs":
		switch r.Method {
		case http.MethodGet:
			m.mu.RLock()
			packs := append([]client.GitObjectPack(nil), m.packs[wsID]...)
			m.mu.RUnlock()
			if len(parts) == 3 {
				packID := parts[2]
				for _, p := range packs {
					if p.PackID == packID {
						writeJSON(w, http.StatusOK, p)
						return
					}
				}
				http.NotFound(w, r)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"packs": packs})
		case http.MethodPost:
			var req client.GitObjectPackRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			sum := sha256.Sum256(req.Content)
			m.mu.Lock()
			packID := fmt.Sprintf("pack-%d", len(m.packs[wsID])+1)
			pack := client.GitObjectPack{
				WorkspaceID:    wsID,
				PackID:         packID,
				ChecksumSHA256: hex.EncodeToString(sum[:]),
				SizeBytes:      int64(len(req.Content)),
				Content:        append([]byte(nil), req.Content...),
				CreatedAt:      time.Now().UTC(),
			}
			m.packs[wsID] = append(m.packs[wsID], pack)
			m.mu.Unlock()
			writeJSON(w, http.StatusOK, pack)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}

	default:
		http.NotFound(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (m *mockGitServer) serveOverlayRename(w http.ResponseWriter, r *http.Request, wsID string) {
	switch r.Method {
	case http.MethodGet:
		m.renameStatusCalls.Add(1)
		opID := r.URL.Query().Get("op_id")
		srcPath := strings.TrimPrefix(r.URL.Query().Get("src_path"), "/")
		dstPath := strings.TrimPrefix(r.URL.Query().Get("dst_path"), "/")
		if opID == "" || srcPath == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "op_id and src_path are required"})
			return
		}
		m.mu.RLock()
		srcEntry, hasSrc := m.overlays[wsID][srcPath]
		var (
			dstEntry client.GitOverlayEntry
			hasDst   bool
		)
		if dstPath != "" {
			dstEntry, hasDst = m.overlays[wsID][dstPath]
		}
		m.mu.RUnlock()
		srcCommitted := false
		if hasSrc {
			if storedOp, _, ok := parseMockRenameMarker(srcEntry); ok && storedOp == opID {
				srcCommitted = true
			}
		}
		dstCommitted := false
		if hasDst {
			if storedOp, _, ok := parseMockRenameDstMarker(dstEntry); ok && storedOp == opID {
				dstCommitted = true
			}
		}
		if !srcCommitted && !dstCommitted {
			writeJSON(w, http.StatusOK, client.GitOverlayRenameStatusResponse{Committed: false})
			return
		}
		resp := client.GitOverlayRenameStatusResponse{Committed: true}
		if hasSrc {
			srcOut := sanitizeMockOverlayEntry(srcEntry)
			resp.SrcEntry = &srcOut
		}
		if hasDst {
			dstOut := sanitizeMockOverlayEntry(dstEntry)
			resp.DstEntry = &dstOut
		}
		writeJSON(w, http.StatusOK, resp)

	case http.MethodPost:
		m.renameCalls.Add(1)
		var req client.GitOverlayRenameRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		srcPath := strings.TrimPrefix(req.SrcPath, "/")
		dstPath := strings.TrimPrefix(req.DstPath, "/")
		if srcPath == "" || dstPath == "" || srcPath == dstPath {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid src_path or dst_path"})
			return
		}
		if len(req.OpID) > 128 || strings.ContainsAny(req.OpID, " \t\r\n\x00:") {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid op_id"})
			return
		}
		dstOp := strings.TrimSpace(req.DstEntry.Op)
		if dstOp == "" {
			dstOp = "upsert"
		}
		if dstOp == "whiteout" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "dst_entry.op cannot be whiteout"})
			return
		}
		dstKind := strings.TrimSpace(req.DstEntry.Kind)
		if dstKind == "" {
			dstKind = "file"
		}
		srcWhiteoutKind := dstKind
		if req.SrcWhiteout != nil && strings.TrimSpace(req.SrcWhiteout.Kind) != "" {
			srcWhiteoutKind = strings.TrimSpace(req.SrcWhiteout.Kind)
		}
		dstStorageType := strings.TrimSpace(req.DstEntry.StorageType)
		dstStorageRef := sanitizeMockStorageRef(dstStorageType, strings.TrimSpace(req.DstEntry.StorageRef))
		dstSize := req.DstEntry.SizeBytes
		if dstSize == 0 && len(req.DstEntry.Content) > 0 {
			dstSize = int64(len(req.DstEntry.Content))
		}
		dstChecksum := strings.ToLower(strings.TrimSpace(req.DstEntry.ChecksumSHA256))
		if dstChecksum == "" && dstStorageType == "" && dstSize == int64(len(req.DstEntry.Content)) {
			sum := sha256.Sum256(req.DstEntry.Content)
			dstChecksum = hex.EncodeToString(sum[:])
		}
		req.SrcPath = srcPath
		req.DstPath = dstPath
		fp := mockComputeRenameFingerprint(req, dstOp, dstKind, dstStorageType, dstStorageRef, dstChecksum, dstSize, srcWhiteoutKind)

		m.mu.Lock()
		if m.overlays[wsID] == nil {
			m.overlays[wsID] = make(map[string]client.GitOverlayEntry)
		}
		srcRow, hasSrc := m.overlays[wsID][srcPath]
		dstRow, hasDst := m.overlays[wsID][dstPath]

		if req.OpID != "" {
			var (
				matched   bool
				matchedFP string
			)
			if hasSrc {
				if storedOp, storedFP, ok := parseMockRenameMarker(srcRow); ok && storedOp == req.OpID {
					matched = true
					matchedFP = storedFP
				}
			}
			if !matched && hasDst {
				if storedOp, storedFP, ok := parseMockRenameDstMarker(dstRow); ok && storedOp == req.OpID {
					matched = true
					matchedFP = storedFP
				}
			}
			if matched {
				m.mu.Unlock()
				if matchedFP != fp {
					writeJSON(w, http.StatusConflict, map[string]string{"error": "git overlay conflict: op_id reused with different payload"})
					return
				}
				writeJSON(w, http.StatusOK, client.GitOverlayRenameResponse{
					SrcEntry: sanitizeMockOverlayEntry(srcRow),
					DstEntry: sanitizeMockOverlayEntry(dstRow),
					Replayed: true,
				})
				return
			}
		}

		if !mockCheckPrecondition(req.ExpectedSrc, srcRow, hasSrc) {
			m.mu.Unlock()
			writeJSON(w, http.StatusConflict, map[string]string{"error": "git overlay conflict: source precondition failed"})
			return
		}
		if !mockCheckPrecondition(req.ExpectedDst, dstRow, hasDst) {
			m.mu.Unlock()
			writeJSON(w, http.StatusConflict, map[string]string{"error": "git overlay conflict: destination precondition failed"})
			return
		}

		var srcPrevPtr, dstPrevPtr *client.GitOverlayEntry
		if hasSrc {
			srcPrevPtr = &srcRow
		}
		if hasDst {
			dstPrevPtr = &dstRow
		}
		now := mockNextMonotonicMillis(srcPrevPtr, dstPrevPtr)
		dstCreated := now
		if hasDst && !dstRow.CreatedAt.IsZero() {
			dstCreated = dstRow.CreatedAt
		}
		dstStoredRef := dstStorageRef
		if req.OpID != "" && dstStorageType == "" && dstStorageRef == "" {
			dstStoredRef = mockRenameDstOpPrefix + req.OpID + ":" + fp
		}
		newDst := client.GitOverlayEntry{
			WorkspaceID:    wsID,
			Path:           dstPath,
			Op:             dstOp,
			Kind:           dstKind,
			Mode:           strings.TrimSpace(req.DstEntry.Mode),
			StorageType:    dstStorageType,
			StorageRef:     dstStoredRef,
			StorageRefHash: strings.TrimSpace(req.DstEntry.StorageRefHash),
			ChecksumSHA256: dstChecksum,
			SizeBytes:      dstSize,
			BaseObjectSHA:  strings.TrimSpace(req.DstEntry.BaseObjectSHA),
			Content:        append([]byte(nil), req.DstEntry.Content...),
			CreatedAt:      dstCreated,
			UpdatedAt:      now,
		}
		srcCreated := now
		if hasSrc && !srcRow.CreatedAt.IsZero() {
			srcCreated = srcRow.CreatedAt
		}
		marker := ""
		if req.OpID != "" {
			marker = mockRenameOpPrefix + req.OpID + ":" + fp
		}
		newSrc := client.GitOverlayEntry{
			WorkspaceID: wsID,
			Path:        srcPath,
			Op:          "whiteout",
			Kind:        srcWhiteoutKind,
			StorageRef:  marker,
			CreatedAt:   srcCreated,
			UpdatedAt:   now,
		}
		m.overlays[wsID][dstPath] = newDst
		m.overlays[wsID][srcPath] = newSrc
		m.mu.Unlock()

		writeJSON(w, http.StatusOK, client.GitOverlayRenameResponse{
			SrcEntry: sanitizeMockOverlayEntry(newSrc),
			DstEntry: sanitizeMockOverlayEntry(newDst),
		})

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (m *mockGitServer) serveOverlayRenameAbort(w http.ResponseWriter, r *http.Request, wsID string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	m.renameAbortCalls.Add(1)
	var req client.GitOverlayRenameAbortRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if req.OpID == "" || len(req.OpID) > 128 || strings.ContainsAny(req.OpID, " \t\r\n\x00:") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid op_id"})
		return
	}
	srcPath := strings.TrimPrefix(req.SrcPath, "/")
	dstPath := strings.TrimPrefix(req.DstPath, "/")
	if srcPath == "" || (dstPath != "" && dstPath == srcPath) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid src_path or dst_path"})
		return
	}
	if req.ExpectedSrc == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expected_src is required"})
		return
	}
	if req.ExpectedSrc.Exists {
		ts := strings.TrimSpace(req.ExpectedSrc.UpdatedAt)
		if ts == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expected_src.updated_at is required when expected_src.exists is true"})
			return
		}
		if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid expected_src.updated_at"})
			return
		}
	} else {
		if req.SrcFenceEntry == nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "src_fence_entry is required when expected_src.exists is false"})
			return
		}
		fOp := strings.TrimSpace(req.SrcFenceEntry.Op)
		if fOp == "" {
			fOp = "upsert"
		}
		if fOp == "whiteout" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "src_fence_entry.op cannot be whiteout"})
			return
		}
	}
	if req.ExpectedDst != nil {
		if dstPath == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "dst_path is required when expected_dst is set"})
			return
		}
		if req.ExpectedDst.Exists {
			ts := strings.TrimSpace(req.ExpectedDst.UpdatedAt)
			if ts == "" {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expected_dst.updated_at is required when expected_dst.exists is true"})
				return
			}
			if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid expected_dst.updated_at"})
				return
			}
		} else if ts := strings.TrimSpace(req.ExpectedDst.UpdatedAt); ts != "" {
			if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid expected_dst.updated_at"})
				return
			}
		}
	}

	m.mu.Lock()
	if m.overlays[wsID] == nil {
		m.overlays[wsID] = make(map[string]client.GitOverlayEntry)
	}
	srcRow, hasSrc := m.overlays[wsID][srcPath]
	var (
		dstRow client.GitOverlayEntry
		hasDst bool
	)
	if dstPath != "" {
		dstRow, hasDst = m.overlays[wsID][dstPath]
	}

	buildResp := func(outcome string, src *client.GitOverlayEntry, dst *client.GitOverlayEntry) client.GitOverlayRenameAbortResponse {
		resp := client.GitOverlayRenameAbortResponse{Outcome: outcome}
		if src != nil {
			s := sanitizeMockOverlayEntry(*src)
			resp.SrcEntry = &s
		}
		if dst != nil {
			d := sanitizeMockOverlayEntry(*dst)
			resp.DstEntry = &d
		}
		return resp
	}

	var srcPtr *client.GitOverlayEntry
	if hasSrc {
		srcPtr = &srcRow
	}
	var dstPtr *client.GitOverlayEntry
	if hasDst {
		dstPtr = &dstRow
	}

	// 1. Check committed markers FIRST (src whiteout OR dst inline) -> already committed.
	srcCommitted := false
	if hasSrc {
		if storedOp, _, ok := parseMockRenameMarker(srcRow); ok && storedOp == req.OpID {
			srcCommitted = true
		}
	}
	dstCommitted := false
	if hasDst {
		if storedOp, _, ok := parseMockRenameDstMarker(dstRow); ok && storedOp == req.OpID {
			dstCommitted = true
		}
	}
	if srcCommitted || dstCommitted {
		m.mu.Unlock()
		writeJSON(w, http.StatusOK, buildResp("committed", srcPtr, dstPtr))
		return
	}

	// 2. Check own abort marker on src -> idempotent retry of a previous Abort.
	if hasSrc {
		if storedOp, ok := parseMockRenameAbortMarker(srcRow); ok && storedOp == req.OpID {
			m.mu.Unlock()
			writeJSON(w, http.StatusOK, buildResp("aborted", srcPtr, dstPtr))
			return
		}
	}

	// 3. If expected_src no longer matches, any delayed POST is already
	// 409-fenced. If expected_dst is provided and still matches dst, neither
	// our rename nor any other write touched dst -> "aborted" (no mutation).
	// Otherwise we cannot prove whether op_id committed earlier -> "indeterminate".
	if !mockCheckPrecondition(req.ExpectedSrc, srcRow, hasSrc) {
		if req.ExpectedDst != nil && mockCheckPrecondition(req.ExpectedDst, dstRow, hasDst) {
			m.mu.Unlock()
			writeJSON(w, http.StatusOK, buildResp("aborted", srcPtr, dstPtr))
			return
		}
		m.mu.Unlock()
		writeJSON(w, http.StatusOK, buildResp("indeterminate", srcPtr, dstPtr))
		return
	}

	// 4. Overlay source still matches expected_src -> advance updated_at by >= 1ms
	// and stamp rename-abort-op:<opID> if inline.
	if req.ExpectedSrc.Exists {
		srcRow.UpdatedAt = mockNextMonotonicMillis(&srcRow)
		if strings.TrimSpace(srcRow.StorageType) == "" && sanitizeMockStorageRef(srcRow.StorageType, srcRow.StorageRef) == "" {
			srcRow.StorageRef = mockRenameAbortOpPrefix + req.OpID
		}
		m.overlays[wsID][srcPath] = srcRow
		m.mu.Unlock()
		writeJSON(w, http.StatusOK, buildResp("aborted", &srcRow, dstPtr))
		return
	}

	// 5. Clean-tree source -> insert src_fence_entry with rename-abort-op:<opID> if inline.
	now := mockNextMonotonicMillis()
	fenceOp := strings.TrimSpace(req.SrcFenceEntry.Op)
	if fenceOp == "" {
		fenceOp = "upsert"
	}
	fenceKind := strings.TrimSpace(req.SrcFenceEntry.Kind)
	if fenceKind == "" {
		fenceKind = "file"
	}
	fenceStorageType := strings.TrimSpace(req.SrcFenceEntry.StorageType)
	fenceStorageRef := sanitizeMockStorageRef(fenceStorageType, strings.TrimSpace(req.SrcFenceEntry.StorageRef))
	fenceSize := req.SrcFenceEntry.SizeBytes
	if fenceSize == 0 && len(req.SrcFenceEntry.Content) > 0 {
		fenceSize = int64(len(req.SrcFenceEntry.Content))
	}
	fenceChecksum := strings.ToLower(strings.TrimSpace(req.SrcFenceEntry.ChecksumSHA256))
	if fenceChecksum == "" && fenceStorageType == "" && fenceSize == int64(len(req.SrcFenceEntry.Content)) {
		sum := sha256.Sum256(req.SrcFenceEntry.Content)
		fenceChecksum = hex.EncodeToString(sum[:])
	}
	if fenceStorageType == "" && fenceStorageRef == "" {
		fenceStorageRef = mockRenameAbortOpPrefix + req.OpID
	}
	fence := client.GitOverlayEntry{
		WorkspaceID:    wsID,
		Path:           srcPath,
		Op:             fenceOp,
		Kind:           fenceKind,
		Mode:           strings.TrimSpace(req.SrcFenceEntry.Mode),
		StorageType:    fenceStorageType,
		StorageRef:     fenceStorageRef,
		StorageRefHash: strings.TrimSpace(req.SrcFenceEntry.StorageRefHash),
		ChecksumSHA256: fenceChecksum,
		SizeBytes:      fenceSize,
		BaseObjectSHA:  strings.TrimSpace(req.SrcFenceEntry.BaseObjectSHA),
		Content:        append([]byte(nil), req.SrcFenceEntry.Content...),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	m.overlays[wsID][srcPath] = fence
	m.mu.Unlock()
	writeJSON(w, http.StatusOK, buildResp("aborted", &fence, dstPtr))
}

func readAllAt(t *testing.T, fs inofs.Filesystem, ino uint64) []byte {
	t.Helper()
	var out []byte
	buf := make([]byte, 4096)
	var off int64
	for {
		n, err := fs.ReadAt(context.Background(), ino, off, buf)
		if err != nil {
			t.Fatalf("ReadAt(ino=%d, off=%d): %v", ino, off, err)
		}
		if n == 0 {
			break
		}
		out = append(out, buf[:n]...)
		off += int64(n)
	}
	return out
}

/* Zero-Workspace Fast-Path Tests */

func TestZeroWorkspaceFastPath(t *testing.T) {
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	var refreshCount atomic.Int32
	var lastForced atomic.Bool

	g, err := New(mem, Config{
		Client: client.New(srv.URL, ""),
		OnWorkspaceRefresh: func(forced bool) {
			refreshCount.Add(1)
			lastForced.Store(forced)
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := g.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	if g.HasWorkspaces() {
		t.Fatal("expected HasWorkspaces() == false for empty tenant")
	}
	if refreshCount.Load() != 0 || lastForced.Load() || mock.listCalls.Load() != 0 {
		t.Fatalf("dormant start: refreshCount=%d forced=%v listCalls=%d, want 0/false/0",
			refreshCount.Load(), lastForced.Load(), mock.listCalls.Load())
	}
	listCallsAfterStart := mock.listCalls.Load()

	// RoutesLocalCtx must immediately return false for all paths.
	for _, p := range []string{"/repo/.git", "/repo/.git/HEAD", "/repo/main.go", "/.git", "/other/.git/config"} {
		if g.RoutesLocalCtx(ctx, p) {
			t.Fatalf("RoutesLocalCtx(%q) = true, want false with zero workspaces", p)
		}
	}
	// Verify zero allocations on RoutesLocalCtx fast path.
	allocs := testing.AllocsPerRun(100, func() {
		if g.RoutesLocalCtx(ctx, "/repo/.git/HEAD") {
			t.Fatal("unexpected true")
		}
		if g.RoutesLocalCtx(ctx, "/repo/main.go") {
			t.Fatal("unexpected true")
		}
	})
	if allocs != 0 {
		t.Fatalf("RoutesLocalCtx fast path allocated %.1f times, want 0", allocs)
	}

	// Full CRUD passthrough to MemFS with zero git overhead and zero GitInoBit inodes.
	dirAttr, err := g.Mkdir(ctx, inofs.RootIno, "work", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if IsGitIno(dirAttr.Ino) {
		t.Fatalf("expected non-git inode for passthrough dir, got %#x", dirAttr.Ino)
	}

	fileAttr, f, err := g.Create(ctx, dirAttr.Ino, "hello.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if IsGitIno(fileAttr.Ino) {
		t.Fatalf("expected non-git inode for passthrough file, got %#x", fileAttr.Ino)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("hello world")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	got := readAllAt(t, g, fileAttr.Ino)
	if string(got) != "hello world" {
		t.Fatalf("ReadAt = %q, want %q", got, "hello world")
	}

	entries, err := g.ReadDir(ctx, dirAttr.Ino)
	if err != nil || len(entries) != 1 || entries[0].Name != "hello.txt" {
		t.Fatalf("ReadDir = %+v, err=%v", entries, err)
	}

	if err := g.Rename(ctx, dirAttr.Ino, "hello.txt", dirAttr.Ino, "renamed.txt", 0); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	lookedUp, err := g.Lookup(ctx, dirAttr.Ino, "renamed.txt")
	if err != nil || lookedUp.Ino != fileAttr.Ino {
		t.Fatalf("Lookup after rename = %+v, err=%v", lookedUp, err)
	}

	linkAttr, err := g.Symlink(ctx, dirAttr.Ino, "ln", "renamed.txt")
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	target, err := g.ReadLink(ctx, linkAttr.Ino)
	if err != nil || target != "renamed.txt" {
		t.Fatalf("ReadLink = %q, err=%v", target, err)
	}

	// Verify MemFS holds the exact data directly.
	memAttr, err := mem.Lookup(ctx, dirAttr.Ino, "renamed.txt")
	if err != nil || memAttr.Size != 11 {
		t.Fatalf("MemFS Lookup = %+v, err=%v", memAttr, err)
	}

	if err := g.Unlink(ctx, dirAttr.Ino, "ln"); err != nil {
		t.Fatalf("Unlink ln: %v", err)
	}
	if err := g.Unlink(ctx, dirAttr.Ino, "renamed.txt"); err != nil {
		t.Fatalf("Unlink renamed.txt: %v", err)
	}
	if err := g.Rmdir(ctx, inofs.RootIno, "work"); err != nil {
		t.Fatalf("Rmdir work: %v", err)
	}

	if mock.listCalls.Load() != listCallsAfterStart {
		t.Fatalf("hot-path ops issued %d extra ListGitWorkspaces calls, want 0", mock.listCalls.Load()-listCallsAfterStart)
	}
	if mock.putCalls.Load() != 0 {
		t.Fatalf("hot-path ops issued %d PutGitOverlayEntry calls, want 0", mock.putCalls.Load())
	}
}

/* Discovery, SSE Reset, RemoteRoot Scoping, and RoutesLocalCtx */

func TestWorkspaceDiscoveryAndSSEReset(t *testing.T) {
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	refreshCh := make(chan bool, 8)
	g, err := New(mem, Config{
		Client:     client.New(srv.URL, ""),
		LocalRoot:  localRoot,
		RemoteRoot: "/team",
		OnWorkspaceRefresh: func(forced bool) {
			refreshCh <- forced
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	// Dormant start on empty tenant must not refresh or list workspaces.
	if g.HasWorkspaces() {
		t.Fatal("expected no workspaces initially")
	}
	if len(refreshCh) != 0 || mock.listCalls.Load() != 0 {
		t.Fatalf("dormant start triggered refresh: ch=%d listCalls=%d", len(refreshCh), mock.listCalls.Load())
	}

	// Pending marker must route .git locally even while hasWorkspaces == false.
	if err := gitcache.MarkWorkspacePending(ctx, localRoot, "/pending-repo"); err != nil {
		t.Fatalf("MarkWorkspacePending: %v", err)
	}
	if !g.RoutesLocalCtx(ctx, "/pending-repo/.git") || !g.RoutesLocalCtx(ctx, "/pending-repo/.git/HEAD") {
		t.Fatal("expected pending workspace .git paths to route locally")
	}
	if g.RoutesLocalCtx(ctx, "/pending-repo/main.go") {
		t.Fatal("non-.git file under pending workspace should not route locally")
	}
	if err := gitcache.ClearWorkspacePending(ctx, localRoot, "/pending-repo"); err != nil {
		t.Fatalf("ClearWorkspacePending: %v", err)
	}

	// Register one workspace inside RemoteRoot (/team/repo -> mount-local /repo)
	// and one outside RemoteRoot (/other/repo -> ignored).
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-in",
		RootPath:    "/team/repo",
		HeadCommit:  "1111111111111111111111111111111111111111",
	})
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-out",
		RootPath:    "/other/repo",
		HeadCommit:  "2222222222222222222222222222222222222222",
	})

	// Trigger SSE EventResetAll via Inner's EventHub.
	mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})

	select {
	case forced := <-refreshCh:
		if !forced {
			t.Fatal("SSE EventResetAll refresh should have forced=true")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SSE-triggered workspace refresh")
	}

	if !g.HasWorkspaces() {
		t.Fatal("expected HasWorkspaces() == true after SSE refresh")
	}

	// Verify RoutesLocalCtx exact matching.
	wantLocal := []string{"/repo/.git", "/repo/.git/HEAD", "/repo/.git/objects/pack/a.pack"}
	for _, p := range wantLocal {
		if !g.RoutesLocalCtx(ctx, p) {
			t.Errorf("RoutesLocalCtx(%q) = false, want true", p)
		}
	}
	wantRemote := []string{"/repo", "/repo/main.go", "/repo/.gitignore", "/other/.git", "/other/.git/HEAD", "/team/repo/.git"}
	for _, p := range wantRemote {
		if g.RoutesLocalCtx(ctx, p) {
			t.Errorf("RoutesLocalCtx(%q) = true, want false", p)
		}
	}
}

/* HEAD Tree + Overlay Upsert + Whiteout + Base Merge */

func TestWorkspaceHeadTreeAndOverlayMerge(t *testing.T) {
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()
	ctx := context.Background()

	headSHA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	readmeSHA := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	mainSHA := "cccccccccccccccccccccccccccccccccccccccc"
	linkSHA := "dddddddddddddddddddddddddddddddddddddddd"
	hiddenSHA := "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	overriddenSHA := "ffffffffffffffffffffffffffffffffffffffff"

	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-1",
		RootPath:    "/repo",
		HeadCommit:  headSHA,
	})
	mock.setTree("ws-1", headSHA, []client.GitTreeNode{
		{Path: "README.md", Kind: "file", Mode: "100644", ObjectSHA: readmeSHA, SizeBytes: int64(len("# Drive9\n"))},
		{Path: "src/main.go", Kind: "file", Mode: "100755", ObjectSHA: mainSHA, SizeBytes: int64(len("package main\n"))},
		{Path: "entry-link", Kind: "symlink", Mode: "120000", ObjectSHA: linkSHA, SizeBytes: int64(len("src/main.go"))},
		{Path: "hidden.txt", Kind: "file", Mode: "100644", ObjectSHA: hiddenSHA, SizeBytes: 6},
		{Path: "overridden.txt", Kind: "file", Mode: "100644", ObjectSHA: overriddenSHA, SizeBytes: 4},
	})

	// Seed blobs into gitcache so HEAD-tree reads succeed cleanly without needing network/remote git clone.
	for sha, content := range map[string]string{
		readmeSHA:     "# Drive9\n",
		mainSHA:       "package main\n",
		linkSHA:       "src/main.go",
		hiddenSHA:     "secret",
		overriddenSHA: "base",
	} {
		if err := gitcache.WriteBlob(ctx, localRoot, "ws-1", headSHA, sha, []byte(content)); err != nil {
			t.Fatalf("WriteBlob(%s): %v", sha, err)
		}
	}

	// Seed server overlay: upsert overrides overridden.txt, whiteout hides hidden.txt and gone_base.txt,
	// plus adds new file + symlink.
	mock.setOverlay("ws-1", client.GitOverlayEntry{
		Path:    "overridden.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("overlay-version"),
	})
	mock.setOverlay("ws-1", client.GitOverlayEntry{
		Path: "hidden.txt",
		Op:   "whiteout",
		Kind: "file",
	})
	mock.setOverlay("ws-1", client.GitOverlayEntry{
		Path: "gone_base.txt",
		Op:   "whiteout",
		Kind: "file",
	})
	mock.setOverlay("ws-1", client.GitOverlayEntry{
		Path:    "added.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("brand-new"),
	})
	mock.setOverlay("ws-1", client.GitOverlayEntry{
		Path:    "ovlink",
		Op:      "upsert",
		Kind:    "symlink",
		Mode:    "120777",
		Content: []byte("added.txt"),
	})

	// Seed Inner MemFS with /repo/base.txt and /repo/gone_base.txt.
	repoMemAttr, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatalf("mem.Mkdir repo: %v", err)
	}
	for name, body := range map[string]string{
		"base.txt":      "from-inner",
		"gone_base.txt": "should-be-hidden",
	} {
		_, f, err := mem.Create(ctx, repoMemAttr.Ino, name, 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("mem.Create %s: %v", name, err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte(body)); err != nil {
			t.Fatalf("mem.WriteAt %s: %v", name, err)
		}
		_ = f.Release(ctx)
	}

	g, err := New(mem, Config{
		Client:    client.New(srv.URL, ""),
		LocalRoot: localRoot,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	// ReadDir("/") should list repo once without duplicating the Inner entry.
	rootEntries, err := g.ReadDir(ctx, inofs.RootIno)
	if err != nil {
		t.Fatalf("ReadDir(/): %v", err)
	}
	if len(rootEntries) != 1 || rootEntries[0].Name != "repo" {
		t.Fatalf("ReadDir(/) = %+v, want [repo]", rootEntries)
	}

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}

	// ReadDir(/repo) merges HEAD tree + overlay + Inner minus whiteouts.
	entries, err := g.ReadDir(ctx, repoAttr.Ino)
	if err != nil {
		t.Fatalf("ReadDir(/repo): %v", err)
	}
	names := make(map[string]inofs.DirEntry, len(entries))
	for _, e := range entries {
		names[e.Name] = e
	}
	for _, want := range []string{"README.md", "src", "entry-link", "overridden.txt", "added.txt", "ovlink", "base.txt"} {
		if _, ok := names[want]; !ok {
			t.Errorf("ReadDir(/repo) missing expected entry %q (got %v)", want, names)
		}
	}
	for _, hidden := range []string{"hidden.txt", "gone_base.txt"} {
		if _, ok := names[hidden]; ok {
			t.Errorf("ReadDir(/repo) exposed whiteouted entry %q", hidden)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, hidden); !errors.Is(err, inofs.ErrNotFound) {
			t.Errorf("Lookup(%q) err = %v, want ErrNotFound", hidden, err)
		}
	}

	// HEAD-tree file read & stable GitInoBit inode.
	readmeAttr, err := g.Lookup(ctx, repoAttr.Ino, "README.md")
	if err != nil {
		t.Fatalf("Lookup(README.md): %v", err)
	}
	if !IsGitIno(readmeAttr.Ino) {
		t.Fatalf("expected GitInoBit inode for HEAD tree file, got %#x", readmeAttr.Ino)
	}
	if readmeAttr.Ino != names["README.md"].Ino {
		t.Fatalf("inode mismatch between ReadDir (%#x) and Lookup (%#x)", names["README.md"].Ino, readmeAttr.Ino)
	}
	if got := string(readAllAt(t, g, readmeAttr.Ino)); got != "# Drive9\n" {
		t.Fatalf("README.md = %q, want %q", got, "# Drive9\n")
	}

	// Nested synthesized HEAD-tree directory + executable file.
	srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src")
	if err != nil || srcAttr.Kind != inofs.KindDir || !IsGitIno(srcAttr.Ino) {
		t.Fatalf("Lookup(src) = %+v, err=%v", srcAttr, err)
	}
	mainAttr, err := g.Lookup(ctx, srcAttr.Ino, "main.go")
	if err != nil || mainAttr.Mode != 0o755 {
		t.Fatalf("Lookup(src/main.go) = %+v, err=%v", mainAttr, err)
	}
	if got := string(readAllAt(t, g, mainAttr.Ino)); got != "package main\n" {
		t.Fatalf("src/main.go = %q, want %q", got, "package main\n")
	}

	// HEAD-tree symlink and overlay symlink.
	linkAttr, err := g.Lookup(ctx, repoAttr.Ino, "entry-link")
	if err != nil || linkAttr.Kind != inofs.KindSymlink {
		t.Fatalf("Lookup(entry-link) = %+v, err=%v", linkAttr, err)
	}
	if target, err := g.ReadLink(ctx, linkAttr.Ino); err != nil || target != "src/main.go" {
		t.Fatalf("ReadLink(entry-link) = %q, err=%v", target, err)
	}
	ovLinkAttr, err := g.Lookup(ctx, repoAttr.Ino, "ovlink")
	if err != nil || ovLinkAttr.Kind != inofs.KindSymlink {
		t.Fatalf("Lookup(ovlink) = %+v, err=%v", ovLinkAttr, err)
	}
	if target, err := g.ReadLink(ctx, ovLinkAttr.Ino); err != nil || target != "added.txt" {
		t.Fatalf("ReadLink(ovlink) = %q, err=%v", target, err)
	}

	// Overlay upsert overrides HEAD-tree blob.
	ovAttr, err := g.Lookup(ctx, repoAttr.Ino, "overridden.txt")
	if err != nil {
		t.Fatalf("Lookup(overridden.txt): %v", err)
	}
	if got := string(readAllAt(t, g, ovAttr.Ino)); got != "overlay-version" {
		t.Fatalf("overridden.txt = %q, want %q", got, "overlay-version")
	}

	// Untouched Inner file still reads cleanly, and whiteouted Inner file was not deleted from Inner.
	baseAttr, err := g.Lookup(ctx, repoAttr.Ino, "base.txt")
	if err != nil {
		t.Fatalf("Lookup(base.txt): %v", err)
	}
	if got := string(readAllAt(t, g, baseAttr.Ino)); got != "from-inner" {
		t.Fatalf("base.txt = %q, want %q", got, "from-inner")
	}
	if _, err := mem.Lookup(ctx, repoMemAttr.Ino, "gone_base.txt"); err != nil {
		t.Fatalf("whiteout should not delete base file in Inner: %v", err)
	}
}

/* Virtual Workspace Root Without Inner Backing */

func TestVirtualWorkspaceRootSynthesizedInReadDir(t *testing.T) {
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	ctx := context.Background()

	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-nested",
		RootPath:    "/org/project",
		HeadCommit:  "1111111111111111111111111111111111111111",
	})
	mock.setOverlay("ws-nested", client.GitOverlayEntry{
		Path:    "hello.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("hi"),
	})

	g, err := New(mem, Config{Client: client.New(srv.URL, "")})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	// Neither /org nor /org/project exist in MemFS; both must appear via ReadDir and Lookup.
	rootEntries, err := g.ReadDir(ctx, inofs.RootIno)
	if err != nil || len(rootEntries) != 1 || rootEntries[0].Name != "org" || !IsGitIno(rootEntries[0].Ino) {
		t.Fatalf("ReadDir(/) = %+v, err=%v", rootEntries, err)
	}
	orgAttr, err := g.Lookup(ctx, inofs.RootIno, "org")
	if err != nil || orgAttr.Ino != rootEntries[0].Ino || orgAttr.Kind != inofs.KindDir {
		t.Fatalf("Lookup(org) = %+v, err=%v", orgAttr, err)
	}
	projAttr, err := g.Lookup(ctx, orgAttr.Ino, "project")
	if err != nil || !IsGitIno(projAttr.Ino) || projAttr.Kind != inofs.KindDir {
		t.Fatalf("Lookup(project) = %+v, err=%v", projAttr, err)
	}
	fileAttr, err := g.Lookup(ctx, projAttr.Ino, "hello.txt")
	if err != nil {
		t.Fatalf("Lookup(hello.txt): %v", err)
	}
	if got := string(readAllAt(t, g, fileAttr.Ino)); got != "hi" {
		t.Fatalf("hello.txt = %q, want hi", got)
	}
	// Verify ".." navigation from virtual workspace root resolves cleanly back to /org.
	parentAttr, err := g.Lookup(ctx, projAttr.Ino, "..")
	if err != nil || parentAttr.Ino != orgAttr.Ino {
		t.Fatalf("Lookup(..) from /org/project = %+v, err=%v, want ino=%#x", parentAttr, err, orgAttr.Ino)
	}
}

/* Workspace Writes, Sync Policies, Unlink, Rename, ViewSwitchRefusal, and Drain */

func TestWorkspaceMutationsAndDrain(t *testing.T) {
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()
	ctx := context.Background()

	headSHA := "1234567890abcdef1234567890abcdef12345678"
	baseSHA := "abcdef1234567890abcdef1234567890abcdef12"
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-rw",
		RootPath:    "/repo",
		HeadCommit:  headSHA,
	})
	mock.setTree("ws-rw", headSHA, []client.GitTreeNode{
		{Path: "tracked.txt", Kind: "file", Mode: "100644", ObjectSHA: baseSHA, SizeBytes: 11},
	})
	if err := gitcache.WriteBlob(ctx, localRoot, "ws-rw", headSHA, baseSHA, []byte("hello world")); err != nil {
		t.Fatalf("WriteBlob: %v", err)
	}

	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(mem, Config{
		Client:     client.New(srv.URL, ""),
		LocalRoot:  localRoot,
		SyncPolicy: "close-sync",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	// ReexecRefusal is always active; ViewSwitchRefusal is clear when idle.
	if reason, n := g.ReexecRefusal(); reason != "git_workspace" || n != 1 {
		t.Fatalf("ReexecRefusal = (%q, %d), want (git_workspace, 1)", reason, n)
	}
	if reason, n := g.ViewSwitchRefusal(); reason != "" || n != 0 {
		t.Fatalf("idle ViewSwitchRefusal = (%q, %d), want empty", reason, n)
	}

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}

	// Buffered Create + multi-chunk WriteAt under close-sync: nothing lands on
	// server before Flush/Drain, while local reads and Lookup see it immediately.
	createdAttr, fh, err := g.Create(ctx, repoAttr.Ino, "notes.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
	if err != nil {
		t.Fatalf("Create(notes.txt): %v", err)
	}
	if reason, n := g.ViewSwitchRefusal(); reason == "" || n != 1 {
		t.Fatalf("open ViewSwitchRefusal = (%q, %d), want non-empty/1", reason, n)
	}

	for i, chunk := range []string{"one ", "two ", "three"} {
		if _, err := fh.WriteAt(ctx, int64(i*4), []byte(chunk)); err != nil {
			t.Fatalf("WriteAt chunk %d: %v", i, err)
		}
	}
	if ov := mock.overlaySnapshot("ws-rw"); len(ov) != 0 {
		t.Fatalf("expected zero overlay PUTs before Flush/Drain, got %+v", ov)
	}
	if got := string(readAllAt(t, g, createdAttr.Ino)); got != "one two three" {
		t.Fatalf("unflushed ReadAt = %q, want %q", got, "one two three")
	}
	if curAttr, err := g.GetAttr(ctx, createdAttr.Ino); err != nil || curAttr.Size != 13 {
		t.Fatalf("unflushed GetAttr = %+v, err=%v", curAttr, err)
	}

	// Drain commits open dirty handles cleanly to the server overlay.
	if err := g.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	ov := mock.overlaySnapshot("ws-rw")
	if e, ok := ov["notes.txt"]; !ok || e.Op != "upsert" || string(e.Content) != "one two three" {
		t.Fatalf("server overlay after Drain = %+v", ov)
	}
	if err := fh.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if reason, n := g.ViewSwitchRefusal(); reason != "" || n != 0 {
		t.Fatalf("ViewSwitchRefusal after Release = (%q, %d), want empty", reason, n)
	}
	// Ensure workspace write never leaked into Inner MemFS.
	if _, err := mem.Lookup(ctx, inofs.RootIno, "repo"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("workspace write leaked into Inner MemFS: err=%v", err)
	}

	// Modify an existing HEAD-tree file in place (preload HEAD blob + patch).
	trackedAttr, err := g.Lookup(ctx, repoAttr.Ino, "tracked.txt")
	if err != nil {
		t.Fatalf("Lookup(tracked.txt): %v", err)
	}
	tf, err := g.Open(ctx, trackedAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open(tracked.txt): %v", err)
	}
	if _, err := tf.WriteAt(ctx, 6, []byte("drive9")); err != nil {
		t.Fatalf("WriteAt(tracked.txt): %v", err)
	}
	if err := tf.Release(ctx); err != nil {
		t.Fatalf("Release(tracked.txt): %v", err)
	}
	if got := string(readAllAt(t, g, trackedAttr.Ino)); got != "hello drive9" {
		t.Fatalf("modified tracked.txt = %q, want %q", got, "hello drive9")
	}

	// SetAttr chmod + truncate on overlay file.
	newMode := uint32(0o755)
	newSize := int64(5)
	updatedAttr, err := g.SetAttr(ctx, trackedAttr.Ino, inofs.SetAttrRequest{Mode: &newMode, Size: &newSize})
	if err != nil || updatedAttr.Mode != 0o755 || updatedAttr.Size != 5 {
		t.Fatalf("SetAttr = %+v, err=%v", updatedAttr, err)
	}
	if got := string(readAllAt(t, g, trackedAttr.Ino)); got != "hello" {
		t.Fatalf("truncated tracked.txt = %q, want hello", got)
	}

	// Rename inside workspace preserves inode and records upsert + whiteout.
	if err := g.Rename(ctx, repoAttr.Ino, "notes.txt", repoAttr.Ino, "renamed.txt", inofs.RenameNoReplace); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if _, err := g.Lookup(ctx, repoAttr.Ino, "notes.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("old name after rename err = %v, want ErrNotFound", err)
	}
	renAttr, err := g.Lookup(ctx, repoAttr.Ino, "renamed.txt")
	if err != nil || renAttr.Ino != createdAttr.Ino {
		t.Fatalf("Lookup(renamed.txt) = %+v, err=%v, want ino=%#x", renAttr, err, createdAttr.Ino)
	}
	if got := string(readAllAt(t, g, renAttr.Ino)); got != "one two three" {
		t.Fatalf("renamed.txt = %q, want %q", got, "one two three")
	}
	if err := g.Rename(ctx, repoAttr.Ino, "tracked.txt", repoAttr.Ino, "renamed.txt", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("RenameNoReplace onto existing err = %v, want ErrExist", err)
	}
	// Cross-workspace/outside rename must return ErrCrossDev.
	if err := g.Rename(ctx, repoAttr.Ino, "renamed.txt", inofs.RootIno, "outside.txt", 0); !errors.Is(err, inofs.ErrCrossDev) {
		t.Fatalf("cross-boundary Rename err = %v, want ErrCrossDev", err)
	}

	// Mkdir, nested file, non-empty Rmdir refusal, then Unlink + Rmdir.
	subAttr, err := g.Mkdir(ctx, repoAttr.Ino, "sub", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(sub): %v", err)
	}
	_, sf, err := g.Create(ctx, subAttr.Ino, "child.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
	if err != nil {
		t.Fatalf("Create(sub/child.txt): %v", err)
	}
	if _, err := sf.WriteAt(ctx, 0, []byte("child")); err != nil {
		t.Fatalf("WriteAt(sub/child.txt): %v", err)
	}
	if err := sf.Release(ctx); err != nil {
		t.Fatalf("Release(sub/child.txt): %v", err)
	}
	if err := g.Rmdir(ctx, repoAttr.Ino, "sub"); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("Rmdir non-empty dir err = %v, want ErrNotEmpty", err)
	}
	if err := g.Unlink(ctx, subAttr.Ino, "child.txt"); err != nil {
		t.Fatalf("Unlink(sub/child.txt): %v", err)
	}
	if err := g.Rmdir(ctx, repoAttr.Ino, "sub"); err != nil {
		t.Fatalf("Rmdir empty dir: %v", err)
	}

	// Unlink-while-open: open handle must not republish deleted file on Release.
	_, ufh, err := g.Create(ctx, repoAttr.Ino, "ephemeral.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
	if err != nil {
		t.Fatalf("Create(ephemeral.txt): %v", err)
	}
	if _, err := ufh.WriteAt(ctx, 0, []byte("ghost")); err != nil {
		t.Fatalf("WriteAt(ephemeral.txt): %v", err)
	}
	if err := g.Unlink(ctx, repoAttr.Ino, "ephemeral.txt"); err != nil {
		t.Fatalf("Unlink(ephemeral.txt): %v", err)
	}
	if err := ufh.Release(ctx); err != nil {
		t.Fatalf("Release(ephemeral.txt): %v", err)
	}
	if _, err := g.Lookup(ctx, repoAttr.Ino, "ephemeral.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("unlinked file resurrected after handle release: err=%v", err)
	}
}

func TestWorkspaceSyncPoliciesWriteSyncAndWriteback(t *testing.T) {
	ctx := context.Background()

	t.Run("write-sync", func(t *testing.T) {
		mock, srv := newMockGitServer(t)
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws-sync", RootPath: "/repo"})
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "write-sync",
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		_, fh, err := g.Create(ctx, repoAttr.Ino, "sync.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := fh.WriteAt(ctx, 0, []byte("immediate")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		// Under write-sync, server overlay must already contain the written bytes before Flush/Release.
		ov := mock.overlaySnapshot("ws-sync")
		if e, ok := ov["sync.txt"]; !ok || string(e.Content) != "immediate" {
			t.Fatalf("write-sync did not commit immediately: %+v", ov)
		}
		_ = fh.Release(ctx)
	})

	t.Run("writeback", func(t *testing.T) {
		mock, srv := newMockGitServer(t)
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws-wb", RootPath: "/repo"})
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		attr, fh, err := g.Create(ctx, repoAttr.Ino, "wb.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := fh.WriteAt(ctx, 0, []byte("async-data")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := fh.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := fh.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		// Local read sees the data immediately.
		if got := string(readAllAt(t, g, attr.Ino)); got != "async-data" {
			t.Fatalf("ReadAt = %q, want async-data", got)
		}
		// Drain guarantees server persistence.
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		ov := mock.overlaySnapshot("ws-wb")
		if e, ok := ov["wb.txt"]; !ok || string(e.Content) != "async-data" {
			t.Fatalf("writeback overlay after Drain = %+v", ov)
		}
	})
}

/* Local .git Checkpoint and Atomic Restore Lifecycle */

func runGitTestCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, stderr.String())
	}
	return strings.TrimSpace(string(out))
}

func TestRouteQueryBeforeGitDiscovery(t *testing.T) {
	ctx := t.Context()
	mock, _ := newMockGitServer(t)
	var unavailable atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if unavailable.Load() && r.URL.Path == "/v1/fs"+client.GitWorkspaceIndexPath {
			http.Error(w, "unavailable", http.StatusForbidden)
			return
		}
		mock.ServeHTTP(w, r)
	}))
	defer srv.Close()
	root := t.TempDir()
	mem := inofs.NewMemFS()
	if _, err := mem.Mkdir(ctx, inofs.RootIno, "project", 0755); err != nil {
		t.Fatal(err)
	}
	g, err := New(mem, Config{Client: client.New(srv.URL, ""), LocalRoot: root, IndexAbsentAtMount: true, RescanInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	loc, err := localize.New(g, localize.Config{Profile: "coding-agent", ApplyBuiltinDefaults: true, LocalRoot: root, DeclarativeLocal: g.RoutesLocalCtx})
	if err != nil {
		t.Fatal(err)
	}
	if err = loc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = loc.Stop(context.Background()) }()
	query := func() (string, error) {
		probe, cancel := inofs.WithRouteQuery(ctx)
		defer cancel(nil)
		parent, err := loc.Lookup(probe, inofs.RootIno, "project")
		if err != nil {
			return "", err
		}
		return loc.SymlinkStorage(probe, parent.Ino, "/project/node_modules")
	}
	if got, err := query(); err != nil || got != "local-only" {
		t.Fatalf("cold Main: %q %v", got, err)
	}
	unavailable.Store(true)
	if got, err := query(); !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("unreadable index: %q %v", got, err)
	}
	unavailable.Store(false)
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: "new", RootPath: "/project"})
	if got, err := query(); !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("new workspace: %q %v", got, err)
	}
	if got, err := loc.SymlinkStorage(ctx, inofs.RootIno, "/.git"); !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("unresolved route: %q %v", got, err)
	}
	if g.bootstrapState.Load() != bootstrapDiscover || mock.listCalls.Load() != 0 {
		t.Fatal("query started discovery")
	}
	if _, err := loc.Lookup(ctx, inofs.RootIno, "project"); err != nil || mock.listCalls.Load() != 1 {
		t.Fatalf("normal discovery: %v lists=%d", err, mock.listCalls.Load())
	}
}

func checkGitRouteBeforeRestore(t *testing.T, mock *mockGitServer, localHead string) {
	t.Helper()
	ctx := t.Context()
	// The first background restore misses. A normal access can retry it later.
	missed := make(chan struct{})
	var reads atomic.Int32
	retry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/git-state") && reads.Add(1) == 1 {
			http.NotFound(w, r)
			close(missed)
			return
		}
		mock.ServeHTTP(w, r)
	}))
	defer retry.Close()
	freshLocalRoot := t.TempDir()
	g2, err := New(inofs.NewMemFS(), Config{
		Client:         client.New(retry.URL, ""),
		LocalRoot:      freshLocalRoot,
		RescanInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("New g2: %v", err)
	}
	if err := g2.Start(ctx); err != nil {
		t.Fatalf("Start g2: %v", err)
	}
	defer func() { _ = g2.Stop(ctx) }()

	select {
	case <-missed:
	case <-time.After(5 * time.Second):
		t.Fatal("no initial restore attempt")
	}
	ws, _, ok := g2.workspaceFor("/repo/.git")
	if !ok || !ws.acquireRestore(ctx) {
		t.Fatal("workspace unavailable")
	}
	ws.releaseRestore()
	loc, err := localize.New(g2, localize.Config{Profile: "coding-agent", ApplyBuiltinDefaults: true, LocalRoot: freshLocalRoot, DeclarativeLocal: g2.RoutesLocalCtx})
	if err != nil {
		t.Fatal(err)
	}
	probe, cancel := inofs.WithRouteQuery(ctx)
	defer cancel(nil)
	parent, err := loc.Lookup(probe, inofs.RootIno, "repo")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = loc.Lookup(probe, parent.Ino, ".git"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("missing .git parent: %v", err)
	}
	dot := filepath.Join(freshLocalRoot, "overlay", "repo", ".git")
	if err = os.MkdirAll(dot, 0755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dot, "review-marker")
	if err = os.WriteFile(marker, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	route, err := loc.SymlinkStorage(ctx, parent.Ino, "/repo/.git")
	if err != nil || route != "local-conditional" {
		t.Fatalf("route %q: %v", route, err)
	}
	gitParent, err := loc.Lookup(probe, parent.Ino, ".git")
	if err != nil {
		t.Fatalf("query parent: %v", err)
	}
	if got, err := loc.SymlinkStorage(probe, gitParent.Ino, "/repo/.git/config"); err != nil || got != "local-conditional" {
		t.Fatalf("nested route: %q %v", got, err)
	}
	for i := range 2 {
		if got, err := loc.SymlinkStorage(ctx, parent.Ino, "/repo/target"); !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("gitignore probe %d requiring recovery: %q %v", i, got, err)
		}
	}
	if _, err = os.Stat(marker); err != nil {
		t.Fatalf("query removed marker: %v", err)
	}
	if _, err = os.Stat(filepath.Join(dot, "HEAD")); !os.IsNotExist(err) || reads.Load() != 1 {
		t.Fatalf("query restored HEAD: %v, checkpoint reads=%d", err, reads.Load())
	}

	// An ordinary parent lookup must still retry the checkpoint.
	if _, err = loc.Lookup(ctx, parent.Ino, ".git"); err != nil || reads.Load() != 2 {
		t.Fatalf("normal lookup: %v, checkpoint reads=%d", err, reads.Load())
	}
	restoredRepo := filepath.Join(freshLocalRoot, "overlay", "repo")
	restoredHead := runGitTestCmd(t, restoredRepo, "rev-parse", "HEAD")
	if restoredHead != localHead {
		t.Fatalf("restored HEAD = %s, want %s", restoredHead, localHead)
	}
}

func TestWorkspaceGitStateCheckpointAndRestore(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	t.Setenv(gitcache.EnvGitAllowLocalRepos, "1")

	mock, srv := newMockGitServer(t)
	localRoot := t.TempDir()
	ctx := context.Background()

	// Create a real local git repository under <localRoot>/overlay/repo plus a bare remote.
	repoDir := filepath.Join(localRoot, "overlay", "repo")
	bareDir := filepath.Join(t.TempDir(), "remote.git")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	runGitTestCmd(t, repoDir, "init", "-q", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", "a.txt")
	runGitTestCmd(t, repoDir, "-c", "user.name=tester", "-c", "user.email=t@example.com", "commit", "-q", "-m", "init")
	baseHead := runGitTestCmd(t, repoDir, "rev-parse", "HEAD")
	runGitTestCmd(t, repoDir, "clone", "-q", "--bare", repoDir, bareDir)

	// Make a second local commit not yet pushed to bare remote so pack upload is exercised.
	if err := os.WriteFile(filepath.Join(repoDir, "b.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile b.txt: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", "b.txt")
	runGitTestCmd(t, repoDir, "-c", "user.name=tester", "-c", "user.email=t@example.com", "commit", "-q", "-m", "local-only")
	localHead := runGitTestCmd(t, repoDir, "rev-parse", "HEAD")

	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-ckpt",
		RootPath:    "/repo",
		RepoURL:     "file://" + filepath.ToSlash(bareDir),
		HeadCommit:  baseHead,
	})

	g1, err := New(inofs.NewMemFS(), Config{
		Client:             client.New(srv.URL, ""),
		LocalRoot:          localRoot,
		CheckpointDebounce: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New g1: %v", err)
	}
	if err := g1.Start(ctx); err != nil {
		t.Fatalf("Start g1: %v", err)
	}

	// Trigger debounced checkpoint and flush via Drain.
	g1.ScheduleGitStateCheckpoint("/repo/.git/index")
	if err := g1.Drain(ctx); err != nil {
		t.Fatalf("Drain g1: %v", err)
	}
	if err := g1.Stop(ctx); err != nil {
		t.Fatalf("Stop g1: %v", err)
	}
	if err := g1.Start(ctx); !errors.Is(err, errGitRuntimeStopped) {
		t.Fatalf("Start after Stop err = %v, want errGitRuntimeStopped", err)
	}

	if !mock.hasState("ws-ckpt") {
		t.Fatal("checkpoint did not upload git state archive")
	}
	if mock.packCount("ws-ckpt") == 0 {
		t.Fatal("checkpoint did not upload object pack for local-only commit")
	}

	t.Run("route before restore", func(t *testing.T) { checkGitRouteBeforeRestore(t, mock, localHead) })
	// Simulate fresh mount with empty LocalRoot and verify atomic .git restore.
	freshLocalRoot := t.TempDir()
	g2, err := New(inofs.NewMemFS(), Config{
		Client:    client.New(srv.URL, ""),
		LocalRoot: freshLocalRoot,
	})
	if err != nil {
		t.Fatalf("New g2: %v", err)
	}
	if err := g2.Start(ctx); err != nil {
		t.Fatalf("Start g2: %v", err)
	}
	defer func() { _ = g2.Stop(ctx) }()

	// Calling RoutesLocalCtx synchronously ensures local .git restore completes.
	if !g2.RoutesLocalCtx(ctx, "/repo/.git/HEAD") {
		t.Fatal("RoutesLocalCtx(/repo/.git/HEAD) = false, want true")
	}
	restoredRepo := filepath.Join(freshLocalRoot, "overlay", "repo")
	restoredHead := runGitTestCmd(t, restoredRepo, "rev-parse", "HEAD")
	if restoredHead != localHead {
		t.Fatalf("restored HEAD = %s, want %s", restoredHead, localHead)
	}

	// Verify blobless unknown-size (-1) HEAD-tree lookup and read via persistent cat-file --batch.
	blobSHA := runGitTestCmd(t, restoredRepo, "rev-parse", "HEAD:b.txt")
	mock.setTree("ws-ckpt", baseHead, []client.GitTreeNode{
		{Path: "b.txt", Kind: "file", Mode: "100644", ObjectSHA: blobSHA, SizeBytes: -1},
	})
	g2.Reload(ctx)
	repoAttr, err := g2.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo) on g2: %v", err)
	}
	bAttr, err := g2.Lookup(ctx, repoAttr.Ino, "b.txt")
	if err != nil {
		t.Fatalf("Lookup(b.txt) via cat-file: %v", err)
	}
	if bAttr.Size != 3 {
		t.Fatalf("resolved blobless size = %d, want 3", bAttr.Size)
	}
	if got := string(readAllAt(t, g2, bAttr.Ino)); got != "v2\n" {
		t.Fatalf("cat-file ReadAt(b.txt) = %q, want %q", got, "v2\\n")
	}
	t.Run("route retries unknown ignore size", func(t *testing.T) {
		rules := filepath.Join(t.TempDir(), "rules")
		if err := os.WriteFile(rules, []byte("target\n"), 0600); err != nil {
			t.Fatal(err)
		}
		// Compute the ID without making the blob available yet.
		sha := runGitTestCmd(t, restoredRepo, "hash-object", rules)
		empty := runGitTestCmd(t, restoredRepo, "hash-object", "-w", "--stdin")
		mock.setTree("ws-ckpt", baseHead, []client.GitTreeNode{
			{Path: ".gitignore", Kind: "file", Mode: "100644", ObjectSHA: sha, SizeBytes: -1},
			{Path: "empty", Kind: "file", Mode: "100644", ObjectSHA: empty, SizeBytes: -1},
		})
		g2.Reload(ctx)
		loc, err := localize.New(g2, localize.Config{Profile: "coding-agent", ApplyBuiltinDefaults: true, LocalRoot: freshLocalRoot, DeclarativeLocal: g2.RoutesLocalCtx})
		if err != nil {
			t.Fatal(err)
		}
		parent, err := loc.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatal(err)
		}
		if a, err := g2.Lookup(ctx, parent.Ino, ".gitignore"); err != nil || a.Size != 0 {
			t.Fatalf("ordinary lookup: %+v %v", a, err)
		}
		probe, cancel := inofs.WithRouteQuery(ctx)
		defer cancel(nil)
		if a, err := g2.Lookup(probe, parent.Ino, "empty"); err != nil || a.Size != 0 || probe.Err() != nil {
			t.Fatalf("empty blob: %+v %v, cause %v", a, err, context.Cause(probe))
		}
		route := func() (string, error) { return loc.SymlinkStorage(ctx, parent.Ino, "/repo/target") }
		if got, err := route(); got != "" || !errors.Is(err, inofs.ErrAgain) {
			t.Fatalf("unknown ignore size: %q %v", got, err)
		}
		runGitTestCmd(t, restoredRepo, "hash-object", "-w", rules)
		if got, err := route(); got != "local-conditional" || err != nil {
			t.Fatalf("retry after blob became available: %q %v", got, err)
		}
	})
}

/* Additional Edge-Case Tests */

type zeroAllocStubFS struct {
	inofs.BaseFS
	attr inofs.Attr
}

func (s *zeroAllocStubFS) Lookup(context.Context, uint64, string) (inofs.Attr, error) {
	return s.attr, nil
}
func (s *zeroAllocStubFS) GetAttr(context.Context, uint64) (inofs.Attr, error) { return s.attr, nil }
func (s *zeroAllocStubFS) ReadDir(context.Context, uint64) ([]inofs.DirEntry, error) {
	return nil, nil
}
func (s *zeroAllocStubFS) ReadAt(context.Context, uint64, int64, []byte) (int, error)  { return 0, nil }
func (s *zeroAllocStubFS) WriteAt(context.Context, uint64, int64, []byte) (int, error) { return 0, nil }
func (s *zeroAllocStubFS) Flush(context.Context, uint64) error                         { return nil }
func (s *zeroAllocStubFS) Fsync(context.Context, uint64, bool) error                   { return nil }
func (s *zeroAllocStubFS) Start(context.Context) error                                 { return nil }
func (s *zeroAllocStubFS) Drain(context.Context) error                                 { return nil }
func (s *zeroAllocStubFS) Stop(context.Context) error                                  { return nil }

func TestZeroWorkspaceHotPathZeroAllocs(t *testing.T) {
	_, srv := newMockGitServer(t)
	stub := &zeroAllocStubFS{attr: inofs.Attr{Ino: 2, Kind: inofs.KindRegular, Mode: 0o644}}
	g, err := New(stub, Config{Client: client.New(srv.URL, "")})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	buf := make([]byte, 16)
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = g.Lookup(ctx, inofs.RootIno, "file")
		_, _ = g.GetAttr(ctx, 2)
		_, _ = g.ReadDir(ctx, inofs.RootIno)
		_, _ = g.ReadAt(ctx, 2, 0, buf)
		_, _ = g.WriteAt(ctx, 2, 0, buf)
		_ = g.Flush(ctx, 2)
		_ = g.Fsync(ctx, 2, false)
	})
	if allocs != 0 {
		t.Fatalf("zero-workspace hot path allocated %.1f times per run, want 0", allocs)
	}
}

func TestModifyInnerBaseFileAndBudgetRelease(t *testing.T) {
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	ctx := context.Background()

	// Seed Inner MemFS with /repo/base.txt.
	repoMemAttr, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
	if err != nil {
		t.Fatalf("mem.Mkdir: %v", err)
	}
	baseMemAttr, mf, err := mem.Create(ctx, repoMemAttr.Ino, "base.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
	if err != nil {
		t.Fatalf("mem.Create: %v", err)
	}
	if _, err := mf.WriteAt(ctx, 0, []byte("hello base")); err != nil {
		t.Fatalf("mem.WriteAt: %v", err)
	}
	_ = mf.Release(ctx)

	mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws-base", RootPath: "/repo"})
	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(mem, Config{
		Client:     client.New(srv.URL, ""),
		SyncPolicy: "close-sync",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	baseAttr, err := g.Lookup(ctx, repoAttr.Ino, "base.txt")
	if err != nil || baseAttr.Ino != baseMemAttr.Ino {
		t.Fatalf("Lookup(base.txt) = %+v, err=%v, want ino=%d", baseAttr, err, baseMemAttr.Ino)
	}

	fh, err := g.Open(ctx, baseAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open(base.txt): %v", err)
	}
	if _, err := fh.WriteAt(ctx, 6, []byte("git!")); err != nil {
		t.Fatalf("WriteAt(base.txt): %v", err)
	}
	if budget.Used() <= 0 {
		t.Fatal("expected positive memory budget usage while handle buffer is live")
	}
	if err := fh.Release(ctx); err != nil {
		t.Fatalf("Release(base.txt): %v", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("memory budget not released after handle close: used=%d", budget.Used())
	}

	// Reading via FS sees patched overlay; Inner MemFS remains untouched.
	if got := string(readAllAt(t, g, baseAttr.Ino)); got != "hello git!" {
		t.Fatalf("FS ReadAt(base.txt) = %q, want %q", got, "hello git!")
	}
	if got := string(readAllAt(t, mem, baseMemAttr.Ino)); got != "hello base" {
		t.Fatalf("Inner MemFS base.txt mutated to %q, want %q", got, "hello base")
	}
}

func TestWorkspaceDeletionReloadAndStopRetry(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	mock, srv := newMockGitServer(t)
	localRoot := t.TempDir()
	ctx := context.Background()

	repoDir := filepath.Join(localRoot, "overlay", "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	runGitTestCmd(t, repoDir, "init", "-q", "-b", "main")
	runGitTestCmd(t, repoDir, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "seed")
	head := runGitTestCmd(t, repoDir, "rev-parse", "HEAD")

	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-retry",
		RootPath:    "/repo",
		HeadCommit:  head,
	})
	mock.failState.Store(true)

	g, err := New(inofs.NewMemFS(), Config{
		Client:    client.New(srv.URL, ""),
		LocalRoot: localRoot,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Obtain a virtual git inode, then delete the workspace and reload.
	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil || !IsGitIno(repoAttr.Ino) {
		t.Fatalf("Lookup(repo) = %+v, err=%v", repoAttr, err)
	}

	// First Stop fails because server rejects /git-state upload; retry succeeds once server recovers.
	if err := g.Stop(ctx); err == nil {
		t.Fatal("expected Stop to surface failed checkpoint upload")
	}
	mock.failState.Store(false)
	if err := g.Stop(ctx); err != nil {
		t.Fatalf("retry Stop: %v", err)
	}
	if !mock.hasState("ws-retry") {
		t.Fatal("retry Stop did not upload git state")
	}

	// Verify marking workspace deleted clears HasWorkspaces and stale GitIno returns ErrNotFound.
	g2, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, "")})
	if err != nil {
		t.Fatalf("New g2: %v", err)
	}
	if err := g2.Start(ctx); err != nil {
		t.Fatalf("Start g2: %v", err)
	}
	defer func() { _ = g2.Stop(ctx) }()

	attr2, err := g2.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil || !IsGitIno(attr2.Ino) {
		t.Fatalf("Lookup(repo) on g2 = %+v, err=%v", attr2, err)
	}
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-retry",
		RootPath:    "/repo",
		Status:      "deleted",
	})
	g2.Reload(ctx)
	if g2.HasWorkspaces() {
		t.Fatal("expected HasWorkspaces() == false after workspace deleted")
	}
	if _, err := g2.GetAttr(ctx, attr2.Ino); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("GetAttr on stale git inode = %v, want ErrNotFound", err)
	}
}

type mockGitInnerOptionalFS struct {
	*inofs.MemFS
	mu         sync.Mutex
	xattrs     map[uint64]map[string][]byte
	locks      map[uint64]map[uint64]inofs.FileLock
	mknodCalls atomic.Int64
	stopCalls  atomic.Int64
}

func newMockGitInnerOptionalFS() *mockGitInnerOptionalFS {
	return &mockGitInnerOptionalFS{
		MemFS:  inofs.NewMemFS(),
		xattrs: make(map[uint64]map[string][]byte),
		locks:  make(map[uint64]map[uint64]inofs.FileLock),
	}
}

func (m *mockGitInnerOptionalFS) Stop(ctx context.Context) error {
	m.stopCalls.Add(1)
	return m.MemFS.Stop(ctx)
}

func (m *mockGitInnerOptionalFS) GetXattr(_ context.Context, ino uint64, name string) ([]byte, error) {
	if IsGitIno(ino) {
		return nil, inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if attrs := m.xattrs[ino]; attrs != nil {
		if v, ok := attrs[name]; ok {
			return append([]byte(nil), v...), nil
		}
	}
	return nil, inofs.ErrNoAttr
}

func (m *mockGitInnerOptionalFS) SetXattr(_ context.Context, ino uint64, name string, value []byte, _ uint32) error {
	if IsGitIno(ino) {
		return inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.xattrs[ino] == nil {
		m.xattrs[ino] = make(map[string][]byte)
	}
	m.xattrs[ino][name] = append([]byte(nil), value...)
	return nil
}

func (m *mockGitInnerOptionalFS) ListXattr(_ context.Context, ino uint64) ([]string, error) {
	if IsGitIno(ino) {
		return nil, inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	attrs := m.xattrs[ino]
	if len(attrs) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(attrs))
	for k := range attrs {
		out = append(out, k)
	}
	return out, nil
}

func (m *mockGitInnerOptionalFS) RemoveXattr(_ context.Context, ino uint64, name string) error {
	if IsGitIno(ino) {
		return inofs.ErrStale
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	attrs := m.xattrs[ino]
	if attrs == nil {
		return inofs.ErrNoAttr
	}
	if _, ok := attrs[name]; !ok {
		return inofs.ErrNoAttr
	}
	delete(attrs, name)
	return nil
}

func (m *mockGitInnerOptionalFS) Mknod(_ context.Context, parent uint64, name string, mode uint32, rdev uint32) (inofs.Attr, error) {
	m.mknodCalls.Add(1)
	if IsGitIno(parent) {
		return inofs.Attr{}, inofs.ErrStale
	}
	return inofs.Attr{
		Ino:   7777,
		Kind:  inofs.KindFromMode(mode),
		Mode:  mode & 0o7777,
		Nlink: 1,
		Rdev:  rdev,
	}, nil
}

func (m *mockGitInnerOptionalFS) GetLk(_ context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	owner := lk.EffectiveOwner()
	for o, held := range m.locks[ino] {
		if o != owner && held.Start <= lk.End && lk.Start <= held.End && (held.Type == inofs.LockWrite || lk.Type == inofs.LockWrite) {
			return held, true, nil
		}
	}
	return inofs.FileLock{}, false, nil
}

func (m *mockGitInnerOptionalFS) SetLk(_ context.Context, ino uint64, lk inofs.FileLock, _ bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	owner := lk.EffectiveOwner()
	if lk.Type == inofs.LockUnlock {
		if owners := m.locks[ino]; owners != nil {
			delete(owners, owner)
			if len(owners) == 0 {
				delete(m.locks, ino)
			}
		}
		return nil
	}
	for o, held := range m.locks[ino] {
		if o != owner && held.Start <= lk.End && lk.Start <= held.End && (held.Type == inofs.LockWrite || lk.Type == inofs.LockWrite) {
			return inofs.ErrAgain
		}
	}
	if m.locks[ino] == nil {
		m.locks[ino] = make(map[uint64]inofs.FileLock)
	}
	m.locks[ino][owner] = lk
	return nil
}

func (m *mockGitInnerOptionalFS) lockCount(ino uint64) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.locks[ino])
}

func TestGitXattrMknodLockFSAndFallocate(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	inner := newMockGitInnerOptionalFS()

	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-opt",
		RootPath:    "/repo",
		HeadCommit:  "0123456789abcdef0123456789abcdef01234567",
	})
	mock.setOverlay("ws-opt", client.GitOverlayEntry{
		Path:    "hello.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("hello"),
	})

	g, err := New(inner, Config{Client: client.New(srv.URL, "")})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil || !IsGitIno(repoAttr.Ino) {
		t.Fatalf("Lookup(repo) = %+v, err=%v", repoAttr, err)
	}
	helloAttr, err := g.Lookup(ctx, repoAttr.Ino, "hello.txt")
	if err != nil || !IsGitIno(helloAttr.Ino) {
		t.Fatalf("Lookup(hello.txt) = %+v, err=%v", helloAttr, err)
	}

	// 1. XattrFS on git inodes must NOT jump to Inner (which would return ErrStale).
	if _, err := g.GetXattr(ctx, helloAttr.Ino, "user.k"); !errors.Is(err, inofs.ErrNoAttr) {
		t.Fatalf("GetXattr(git) = %v, want ErrNoAttr", err)
	}
	if names, err := g.ListXattr(ctx, helloAttr.Ino); err != nil || names != nil {
		t.Fatalf("ListXattr(git) = (%v, %v), want (nil, nil)", names, err)
	}
	if err := g.SetXattr(ctx, helloAttr.Ino, "user.k", []byte("v"), 0); !errors.Is(err, inofs.ErrNotSup) {
		t.Fatalf("SetXattr(git) = %v, want ErrNotSup", err)
	}
	if err := g.RemoveXattr(ctx, helloAttr.Ino, "user.k"); !errors.Is(err, inofs.ErrNoAttr) {
		t.Fatalf("RemoveXattr(git) = %v, want ErrNoAttr", err)
	}

	// Non-git inode delegates XattrFS to Inner.
	extAttr, extFile, err := g.Create(ctx, inofs.RootIno, "outside.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create outside.txt: %v", err)
	}
	_ = extFile.Release(ctx)
	if err := g.SetXattr(ctx, extAttr.Ino, "user.k", []byte("v"), 0); err != nil {
		t.Fatalf("SetXattr(outside): %v", err)
	}
	if got, err := g.GetXattr(ctx, extAttr.Ino, "user.k"); err != nil || string(got) != "v" {
		t.Fatalf("GetXattr(outside) = (%q, %v), want (\"v\", nil)", got, err)
	}

	// 2. SpecialFS (Mknod): regular inside git workspace routes through Create; FIFO returns ErrNotSup (never ErrStale!).
	regAttr, err := g.Mknod(ctx, repoAttr.Ino, "mknod-reg.txt", inofs.KindRegular.SIFMT()|0o644, 0)
	if err != nil || !IsGitIno(regAttr.Ino) {
		t.Fatalf("Mknod regular in git ws = (%+v, %v), want GitIno", regAttr, err)
	}
	if inner.mknodCalls.Load() != 0 {
		t.Fatalf("Mknod regular in git ws called Inner: %d", inner.mknodCalls.Load())
	}
	if _, err := g.Mknod(ctx, repoAttr.Ino, "mknod-fifo", inofs.KindFifo.SIFMT()|0o644, 0); !errors.Is(err, inofs.ErrNotSup) {
		t.Fatalf("Mknod FIFO in git ws = %v, want ErrNotSup", err)
	}
	if inner.mknodCalls.Load() != 0 {
		t.Fatalf("Mknod FIFO in git ws called Inner: %d", inner.mknodCalls.Load())
	}
	// Mknod outside git workspace delegates to Inner SpecialFS.
	extFifo, err := g.Mknod(ctx, inofs.RootIno, "ext-fifo", inofs.KindFifo.SIFMT()|0o644, 0)
	if err != nil || extFifo.Kind != inofs.KindFifo || inner.mknodCalls.Load() != 1 {
		t.Fatalf("Mknod outside git ws = (%+v, %v), calls=%d", extFifo, err, inner.mknodCalls.Load())
	}

	// 3. Fallocate on git inode grows file without recursing infinitely.
	if err := g.Fallocate(ctx, regAttr.Ino, 0, 16, 0); err != nil {
		t.Fatalf("Fallocate(git): %v", err)
	}
	if st, err := g.GetAttr(ctx, regAttr.Ino); err != nil || st.Size != 16 {
		t.Fatalf("after Fallocate(git): attr=%+v err=%v", st, err)
	}

	// 4. LockFS on git inodes cleans up locks on Unlink (and after final Release when unlinked open).
	if err := g.SetLk(ctx, regAttr.Ino, inofs.FileLock{Start: 0, End: 16, Type: inofs.LockWrite, Owner: 1}, false); err != nil {
		t.Fatalf("SetLk(git): %v", err)
	}
	if _, conflict, err := g.GetLk(ctx, regAttr.Ino, inofs.FileLock{Start: 4, End: 8, Type: inofs.LockRead, Owner: 2}); err != nil || !conflict {
		t.Fatalf("GetLk(git) conflict = (%v, %v), want (true, nil)", conflict, err)
	}
	if err := g.Unlink(ctx, repoAttr.Ino, "mknod-reg.txt"); err != nil {
		t.Fatalf("Unlink(mknod-reg.txt): %v", err)
	}
	if n := inner.lockCount(regAttr.Ino); n != 0 {
		t.Fatalf("stale git lock left after Unlink: %d", n)
	}
	if _, err := g.GetXattr(ctx, regAttr.Ino, "user.k"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("GetXattr(unlinked git) = %v, want ErrNotFound", err)
	}

	// Unlinked-while-open retains lock until final Release.
	openAttr, openF, err := g.Create(ctx, repoAttr.Ino, "open-lock.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create open-lock.txt: %v", err)
	}
	if err := g.SetLk(ctx, openAttr.Ino, inofs.FileLock{Start: 0, End: 8, Type: inofs.LockWrite, Owner: 9}, false); err != nil {
		t.Fatalf("SetLk(open git): %v", err)
	}
	if err := g.Unlink(ctx, repoAttr.Ino, "open-lock.txt"); err != nil {
		t.Fatalf("Unlink(open-lock.txt): %v", err)
	}
	if n := inner.lockCount(openAttr.Ino); n != 1 {
		t.Fatalf("lock dropped while git handle still open: count=%d", n)
	}
	if err := openF.Release(ctx); err != nil {
		t.Fatalf("Release(open-lock.txt): %v", err)
	}
	if n := inner.lockCount(openAttr.Ino); n != 0 {
		t.Fatalf("stale git lock left after final Release: %d", n)
	}
}

func TestGitStopCancelledAndShortDeadlineStillStopsInner(t *testing.T) {
	// Case 1: Stop with an already-cancelled context must still call Inner.Stop.
	{
		_, srv := newMockGitServer(t)
		inner := newMockGitInnerOptionalFS()
		g, err := New(inner, Config{Client: client.New(srv.URL, "")})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = g.Stop(canceledCtx)
		if inner.stopCalls.Load() != 1 {
			t.Fatalf("cancelled Stop did not call Inner.Stop: calls=%d", inner.stopCalls.Load())
		}
	}

	// Case 2: Stop with a short deadline while overlay flush stalls on the server
	// must bound the stop goroutine (cancelling the in-flight HTTP request) and
	// still call Inner.Stop without hanging.
	{
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		mock.addWorkspace(client.GitWorkspace{
			WorkspaceID: "ws-stall",
			RootPath:    "/repo",
			HeadCommit:  "0123456789abcdef0123456789abcdef01234567",
		})
		stallCh := make(chan struct{})
		reqCancelled := make(chan struct{}, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
				// Drain body so net/http starts background read to observe client disconnect.
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case <-r.Context().Done():
					select {
					case reqCancelled <- struct{}{}:
					default:
					}
				case <-stallCh:
				}
				w.WriteHeader(http.StatusRequestTimeout)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		defer func() {
			close(stallCh)
			srv.Close()
		}()

		inner := newMockGitInnerOptionalFS()
		g, err := New(inner, Config{Client: client.New(srv.URL, "")})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}

		repoAttr, err := g.Lookup(context.Background(), inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		_, f, err := g.Create(context.Background(), repoAttr.Ino, "dirty.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create(dirty.txt): %v", err)
		}
		if _, err := f.WriteAt(context.Background(), 0, []byte("unflushed")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}

		stopCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		err = g.Stop(stopCtx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop with short deadline err = %v, want DeadlineExceeded", err)
		}
		if inner.stopCalls.Load() != 1 {
			t.Fatalf("short-deadline Stop did not call Inner.Stop: calls=%d", inner.stopCalls.Load())
		}
		select {
		case <-reqCancelled:
		case <-time.After(2 * time.Second):
			t.Fatal("in-flight overlay commit was not cancelled when Stop ctx expired")
		}
	}
}

func TestGitCopyFileRangeOverlappingSelfCopy(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)

	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-copy",
		RootPath:    "/repo",
		HeadCommit:  "0123456789abcdef0123456789abcdef01234567",
	})

	g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, "")})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}

	// Build a 600 KiB deterministic payload (> 256 KiB copy chunk size) to
	// exercise multi-chunk backward copying on overlapping same-inode ranges.
	const totalSize = 600 * 1024
	orig := make([]byte, totalSize)
	for i := range orig {
		orig[i] = byte((i*17 + 3) & 0xff)
	}
	attr, f, err := g.Create(ctx, repoAttr.Ino, "overlap.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, orig); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	const (
		copyLen = 400 * 1024
		shift   = 128 * 1024
	)
	n, err := g.CopyFileRange(ctx, attr.Ino, 0, attr.Ino, shift, copyLen)
	if err != nil || n != copyLen {
		t.Fatalf("forward overlapping CopyFileRange = (%d, %v), want (%d, nil)", n, err, copyLen)
	}
	want := append([]byte(nil), orig...)
	copy(want[shift:shift+copyLen], orig[:copyLen])
	got := readAllAt(t, g, attr.Ino)
	if !bytes.Equal(got, want) {
		t.Fatalf("forward overlapping CopyFileRange corrupted bytes (len got=%d want=%d)", len(got), len(want))
	}

	// Backward overlapping self-copy: [128 KiB, 528 KiB) -> [0, 400 KiB).
	n, err = g.CopyFileRange(ctx, attr.Ino, shift, attr.Ino, 0, copyLen)
	if err != nil || n != copyLen {
		t.Fatalf("backward overlapping CopyFileRange = (%d, %v), want (%d, nil)", n, err, copyLen)
	}
	want2 := append([]byte(nil), want...)
	copy(want2[:copyLen], want[shift:shift+copyLen])
	got2 := readAllAt(t, g, attr.Ino)
	if !bytes.Equal(got2, want2) {
		t.Fatalf("backward overlapping CopyFileRange corrupted bytes (len got=%d want=%d)", len(got2), len(want2))
	}
}

/* Dormant-by-Default & Fast-Clone On-Demand Discovery Tests */

func TestBootstrapIndexMissRechecked(t *testing.T) {
	for _, trigger := range []string{"first .git access", "direct lookup", "idle rescan"} {
		t.Run(trigger, func(t *testing.T) {
			mock, srv := newMockGitServer(t)
			refreshed := make(chan struct{}, 1)
			interval := time.Hour
			if trigger == "idle rescan" {
				interval = 25 * time.Millisecond
			}
			mem := inofs.NewMemFS()
			repo, err := mem.Mkdir(t.Context(), inofs.RootIno, "repo", 0o755)
			if err != nil {
				t.Fatal(err)
			}
			localRoot := t.TempDir()
			if trigger == "direct lookup" {
				localRoot = ""
			}
			g, err := New(mem, Config{
				Client:             client.New(srv.URL, ""),
				LocalRoot:          localRoot,
				IndexAbsentAtMount: true,
				RescanInterval:     interval,
				OnWorkspaceRefresh: func(bool) {
					select {
					case refreshed <- struct{}{}:
					default:
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			// The first workspace was registered after bootstrap, before Start.
			// No local marker or reset event will wake this exclusive mount.
			mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws", RootPath: "/repo"})
			if err := g.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = g.Stop(t.Context()) }()
			if trigger == "idle rescan" {
				select {
				case <-refreshed:
				case <-time.After(3 * time.Second):
					t.Fatal("idle mount never discovered workspace")
				}
			} else if mock.listCalls.Load() != 0 {
				t.Fatal("bootstrap miss added a synchronous workspace list")
			}
			if trigger == "direct lookup" {
				if _, err := g.Lookup(t.Context(), inofs.RootIno, "repo"); err != nil {
					t.Fatal(err)
				}
				_, _ = g.Lookup(t.Context(), repo.Ino, ".git")
				if !g.hasWorkspaces.Load() {
					t.Fatal("direct .git lookup failed to discover workspace")
				}
			}
			if !g.RoutesLocalCtx(t.Context(), "/repo/.git/HEAD") {
				t.Fatal("registered .git was routed to the remote tree")
			}
		})
	}
}

func TestBootstrapIndexBeforeFirstNamespaceOp(t *testing.T) {
	for _, op := range []string{"lookup", "readdir", "readdirpage", "create", "retry", "incomplete tree"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			mock, srv := newMockGitServer(t)
			var failTree atomic.Bool
			if op == "incomplete tree" {
				failTree.Store(true)
				srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if failTree.Load() && r.URL.Path == "/v1/git-workspaces/ws/tree" {
						http.Error(w, "tree unavailable", http.StatusForbidden)
						return
					}
					mock.ServeHTTP(w, r)
				}))
				defer srv.Close()
			}
			mem := inofs.NewMemFS()
			repo, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
			if err != nil {
				t.Fatal(err)
			}
			g, err := New(mem, Config{
				Client:             client.New(srv.URL, ""),
				LocalRoot:          t.TempDir(),
				SyncPolicy:         "close-sync",
				IndexAbsentAtMount: true,
				RescanInterval:     time.Hour,
			})
			if err != nil {
				t.Fatal(err)
			}
			// A known parent inode lets each operation run first, without a
			// preliminary lookup that could itself discover the workspace.
			g.recordDirPath(repo.Ino, "/repo")
			const head = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws", RootPath: "/repo", HeadCommit: head})
			mock.setTree("ws", head, []client.GitTreeNode{
				{Path: "tracked.txt", Kind: "file", Mode: "100644", ObjectSHA: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SizeBytes: 7},
			})
			if err := g.Start(ctx); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = g.Stop(ctx) }()
			if mock.listCalls.Load() != 0 {
				t.Fatal("synchronous workspace list during startup")
			}
			switch op {
			case "lookup":
				attr, err := g.Lookup(ctx, repo.Ino, "tracked.txt")
				if err != nil || !IsGitIno(attr.Ino) || attr.Size != 7 {
					t.Fatalf("tree-only lookup: attr=%+v err=%v", attr, err)
				}
			case "readdir", "readdirpage":
				var entries []inofs.DirEntry
				if op == "readdir" {
					entries, err = g.ReadDir(ctx, repo.Ino)
				} else {
					var page inofs.DirPage
					page, err = g.ReadDirPage(ctx, repo.Ino, "", 128)
					entries = page.Entries
				}
				if err != nil || len(entries) != 1 || entries[0].Name != "tracked.txt" {
					t.Fatalf("tree-only listing: entries=%+v err=%v", entries, err)
				}
			case "create", "retry", "incomplete tree":
				const flags = uint32(os.O_CREATE | os.O_RDWR)
				if op == "incomplete tree" {
					if _, _, err := g.Create(ctx, repo.Ino, "new.txt", 0o644, flags); !errors.Is(err, inofs.ErrAgain) {
						t.Fatalf("create before tree loaded: %v", err)
					}
					failTree.Store(false)
				}
				if op == "retry" {
					canceled, cancel := context.WithCancel(ctx)
					cancel()
					if _, _, err := g.Create(canceled, repo.Ino, "new.txt", 0o644, flags); !errors.Is(err, context.Canceled) {
						t.Fatalf("canceled create: %v", err)
					}
				}
				attr, fh, err := g.Create(ctx, repo.Ino, "new.txt", 0o644, flags)
				if err != nil {
					t.Fatal(err)
				}
				_, writeErr := fh.WriteAt(ctx, 0, []byte("new"))
				if err := fh.Release(ctx); err != nil || writeErr != nil {
					t.Fatalf("write=%v release=%v", writeErr, err)
				}
				if e := mock.overlaySnapshot("ws")["new.txt"]; !IsGitIno(attr.Ino) || e.Op != "upsert" || string(e.Content) != "new" {
					t.Fatalf("create missed workspace overlay: ino=%d entry=%+v", attr.Ino, e)
				}
				if _, err := mem.Lookup(ctx, repo.Ino, "new.txt"); !errors.Is(err, inofs.ErrNotFound) {
					t.Fatalf("create reached base filesystem: %v", err)
				}
			}
		})
	}
}

func TestDormantMountZeroRefresh(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	var refreshCount, forcedCount atomic.Int32
	g, err := New(mem, Config{
		Client:          client.New(srv.URL, ""),
		LocalRoot:       localRoot,
		RescanInterval:  30 * time.Millisecond,
		DiscoveryWindow: 20 * time.Millisecond,
		OnWorkspaceRefresh: func(forced bool) {
			refreshCount.Add(1)
			if forced {
				forcedCount.Add(1)
			}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	// Mirror git-workspace-ondemand.t G0: ordinary FS ops + .git-like dir + .git probes.
	dormantDir, err := g.Mkdir(ctx, inofs.RootIno, "dormant", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(dormant): %v", err)
	}
	plainDir, err := g.Mkdir(ctx, dormantDir.Ino, "plain", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(plain): %v", err)
	}
	if _, err := g.Mkdir(ctx, plainDir.Ino, ".git-like", 0o755); err != nil {
		t.Fatalf("Mkdir(.git-like): %v", err)
	}
	for i := range 10 {
		name := fmt.Sprintf("f-%d.txt", i)
		attr, f, err := g.Create(ctx, plainDir.Ino, name, 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("Create(%s): %v", name, err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte(fmt.Sprintf("iter-%d\n", i))); err != nil {
			t.Fatalf("WriteAt(%s): %v", name, err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("Release(%s): %v", name, err)
		}
		_ = readAllAt(t, g, attr.Ino)
	}
	if _, err := g.ReadDir(ctx, dormantDir.Ino); err != nil {
		t.Fatalf("ReadDir(dormant): %v", err)
	}
	if _, err := g.ReadDirPage(ctx, dormantDir.Ino, "", 16); err != nil {
		t.Fatalf("ReadDirPage(dormant): %v", err)
	}

	// Probe .git paths repeatedly while dormant: must stay at refresh == 0.
	for range 5 {
		if g.RoutesLocalCtx(ctx, "/dormant/plain/.git") {
			t.Fatal("RoutesLocalCtx returned true on dormant mount")
		}
		if g.RoutesLocalCtx(ctx, "/dormant/plain/.git/HEAD") {
			t.Fatal("RoutesLocalCtx returned true on dormant mount")
		}
		if _, err := g.Lookup(ctx, plainDir.Ino, ".git"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(.git) on dormant mount = %v, want ErrNotFound", err)
		}
	}

	// Even after periodic RescanInterval ticks, an SSE EventResetAll (initial_sync),
	// and Drain, a dormant mount with no workspaces must emit zero refreshes.
	mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll, KernelInvalidate: false})
	time.Sleep(100 * time.Millisecond)
	if err := g.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	if refreshCount.Load() != 0 || forcedCount.Load() != 0 || mock.listCalls.Load() != 0 {
		t.Fatalf("dormant mount refreshed: refresh=%d forced=%d listCalls=%d, want 0/0/0",
			refreshCount.Load(), forcedCount.Load(), mock.listCalls.Load())
	}
	g.mu.RLock()
	armed := g.armed
	confirmed := g.dormantConfirmed
	g.mu.RUnlock()
	if armed || !confirmed {
		t.Fatalf("dormant state: armed=%v dormantConfirmed=%v, want false/true", armed, confirmed)
	}

	// Subtree-scoped mount: a remote index entry outside RemoteRoot keeps mount dormant.
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-outside",
		RootPath:    "/other/repo",
		HeadCommit:  "1111111111111111111111111111111111111111",
	})
	var subRefreshes atomic.Int32
	gSub, err := New(inofs.NewMemFS(), Config{
		Client:     client.New(srv.URL, ""),
		LocalRoot:  t.TempDir(),
		RemoteRoot: "/team",
		OnWorkspaceRefresh: func(bool) {
			subRefreshes.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("New(sub): %v", err)
	}
	if err := gSub.Start(ctx); err != nil {
		t.Fatalf("Start(sub): %v", err)
	}
	defer func() { _ = gSub.Stop(ctx) }()
	if subRefreshes.Load() != 0 || mock.listCalls.Load() != 0 {
		t.Fatalf("subtree mount armed from outside-root index entry: refreshes=%d listCalls=%d",
			subRefreshes.Load(), mock.listCalls.Load())
	}
}

func TestFastCloneBackToBackDiscoveryAndPreExistingDirIno(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	var refreshCount, forcedCount atomic.Int32
	g, err := New(mem, Config{
		Client:          client.New(srv.URL, ""),
		LocalRoot:       localRoot,
		SyncPolicy:      "close-sync",
		DiscoveryWindow: 2 * time.Second,
		RescanInterval:  60 * time.Second,
		OnWorkspaceRefresh: func(forced bool) {
			refreshCount.Add(1)
			if forced {
				forcedCount.Add(1)
			}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var eventsMu sync.Mutex
	var events []inofs.CacheEvent
	unsub := g.Subscribe(func(ev inofs.CacheEvent) {
		eventsMu.Lock()
		events = append(events, ev)
		eventsMu.Unlock()
	})
	defer unsub()

	// 1. Start dormant mount: refresh == 0.
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	if refreshCount.Load() != 0 || forcedCount.Load() != 0 {
		t.Fatalf("initial dormant mount: refresh=%d forced=%d, want 0/0", refreshCount.Load(), forcedCount.Load())
	}

	// 2. Create /repo-fast via Mkdir while hasWorkspaces == false (captures pre-existing remote ino).
	repoFastAttr, err := g.Mkdir(ctx, inofs.RootIno, "repo-fast", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(repo-fast): %v", err)
	}
	if IsGitIno(repoFastAttr.Ino) {
		t.Fatalf("expected non-git inode from Mkdir while dormant, got %#x", repoFastAttr.Ino)
	}
	repoFastIno := repoFastAttr.Ino

	// 3. MarkWorkspacePending + RoutesLocalCtx during git clone: returns true, refresh still 0.
	if err := gitcache.MarkWorkspacePending(ctx, localRoot, "/repo-fast"); err != nil {
		t.Fatalf("MarkWorkspacePending(repo-fast): %v", err)
	}
	if !g.RoutesLocalCtx(ctx, "/repo-fast/.git") {
		t.Fatal("RoutesLocalCtx(/repo-fast/.git) = false while pending, want true")
	}
	if refreshCount.Load() != 0 || forcedCount.Load() != 0 {
		t.Fatalf("pending clone should not refresh yet: refresh=%d forced=%d", refreshCount.Load(), forcedCount.Load())
	}

	// 4. Register repo-fast on mock server with HEAD tree + MarkWorkspaceRegistered
	//    (leaving pending marker in place, matching cmd/drive9/cli/git.go).
	const (
		headSHA   = "1111111111111111111111111111111111111111"
		readmeSHA = "2222222222222222222222222222222222222222"
		guideSHA  = "3333333333333333333333333333333333333333"
		file0SHA  = "4444444444444444444444444444444444444444"
	)
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-fast",
		RootPath:    "/repo-fast",
		HeadCommit:  headSHA,
		Mode:        "fast",
	})
	mock.setTree("ws-fast", headSHA, []client.GitTreeNode{
		{Path: "README.md", Kind: "file", Mode: "100644", ObjectSHA: readmeSHA, SizeBytes: int64(len("Drive9 fixture\n"))},
		{Path: "docs/guide.md", Kind: "file", Mode: "100644", ObjectSHA: guideSHA, SizeBytes: int64(len("guide\n"))},
		{Path: "tree/dir00/file0000.txt", Kind: "file", Mode: "100644", ObjectSHA: file0SHA, SizeBytes: int64(len("f0\n"))},
	})
	for sha, body := range map[string]string{
		readmeSHA: "Drive9 fixture\n",
		guideSHA:  "guide\n",
		file0SHA:  "f0\n",
	} {
		if err := gitcache.WriteBlob(ctx, localRoot, "ws-fast", headSHA, sha, []byte(body)); err != nil {
			t.Fatalf("WriteBlob(%s): %v", sha, err)
		}
	}
	if err := gitcache.MarkWorkspaceRegistered(ctx, localRoot, "ws-fast"); err != nil {
		t.Fatalf("MarkWorkspaceRegistered(ws-fast): %v", err)
	}

	// 5. RoutesLocalCtx(/repo-fast/.git) must discover ws-fast immediately even with pending marker present!
	if !g.RoutesLocalCtx(ctx, "/repo-fast/.git") {
		t.Fatal("RoutesLocalCtx(/repo-fast/.git) = false after registration, want true")
	}
	if forcedCount.Load() != 1 || refreshCount.Load() != 1 {
		t.Fatalf("after ws-fast discovery: refresh=%d forced=%d, want 1/1", refreshCount.Load(), forcedCount.Load())
	}
	if !g.HasWorkspaces() {
		t.Fatal("expected HasWorkspaces() == true after ws-fast discovery")
	}

	// Verify kernel invalidation events were emitted for the pre-existing repoFastIno and its parent.
	eventsMu.Lock()
	var sawDirInvalid, sawEntryInvalid bool
	for _, ev := range events {
		if ev.Kind == inofs.EventDirChanged && ev.ParentIno == repoFastIno && ev.KernelInvalidate {
			sawDirInvalid = true
		}
		if ev.Kind == inofs.EventEntryChanged && ev.ParentIno == inofs.RootIno && ev.Name == "repo-fast" && ev.KernelInvalidate {
			sawEntryInvalid = true
		}
	}
	eventsMu.Unlock()
	if !sawDirInvalid || !sawEntryInvalid {
		t.Fatalf("missing kernel invalidation events on workspace bind: dirInvalid=%v entryInvalid=%v", sawDirInvalid, sawEntryInvalid)
	}

	// 6. Using the SAME pre-existing repoFastIno (WITHOUT re-looking up /repo-fast from root!),
	//    HEAD-tree lookups, ReadDir, ReadDirPage, and Create/Write/Flush must all route through ws-fast!
	readmeAttr, err := g.Lookup(ctx, repoFastIno, "README.md")
	if err != nil {
		t.Fatalf("Lookup(repoFastIno, README.md): %v", err)
	}
	if got := string(readAllAt(t, g, readmeAttr.Ino)); got != "Drive9 fixture\n" {
		t.Fatalf("README.md = %q, want %q", got, "Drive9 fixture\n")
	}
	docsAttr, err := g.Lookup(ctx, repoFastIno, "docs")
	if err != nil || docsAttr.Kind != inofs.KindDir {
		t.Fatalf("Lookup(repoFastIno, docs) = %+v, err=%v", docsAttr, err)
	}
	guideAttr, err := g.Lookup(ctx, docsAttr.Ino, "guide.md")
	if err != nil {
		t.Fatalf("Lookup(docs, guide.md): %v", err)
	}
	if got := string(readAllAt(t, g, guideAttr.Ino)); got != "guide\n" {
		t.Fatalf("docs/guide.md = %q, want %q", got, "guide\n")
	}
	treeAttr, err := g.Lookup(ctx, repoFastIno, "tree")
	if err != nil {
		t.Fatalf("Lookup(repoFastIno, tree): %v", err)
	}
	dir00Attr, err := g.Lookup(ctx, treeAttr.Ino, "dir00")
	if err != nil {
		t.Fatalf("Lookup(tree, dir00): %v", err)
	}
	file0Attr, err := g.Lookup(ctx, dir00Attr.Ino, "file0000.txt")
	if err != nil {
		t.Fatalf("Lookup(dir00, file0000.txt): %v", err)
	}
	if got := string(readAllAt(t, g, file0Attr.Ino)); got != "f0\n" {
		t.Fatalf("tree/dir00/file0000.txt = %q, want %q", got, "f0\n")
	}

	for _, file := range []struct {
		name string
		body string
	}{
		{name: "staged.txt", body: "staged-fast\n"},
		{name: "untracked.txt", body: "untracked-fast\n"},
	} {
		_, fh, err := g.Create(ctx, repoFastIno, file.name, 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("Create(repoFastIno, %s): %v", file.name, err)
		}
		if _, err := fh.WriteAt(ctx, 0, []byte(file.body)); err != nil {
			t.Fatalf("WriteAt(%s): %v", file.name, err)
		}
		if err := fh.Flush(ctx); err != nil {
			t.Fatalf("Flush(%s): %v", file.name, err)
		}
		if err := fh.Release(ctx); err != nil {
			t.Fatalf("Release(%s): %v", file.name, err)
		}
	}

	entries, err := g.ReadDir(ctx, repoFastIno)
	if err != nil {
		t.Fatalf("ReadDir(repoFastIno): %v", err)
	}
	entryNames := make(map[string]bool, len(entries))
	for _, e := range entries {
		entryNames[e.Name] = true
	}
	for _, want := range []string{"README.md", "docs", "tree", "staged.txt", "untracked.txt"} {
		if !entryNames[want] {
			t.Fatalf("ReadDir(repoFastIno) missing %q (got %v)", want, entryNames)
		}
	}
	// Verify staged.txt and untracked.txt landed in ws-fast overlay and NOT in Inner MemFS.
	ov := mock.overlaySnapshot("ws-fast")
	if string(ov["staged.txt"].Content) != "staged-fast\n" || string(ov["untracked.txt"].Content) != "untracked-fast\n" {
		t.Fatalf("ws-fast server overlay = %+v", ov)
	}
	if _, err := mem.Lookup(ctx, repoFastIno, "staged.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("staged.txt leaked into Inner MemFS: err=%v", err)
	}

	// 7. Immediately (< 100ms later, well inside DiscoveryWindow=2s) clone a SECOND
	//    workspace /repo-blobless and verify immediate discovery (forced_refresh >= 2).
	repoBloblessAttr, err := g.Mkdir(ctx, inofs.RootIno, "repo-blobless", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(repo-blobless): %v", err)
	}
	repoBloblessIno := repoBloblessAttr.Ino
	if err := gitcache.MarkWorkspacePending(ctx, localRoot, "/repo-blobless"); err != nil {
		t.Fatalf("MarkWorkspacePending(repo-blobless): %v", err)
	}
	if !g.RoutesLocalCtx(ctx, "/repo-blobless/.git") {
		t.Fatal("RoutesLocalCtx(/repo-blobless/.git) = false while pending")
	}
	// Still only 1 refresh before repo-blobless registers!
	if forcedCount.Load() != 1 || refreshCount.Load() != 1 {
		t.Fatalf("pending repo-blobless triggered premature refresh: refresh=%d forced=%d",
			refreshCount.Load(), forcedCount.Load())
	}

	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-blobless",
		RootPath:    "/repo-blobless",
		HeadCommit:  headSHA,
		Mode:        "fast-blobless",
	})
	mock.setTree("ws-blobless", headSHA, []client.GitTreeNode{
		{Path: "README.md", Kind: "file", Mode: "100644", ObjectSHA: readmeSHA, SizeBytes: int64(len("Drive9 blobless\n"))},
	})
	if err := gitcache.WriteBlob(ctx, localRoot, "ws-blobless", headSHA, readmeSHA, []byte("Drive9 blobless\n")); err != nil {
		t.Fatalf("WriteBlob(ws-blobless): %v", err)
	}
	if err := gitcache.MarkWorkspaceRegistered(ctx, localRoot, "ws-blobless"); err != nil {
		t.Fatalf("MarkWorkspaceRegistered(ws-blobless): %v", err)
	}

	// Discover immediately via Lookup(repoBloblessIno, "README.md") WITHOUT even calling
	// RoutesLocalCtx again (simulating Linux kernel EntryTTL=60s caching .git!).
	bloblessReadme, err := g.Lookup(ctx, repoBloblessIno, "README.md")
	if err != nil {
		t.Fatalf("Lookup(repoBloblessIno, README.md) immediately after registration: %v", err)
	}
	if got := string(readAllAt(t, g, bloblessReadme.Ino)); got != "Drive9 blobless\n" {
		t.Fatalf("repo-blobless README.md = %q, want %q", got, "Drive9 blobless\n")
	}
	if forcedCount.Load() < 2 {
		t.Fatalf("expected forced_refresh >= 2 after back-to-back clones, got forced=%d refresh=%d",
			forcedCount.Load(), refreshCount.Load())
	}

	// 8. Perform repeated non-git ops after armed: refresh count must stay bounded (no per-op refresh storm).
	refreshesBeforeBurst := refreshCount.Load()
	outsideDir, err := g.Mkdir(ctx, inofs.RootIno, "outside", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(outside): %v", err)
	}
	for i := range 30 {
		name := fmt.Sprintf("idle-%d.txt", i)
		attr, f, err := g.Create(ctx, outsideDir.Ino, name, 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("Create(%s): %v", name, err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("idle")); err != nil {
			t.Fatalf("WriteAt(%s): %v", name, err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("Release(%s): %v", name, err)
		}
		if _, err := g.Lookup(ctx, outsideDir.Ino, name); err != nil {
			t.Fatalf("Lookup(%s): %v", name, err)
		}
		_ = readAllAt(t, g, attr.Ino)
	}
	if _, err := g.ReadDir(ctx, outsideDir.Ino); err != nil {
		t.Fatalf("ReadDir(outside): %v", err)
	}
	if delta := refreshCount.Load() - refreshesBeforeBurst; delta != 0 {
		t.Fatalf("non-git burst on armed mount caused %d extra refreshes, want 0", delta)
	}
}

func TestFreshCacheRemountIndexDiscovery(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	const (
		headSHA   = "5555555555555555555555555555555555555555"
		readmeSHA = "6666666666666666666666666666666666666666"
	)
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: "ws-remount",
		RootPath:    "/armed/ws1",
		HeadCommit:  headSHA,
	})
	mock.setTree("ws-remount", headSHA, []client.GitTreeNode{
		{Path: "README.md", Kind: "file", Mode: "100644", ObjectSHA: readmeSHA, SizeBytes: 15},
	})

	// Fresh empty LocalRoot (no local armed/pending markers): Start() must arm
	// from the remote workspace index and discover /armed/ws1 immediately.
	freshLocalRoot := t.TempDir()
	if err := gitcache.WriteBlob(ctx, freshLocalRoot, "ws-remount", headSHA, readmeSHA, []byte("Drive9 fixture\n")); err != nil {
		t.Fatalf("WriteBlob: %v", err)
	}

	var refreshes atomic.Int32
	g, err := New(inofs.NewMemFS(), Config{
		Client:    client.New(srv.URL, ""),
		LocalRoot: freshLocalRoot,
		OnWorkspaceRefresh: func(bool) {
			refreshes.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	if !g.HasWorkspaces() || refreshes.Load() != 1 {
		t.Fatalf("fresh-cache remount: hasWorkspaces=%v refreshes=%d, want true/1", g.HasWorkspaces(), refreshes.Load())
	}
	armedAttr, err := g.Lookup(ctx, inofs.RootIno, "armed")
	if err != nil {
		t.Fatalf("Lookup(armed): %v", err)
	}
	ws1Attr, err := g.Lookup(ctx, armedAttr.Ino, "ws1")
	if err != nil {
		t.Fatalf("Lookup(ws1): %v", err)
	}
	readmeAttr, err := g.Lookup(ctx, ws1Attr.Ino, "README.md")
	if err != nil {
		t.Fatalf("Lookup(README.md): %v", err)
	}
	if got := string(readAllAt(t, g, readmeAttr.Ino)); got != "Drive9 fixture\n" {
		t.Fatalf("README.md = %q, want %q", got, "Drive9 fixture\n")
	}
}

func TestOnDemandTwoBackToBackClonesThenFirstRepoStatus(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	var refreshCount, forcedCount atomic.Int32
	g, err := New(mem, Config{
		Client:          client.New(srv.URL, ""),
		LocalRoot:       localRoot,
		DiscoveryWindow: 2 * time.Second,
		RescanInterval:  60 * time.Second,
		OnWorkspaceRefresh: func(forced bool) {
			refreshCount.Add(1)
			if forced {
				forcedCount.Add(1)
			}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	// Mirrors git-workspace-ondemand.t G1+G3:
	//   mkdir -p $MOUNT/armed
	//   drive9 git clone --fast $URL $MOUNT/armed/ws1
	//   drive9 git clone --fast $URL $MOUNT/armed/ws2
	//   git -C $MOUNT/armed/ws1 status
	armedAttr, err := g.Mkdir(ctx, inofs.RootIno, "armed", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(armed): %v", err)
	}

	const (
		headSHA   = "7777777777777777777777777777777777777777"
		readmeSHA = "8888888888888888888888888888888888888888"
	)

	// Clone ws1: pending -> Mkdir -> RoutesLocalCtx -> register -> MarkWorkspaceRegistered.
	ws1Attr, err := g.Mkdir(ctx, armedAttr.Ino, "ws1", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(ws1): %v", err)
	}
	if err := gitcache.MarkWorkspacePending(ctx, localRoot, "/armed/ws1"); err != nil {
		t.Fatalf("MarkWorkspacePending(ws1): %v", err)
	}
	if !g.RoutesLocalCtx(ctx, "/armed/ws1/.git") {
		t.Fatal("RoutesLocalCtx(/armed/ws1/.git) = false while pending")
	}
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws1", RootPath: "/armed/ws1", HeadCommit: headSHA})
	mock.setTree("ws1", headSHA, []client.GitTreeNode{
		{Path: "README.md", Kind: "file", Mode: "100644", ObjectSHA: readmeSHA, SizeBytes: 15},
	})
	if err := gitcache.WriteBlob(ctx, localRoot, "ws1", headSHA, readmeSHA, []byte("Drive9 fixture\n")); err != nil {
		t.Fatalf("WriteBlob(ws1): %v", err)
	}
	if err := gitcache.MarkWorkspaceRegistered(ctx, localRoot, "ws1"); err != nil {
		t.Fatalf("MarkWorkspaceRegistered(ws1): %v", err)
	}

	// Immediately clone ws2 (no ops on ws1 in between!):
	ws2Attr, err := g.Mkdir(ctx, armedAttr.Ino, "ws2", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(ws2): %v", err)
	}
	if err := gitcache.MarkWorkspacePending(ctx, localRoot, "/armed/ws2"); err != nil {
		t.Fatalf("MarkWorkspacePending(ws2): %v", err)
	}
	if !g.RoutesLocalCtx(ctx, "/armed/ws2/.git") {
		t.Fatal("RoutesLocalCtx(/armed/ws2/.git) = false while pending")
	}
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: "ws2", RootPath: "/armed/ws2", HeadCommit: headSHA})
	mock.setTree("ws2", headSHA, []client.GitTreeNode{
		{Path: "README.md", Kind: "file", Mode: "100644", ObjectSHA: readmeSHA, SizeBytes: 15},
	})
	if err := gitcache.WriteBlob(ctx, localRoot, "ws2", headSHA, readmeSHA, []byte("Drive9 fixture\n")); err != nil {
		t.Fatalf("WriteBlob(ws2): %v", err)
	}
	if err := gitcache.MarkWorkspaceRegistered(ctx, localRoot, "ws2"); err != nil {
		t.Fatalf("MarkWorkspaceRegistered(ws2): %v", err)
	}

	// Immediately run git status equivalent on ws1 (accesses ws1/.git and ws1/README.md).
	if !g.RoutesLocalCtx(ctx, "/armed/ws1/.git") {
		t.Fatal("RoutesLocalCtx(/armed/ws1/.git) = false after ws1+ws2 clones")
	}
	if _, err := g.Lookup(ctx, ws1Attr.Ino, "README.md"); err != nil {
		t.Fatalf("Lookup(ws1, README.md): %v", err)
	}
	if _, err := g.Lookup(ctx, ws2Attr.Ino, "README.md"); err != nil {
		t.Fatalf("Lookup(ws2, README.md): %v", err)
	}

	// Both clones must have triggered forced discovery (forced >= 2), with bounded total refreshes.
	if forcedCount.Load() < 2 {
		t.Fatalf("expected forced_refresh >= 2 after two --fast clones, got forced=%d refresh=%d",
			forcedCount.Load(), refreshCount.Load())
	}
	if refreshCount.Load() > 4 {
		t.Fatalf("refresh=%d unexpectedly high for two clones", refreshCount.Load())
	}
}

func TestWorkspaceParentDirMtimeAdvancesOnMutations(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	if _, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755); err != nil {
		t.Fatalf("mem.Mkdir(repo): %v", err)
	}

	const (
		wsID    = "ws-dir-mtime"
		headSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		fileSHA = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: wsID,
		RootPath:    "/repo",
		HeadCommit:  headSHA,
		CreatedAt:   time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	})
	mock.setTree(wsID, headSHA, []client.GitTreeNode{
		{Path: "src", Kind: "dir", Mode: "040000"},
		{Path: "src/main.go", Kind: "file", Mode: "100644", ObjectSHA: fileSHA, SizeBytes: 12},
	})

	g, err := New(mem, Config{
		Client:         client.New(srv.URL, ""),
		RescanInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	assertAttrAfter := func(label string, dirIno uint64, parentIno uint64, name string, prev time.Time) time.Time {
		t.Helper()
		ga, err := g.GetAttr(ctx, dirIno)
		if err != nil {
			t.Fatalf("%s GetAttr: %v", label, err)
		}
		if !ga.Mtime.After(prev) {
			t.Fatalf("%s GetAttr mtime did not advance: got %v <= prev %v", label, ga.Mtime, prev)
		}
		if !ga.Ctime.After(prev) {
			t.Fatalf("%s GetAttr ctime did not advance: got %v <= prev %v", label, ga.Ctime, prev)
		}
		la, err := g.Lookup(ctx, parentIno, name)
		if err != nil {
			t.Fatalf("%s Lookup: %v", label, err)
		}
		if !la.Mtime.Equal(ga.Mtime) {
			t.Fatalf("%s Lookup mtime %v != GetAttr mtime %v", label, la.Mtime, ga.Mtime)
		}
		entries, err := g.ReadDir(ctx, parentIno)
		if err != nil {
			t.Fatalf("%s ReadDir: %v", label, err)
		}
		found := false
		for _, e := range entries {
			if e.Name == name {
				found = true
				if e.Attr == nil || !e.Attr.Mtime.Equal(ga.Mtime) {
					t.Fatalf("%s ReadDir entry %q attr=%v, want mtime %v", label, name, e.Attr, ga.Mtime)
				}
			}
		}
		if !found {
			t.Fatalf("%s ReadDir missing %q", label, name)
		}
		return ga.Mtime
	}

	// 1. Overlay directory (reproduces git core.untrackedCache scenario in fast_worktree):
	//    mkdir agent-bench -> mkdir agent-bench/generated -> mkdir agent-bench/worktree.
	abAttr, err := g.Mkdir(ctx, repoAttr.Ino, "agent-bench", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(agent-bench): %v", err)
	}
	repoMtime := assertAttrAfter("root after Mkdir(agent-bench)", repoAttr.Ino, inofs.RootIno, "repo", repoAttr.Mtime)

	genAttr, err := g.Mkdir(ctx, abAttr.Ino, "generated", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(generated): %v", err)
	}
	abMtime := assertAttrAfter("agent-bench after Mkdir(generated)", abAttr.Ino, repoAttr.Ino, "agent-bench", abAttr.Mtime)

	// Even when the server timestamp on agent-bench is slightly ahead of local time,
	// Mkdir(worktree) must still strictly advance agent-bench's mtime.
	wtAttr, err := g.Mkdir(ctx, abAttr.Ino, "worktree", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(worktree): %v", err)
	}
	abMtime = assertAttrAfter("agent-bench after Mkdir(worktree)", abAttr.Ino, repoAttr.Ino, "agent-bench", abMtime)

	// Create file inside worktree advances worktree's mtime.
	_, f, err := g.Create(ctx, wtAttr.Ino, "unstaged.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create(unstaged.txt): %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("hello")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	wtMtime := assertAttrAfter("worktree after Create(unstaged.txt)", wtAttr.Ino, abAttr.Ino, "worktree", wtAttr.Mtime)

	// Symlink + Rename + Unlink + Rmdir all advance parent dir mtimes.
	if _, err := g.Symlink(ctx, wtAttr.Ino, "link.txt", "unstaged.txt"); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	wtMtime = assertAttrAfter("worktree after Symlink", wtAttr.Ino, abAttr.Ino, "worktree", wtMtime)

	if err := g.Rename(ctx, wtAttr.Ino, "link.txt", genAttr.Ino, "moved-link.txt", 0); err != nil {
		t.Fatalf("Rename across dirs: %v", err)
	}
	_ = assertAttrAfter("worktree after Rename src", wtAttr.Ino, abAttr.Ino, "worktree", wtMtime)
	genMtime := assertAttrAfter("generated after Rename dst", genAttr.Ino, abAttr.Ino, "generated", genAttr.Mtime)

	if err := g.Unlink(ctx, genAttr.Ino, "moved-link.txt"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	_ = assertAttrAfter("generated after Unlink", genAttr.Ino, abAttr.Ino, "generated", genMtime)

	if err := g.Rmdir(ctx, abAttr.Ino, "generated"); err != nil {
		t.Fatalf("Rmdir(generated): %v", err)
	}
	_ = assertAttrAfter("agent-bench after Rmdir(generated)", abAttr.Ino, repoAttr.Ino, "agent-bench", abMtime)

	// Explicit SetAttr(Mtime) backwards on overlay dir is respected, and a later child mutation advances above it.
	past := time.Date(2020, 5, 1, 0, 0, 0, 0, time.UTC)
	sa, err := g.SetAttr(ctx, abAttr.Ino, inofs.SetAttrRequest{Mtime: &past})
	if err != nil {
		t.Fatalf("SetAttr(Mtime): %v", err)
	}
	if !sa.Mtime.Equal(past) {
		t.Fatalf("SetAttr(Mtime) = %v, want %v", sa.Mtime, past)
	}
	if _, err := g.Mkdir(ctx, abAttr.Ino, "after-utime", 0o755); err != nil {
		t.Fatalf("Mkdir(after-utime): %v", err)
	}
	_ = assertAttrAfter("agent-bench after utime+Mkdir", abAttr.Ino, repoAttr.Ino, "agent-bench", past)

	// 2. Clean HEAD-tree directory ("src") also advances mtime on child Create.
	srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src")
	if err != nil {
		t.Fatalf("Lookup(src): %v", err)
	}
	_, sf, err := g.Create(ctx, srcAttr.Ino, "extra.go", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create(src/extra.go): %v", err)
	}
	_ = sf.Release(ctx)
	srcMtime := assertAttrAfter("HEAD-tree src after Create", srcAttr.Ino, repoAttr.Ino, "src", srcAttr.Mtime)

	// 3. Remote overlay refresh adding an entry advances the affected parent directory's mtime.
	mock.mu.Lock()
	if mock.overlays[wsID] == nil {
		mock.overlays[wsID] = make(map[string]client.GitOverlayEntry)
	}
	mock.overlays[wsID]["src/remote_added.go"] = client.GitOverlayEntry{
		Path:      "src/remote_added.go",
		Op:        "upsert",
		Kind:      "file",
		Mode:      "100644",
		Content:   []byte("package main\n"),
		SizeBytes: 13,
		UpdatedAt: time.Now().UTC(),
	}
	mock.mu.Unlock()
	g.Reload(ctx)
	_ = assertAttrAfter("HEAD-tree src after remote overlay add", srcAttr.Ino, repoAttr.Ino, "src", srcMtime)

	// 4. Leading-whitespace directory (" src") preserves its exact parent key and
	//    does not bump the unrelated sibling directory ("src").
	spacedAttr, err := g.Mkdir(ctx, repoAttr.Ino, " src", 0o755)
	if err != nil {
		t.Fatalf("Mkdir(\" src\"): %v", err)
	}
	repoMtime = assertAttrAfter("root after Mkdir(\" src\")", repoAttr.Ino, inofs.RootIno, "repo", repoMtime)
	srcBeforeSpaced, err := g.GetAttr(ctx, srcAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr(src) before spaced mutation: %v", err)
	}
	_, spf, err := g.Create(ctx, spacedAttr.Ino, "new.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create(\" src/new.txt\"): %v", err)
	}
	_ = spf.Release(ctx)
	spacedMtime := assertAttrAfter("leading-space dir after Create", spacedAttr.Ino, repoAttr.Ino, " src", spacedAttr.Mtime)
	if err := g.Unlink(ctx, spacedAttr.Ino, "new.txt"); err != nil {
		t.Fatalf("Unlink(\" src/new.txt\"): %v", err)
	}
	_ = assertAttrAfter("leading-space dir after Unlink", spacedAttr.Ino, repoAttr.Ino, " src", spacedMtime)
	srcAfterSpaced, err := g.GetAttr(ctx, srcAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr(src) after spaced mutation: %v", err)
	}
	if !srcAfterSpaced.Mtime.Equal(srcBeforeSpaced.Mtime) {
		t.Fatalf("unrelated \"src\" mtime changed from %v to %v after mutating \" src\"", srcBeforeSpaced.Mtime, srcAfterSpaced.Mtime)
	}

	// 5. Explicit SetAttr(Mtime) on an Inner-backed workspace root clears the
	//    dirMtimes[""] override so SetAttr, GetAttr, Lookup, and ReadDir all agree,
	//    while SetAttr(Mode) without Mtime and failed SetAttr preserve the bumped timestamp.
	mode := uint32(0o750)
	modeAttr, err := g.SetAttr(ctx, repoAttr.Ino, inofs.SetAttrRequest{Mode: &mode})
	if err != nil {
		t.Fatalf("SetAttr(root, Mode): %v", err)
	}
	if !modeAttr.Mtime.Equal(repoMtime) {
		t.Fatalf("SetAttr(root, Mode) mtime = %v, want bumped %v", modeAttr.Mtime, repoMtime)
	}
	rootPast := time.Date(2019, 4, 1, 0, 0, 0, 0, time.UTC)
	badSize := int64(1)
	if _, err := g.SetAttr(ctx, repoAttr.Ino, inofs.SetAttrRequest{Size: &badSize, Mtime: &rootPast}); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("SetAttr(root, Size+Mtime) err = %v, want ErrIsDir", err)
	}
	if ga, err := g.GetAttr(ctx, repoAttr.Ino); err != nil || !ga.Mtime.Equal(repoMtime) {
		t.Fatalf("GetAttr(root) after failed SetAttr = %v err=%v, want bumped %v", ga.Mtime, err, repoMtime)
	}
	rootSA, err := g.SetAttr(ctx, repoAttr.Ino, inofs.SetAttrRequest{Mtime: &rootPast})
	if err != nil {
		t.Fatalf("SetAttr(root, Mtime): %v", err)
	}
	if !rootSA.Mtime.Equal(rootPast) {
		t.Fatalf("SetAttr(root, Mtime) = %v, want %v", rootSA.Mtime, rootPast)
	}
	rootGA, err := g.GetAttr(ctx, repoAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr(root) after SetAttr: %v", err)
	}
	if !rootGA.Mtime.Equal(rootPast) {
		t.Fatalf("GetAttr(root) mtime = %v, want %v", rootGA.Mtime, rootPast)
	}
	rootLA, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo) after SetAttr: %v", err)
	}
	if !rootLA.Mtime.Equal(rootPast) {
		t.Fatalf("Lookup(repo) mtime = %v, want %v", rootLA.Mtime, rootPast)
	}
	rootEntries, err := g.ReadDir(ctx, inofs.RootIno)
	if err != nil {
		t.Fatalf("ReadDir(/) after SetAttr: %v", err)
	}
	foundRoot := false
	for _, e := range rootEntries {
		if e.Name == "repo" {
			foundRoot = true
			if e.Attr == nil || !e.Attr.Mtime.Equal(rootPast) {
				t.Fatalf("ReadDir(/) repo attr=%v, want mtime %v", e.Attr, rootPast)
			}
		}
	}
	if !foundRoot {
		t.Fatalf("ReadDir(/) missing repo")
	}
	// A subsequent child mutation on the root strictly advances past rootPast.
	if _, err := g.Mkdir(ctx, repoAttr.Ino, "after-root-utime", 0o755); err != nil {
		t.Fatalf("Mkdir(after-root-utime): %v", err)
	}
	_ = assertAttrAfter("root after utime+Mkdir", repoAttr.Ino, inofs.RootIno, "repo", rootPast)
}

func TestRmdirDeletedWorkspaceRootRefreshesLocalSignal(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	mem := inofs.NewMemFS()
	localRoot := t.TempDir()

	if _, err := mem.Mkdir(ctx, inofs.RootIno, "linked", 0o755); err != nil {
		t.Fatalf("mem.Mkdir(linked): %v", err)
	}

	const wsID = "ws-linked-rm"
	mock.addWorkspace(client.GitWorkspace{
		WorkspaceID: wsID,
		RootPath:    "/linked",
		HeadCommit:  "cccccccccccccccccccccccccccccccccccccccc",
	})

	g, err := New(mem, Config{
		Client:         client.New(srv.URL, ""),
		LocalRoot:      localRoot,
		RescanInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	if _, err := g.Lookup(ctx, inofs.RootIno, "linked"); err != nil {
		t.Fatalf("Lookup(linked): %v", err)
	}
	// While workspace is active, removing its root returns ErrBusy.
	if err := g.Rmdir(ctx, inofs.RootIno, "linked"); !errors.Is(err, inofs.ErrBusy) {
		t.Fatalf("Rmdir active workspace root = %v, want ErrBusy", err)
	}

	// Simulate `drive9 git worktree remove --fast`: delete workspace on server and
	// advance the local arm signal before os.Remove(target).
	mock.mu.Lock()
	mock.workspaces = nil
	mock.mu.Unlock()
	if err := gitcache.MarkWorkspaceDeleted(ctx, localRoot, wsID); err != nil {
		t.Fatalf("MarkWorkspaceDeleted: %v", err)
	}

	if err := g.Rmdir(ctx, inofs.RootIno, "linked"); err != nil {
		t.Fatalf("Rmdir deleted workspace root = %v, want nil", err)
	}
	if _, err := mem.Lookup(ctx, inofs.RootIno, "linked"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("mem.Lookup(linked) after Rmdir = %v, want ErrNotFound", err)
	}
}
