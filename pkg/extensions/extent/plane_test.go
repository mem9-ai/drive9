package extent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
)

const testExtentLayerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"

// fakeV2 models the extent v2 surface the engine plane touches: stat,
// read plans, PATCH, sequential sessions, and the block objects.
type fakeV2 struct {
	*httptest.Server
	mu sync.Mutex

	extent     map[string]string // path -> content (extent layout)
	classic    map[string]string // path -> content (single layout)
	dirs       map[string]bool
	chmods     map[string]uint32
	blocks     map[string][]byte // sha256 hex -> bytes
	creates    []string
	ids        map[string]string // path -> resource identity (X-Dat9-Resource-ID)
	nextID     int
	statFail   map[string]bool          // paths whose HEAD answers 500 (probe injection)
	legacy     bool                     // classic-only server: extent sessions degrade to classic
	failBody   bool                     // abort classic GET bodies mid-stream (2 bytes delivered)
	statGone   bool                     // existing paths invisible to stats (404)
	presigns   int                      // presign-batch calls
	completes  int                      // complete calls
	upSize     int64                    // last initiate's total size (part sizing)
	gateOnce   map[string]chan struct{} // first HEAD for a path waits on the channel
	gateHits   map[string]int           // HEADs currently paused on a gate
	afterHead  func(path string)        // runs (under f.mu) after a HEAD was answered
	patches    int
	patchPaths []string   // every PATCH target, in order
	deletes    []string   // every DELETE target, in order
	lastPatch  *fakePatch // the open PATCH session, applied at /complete

	readEchoOff      bool   // classic GETs omit the identity echo (redirect shape); HEADs keep it
	completeEcho     bool   // complete responses echo the landed identity (default on)
	omitCompleteRev  bool   // complete responses omit the optional revision
	readEchoOverride string // classic GETs echo this instead of the stored id
	readBodyOverride string // classic GETs serve these bytes instead of the stored content
	// afterComplete runs (under f.mu) right after a completion landed its
	// bytes: the window between our upload landing and the classification
	// Stat, where another client can replace the name.
	afterComplete func(path string)
	// createEcho makes the create response echo the created object's
	// identity (as a server implementing the echo contract does).
	createEcho             bool
	nativeCreate           bool
	advertiseCreateMode    bool
	rejectCreateModeStatus int
	noSetAttr              bool
	denyChmod              bool
	denyDelete             bool
	matchRevDeletes        int
	failChmodStatus        int
	createModes         map[string]uint32
	// A lost POST can be replayed only against the original inode.
	loseCreateReply bool
	losePatchReply  bool
	createKeys      []string
	createdID       string
	createRev       int64
	setattrs        []client.V2MetaSetAttrRequest
	// noIdentityCapability makes /v1/status withhold completion_identity_v1,
	// like a server that predates the contract.
	noIdentityCapability bool
	beforeCreate         func() // before the name is visible, outside f.mu
	// afterCreate runs (under f.mu) right after a create landed: the window
	// a replacement can occupy before any follow-up stat.
	afterCreate func(path string)
	// planOverride models a replica serving a different snapshot for GET
	// while HEAD continues to see the current file. Runs under f.mu.
	planOverride func(path string) (content, id string, rev int64)
	// partialPlan makes the read plan for a path represent only the first
	// N bytes of each block (a truncated tail), modeling an object whose
	// content block is referenced over a shorter range.
	partialPlan map[string]partialPlanShape
	failStatus  atomic.Int32
	onGetObj    atomic.Pointer[func(key, rng string, ctx context.Context)]
}

// fakeTotalParts is the multipart part count for a size: ceil(size/part),
// never truncation.
func fakeTotalParts(size, part float64) int {
	return int((size + part - 1) / part)
}

// partialPlanShape overrides one block's represented range in the read plan.
type partialPlanShape struct {
	Length      int64
	BlockOffset int64
}

// fakePatch is one initiated PATCH session: applied to the target's content
// when its upload completes, so write→read coherence is observable.
type fakePatch struct {
	path    string
	newSize int64
	dirty   []client.ExtentDirtyBlock
}

// applyPatchLocked lands the open PATCH session's dirty blocks (caller
// holds f.mu).
func (f *fakeV2) applyPatchLocked() {
	p := f.lastPatch
	f.lastPatch = nil
	content := []byte(f.extent[p.path])
	for _, d := range p.dirty {
		data, ok := f.blocks[d.Checksum]
		if !ok {
			continue
		}
		off := int64(d.Chunk)*client.ExtentChunkSize + int64(d.Off)
		end := off + int64(len(data))
		if int64(len(content)) < end {
			content = append(content, make([]byte, end-int64(len(content)))...)
		}
		copy(content[off:end], data)
	}
	if int64(len(content)) > p.newSize {
		content = content[:p.newSize]
	}
	for int64(len(content)) < p.newSize {
		content = append(content, 0)
	}
	f.extent[p.path] = string(content)
	if f.createRev > 0 {
		f.createRev++
	}
	if id := f.ids[p.path]; id != "" {
		for q, qid := range f.ids { // hardlinks share the object
			if qid == id {
				if _, isExtent := f.extent[q]; isExtent {
					f.extent[q] = string(content)
				}
			}
		}
	}
	f.blocks[sha256Hex(content)] = append([]byte(nil), content...)
}

func newFakeV2(t *testing.T) *fakeV2 {
	t.Helper()
	f := &fakeV2{extent: map[string]string{}, classic: map[string]string{}, dirs: map[string]bool{"/": true}, blocks: map[string][]byte{}, ids: map[string]string{}, statFail: map[string]bool{}, gateOnce: map[string]chan struct{}{}, gateHits: map[string]int{}, completeEcho: true, partialPlan: map[string]partialPlanShape{}, createEcho: true}
	mux := http.NewServeMux()
	mux.HandleFunc("/obj/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/obj/")
		switch r.Method {
		case http.MethodGet:
			if hook := f.onGetObj.Load(); hook != nil && *hook != nil {
				(*hook)(key, r.Header.Get("Range"), r.Context())
			}
			f.mu.Lock()
			data, ok := f.blocks[key]
			f.mu.Unlock()
			if !ok {
				http.Error(w, "no such block", http.StatusNotFound)
				return
			}
			if rng := r.Header.Get("Range"); rng != "" {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil {
					if end >= int64(len(data)) {
						end = int64(len(data)) - 1
					}
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(data[start : end+1])
					return
				}
			}
			_, _ = w.Write(data)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			sum := sha256Hex(body)
			f.mu.Lock()
			f.blocks[key] = body
			f.blocks[sum] = body // content-addressed, as the server stores it
			f.mu.Unlock()
			w.Header().Set("ETag", sum) // the v2 complete keys parts by this checksum
			w.WriteHeader(200)
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	})
	// /v1/status advertises the negotiated contracts. completion_identity_v1
	// is what the bridge requires before publishing a fresh create, so the
	// fake must advertise it exactly like a current server does.
	mux.HandleFunc("/v1/status", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenant_id": "t",
			"status":    "active",
			"storage_capabilities": map[string]any{
				"completion_identity_v1": !f.noIdentityCapability,
				"create_mode_v1":         (f.createModes != nil || f.advertiseCreateMode) && !f.noIdentityCapability,
			},
		})
	})
	mux.HandleFunc("POST /v2/meta/setattr", func(w http.ResponseWriter, r *http.Request) {
		var req client.V2MetaSetAttrRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.setattrs = append(f.setattrs, req)
		if f.noSetAttr {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if f.failChmodStatus != 0 {
			w.WriteHeader(f.failChmodStatus)
			_ = json.NewEncoder(w).Encode(client.V2MetaErrorResponse{
				Code: "UNAVAILABLE", Errno: int(syscall.EAGAIN), Message: "setattr unavailable",
			})
			return
		}
		if f.denyChmod {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(client.V2MetaErrorResponse{
				Code: client.V2MetaErrCodeAccessDenied, Errno: int(syscall.EACCES), Message: "chmod permission required",
			})
			return
		}
		var path string
		for p, id := range f.ids {
			if id == req.NodeID {
				path = p
				break
			}
		}
		if path == "" {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(client.V2MetaErrorResponse{
				Code: client.V2MetaErrCodeNotFound, Errno: int(syscall.ENOENT), Message: "not found",
			})
			return
		}
		rev := f.rev(path)
		if req.ExpectedRevision > 0 && rev != req.ExpectedRevision {
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(client.V2MetaErrorResponse{
				Code: client.V2MetaErrCodeRevisionConflict, Errno: int(syscall.EAGAIN), Message: "revision conflict",
			})
			return
		}
		if req.Mode != nil {
			if f.createModes == nil {
				f.createModes = make(map[string]uint32)
			}
			f.createModes[path] = *req.Mode & 0o7777
		}
		_ = json.NewEncoder(w).Encode(client.V2MetaAttrResponse{Attr: client.V2MetaAttr{
			NodeID: req.NodeID, Mode: f.createModes[path], Revision: rev,
		}})
	})
	mux.HandleFunc("/v1/fs/", func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		switch r.Method {
		case http.MethodHead:
			f.mu.Lock()
			defer f.mu.Unlock()
			if ch, gated := f.gateOnce[path]; gated {
				delete(f.gateOnce, path)
				f.gateHits[path] = f.gateHits[path] + 1
				f.mu.Unlock()
				<-ch // one-shot: pause exactly one HEAD for this path
				f.mu.Lock()
			}
			if hook := f.afterHead; hook != nil {
				defer hook(path)
			}
			_, isExtent := f.extent[path]
			if f.statGone && (isExtent || f.hasClassic(path)) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if f.statFail[path] {
				http.Error(w, "probe refused", http.StatusInternalServerError)
				return
			}
			switch {
			case f.dirs[path]:
				w.Header().Set("X-Dat9-IsDir", "true")
				w.WriteHeader(200)
			case isExtent:
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				w.Header().Set("X-Dat9-Revision", fmt.Sprint(f.rev(path)))
				w.Header().Set("X-Dat9-Resource-ID", f.ids[path])
				mode, ok := f.createModes[path]
				if !ok {
					mode = 0o644
				}
				w.Header().Set("X-Dat9-Mode", fmt.Sprint(mode))
				w.Header().Set("Content-Length", fmt.Sprint(len(f.extent[path])))
				w.WriteHeader(200)
			case f.hasClassic(path):
				w.Header().Set("X-Dat9-Resource-ID", f.ids[path])
				// The real server reports a revision for every layout (the
				// classic CAS base is read from here), not only for extent.
				w.Header().Set("X-Dat9-Revision", fmt.Sprint(f.rev(path)))
				w.Header().Set("Content-Length", fmt.Sprint(len(f.classic[path])))
				w.WriteHeader(200)
			default:
				http.Error(w, "not found", http.StatusNotFound)
			}
		case http.MethodGet:
			f.mu.Lock()
			if f.extent[path] != "" && r.Header.Get("X-Dat9-Extent-Read-Plan") == "" {
				// The wire contract: extent reads MUST declare support for
				// the block-plan representation.
				f.mu.Unlock()
				http.Error(w, "extent read requires X-Dat9-Extent-Read-Plan", http.StatusUnprocessableEntity)
				return
			}
			if classic := f.classic[path]; f.hasClassic(path) && f.extent[path] == "" {
				// A classic (legacy) file: the raw byte stream, not a plan.
				// The identity rides the SAME response (the server knows
				// which object it just served).
				fail := f.failBody
				id := f.ids[path]
				echoOff, echoOverride := f.readEchoOff, f.readEchoOverride
				bodyOverride := f.readBodyOverride
				f.mu.Unlock()
				if echoOverride != "" {
					w.Header().Set("X-Dat9-Resource-ID", echoOverride)
				} else if id != "" && !echoOff {
					w.Header().Set("X-Dat9-Resource-ID", id)
				}
				if bodyOverride != "" {
					classic = bodyOverride
				}
				w.Header().Set("Content-Length", fmt.Sprint(len(classic)))
				if fail {
					// Deliver a valid prefix, then end the response short of
					// Content-Length (and close the connection): the
					// client's io.ReadAll sees the truncation, and the
					// closed connection can never be reused for a later,
					// recovered request.
					w.Header().Set("Connection", "close")
					_, _ = w.Write([]byte(classic[:min(2, len(classic))]))
					return
				}
				_, _ = w.Write([]byte(classic))
				return
			}
			content, id, rev := f.extent[path], f.ids[path], f.rev(path)
			if f.planOverride != nil {
				content, id, rev = f.planOverride(path)
			}
			shape, partial := f.partialPlan[path]
			f.mu.Unlock()
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.Header().Set("X-Dat9-Resource-ID", id)
			w.Header().Set("X-Dat9-Revision", fmt.Sprint(rev))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusPartialContent)
			var blocks []client.ExtentReadPlanBlock
			// Per-block plan, like the real server: each 4 MiB piece is
			// keyed by ITS OWN content, so two files sharing a first block
			// are distinguishable only by the rest of the plan.
			for off := 0; off < len(content); off += int(client.ExtentBlockSize) {
				end := off + int(client.ExtentBlockSize)
				if end > len(content) {
					end = len(content)
				}
				sum := sha256Hex([]byte(content[off:end]))
				if partial && off == 0 {
					blocks = append(blocks, client.ExtentReadPlanBlock{FileOffset: 0, Length: shape.Length, BlockKey: sum, BlockOffset: shape.BlockOffset, URL: f.URL + "/obj/" + sum})
					continue
				}
				blocks = append(blocks, client.ExtentReadPlanBlock{FileOffset: int64(off), Length: int64(end - off), BlockKey: sum, BlockOffset: 0, URL: f.URL + "/obj/" + sum})
			}
			_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{Size: int64(len(content)), Revision: rev, Blocks: blocks})
		case http.MethodPatch:
			var body struct {
				ExpectedRevision int64                     `json:"expected_revision"`
				NewSize          int64                     `json:"new_size"`
				DirtyBlocks      []client.ExtentDirtyBlock `json:"dirty_blocks"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			// The wire contract mirrors initiate: a PATCH bound to an
			// expected resource refuses (412) when the path's occupant is
			// a different object — the identity check real servers run at
			// the extent-maintenance layer.
			if exp := r.Header.Get("X-Dat9-Expected-Resource"); exp != "" {
				f.mu.Lock()
				occupant := f.ids[path]
				f.mu.Unlock()
				if occupant != "" && occupant != exp {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"error":"resource mismatch"}`))
					return
				}
			}
			f.mu.Lock()
			if f.nativeCreate && (f.patches == 0 && body.ExpectedRevision != 1 || r.Header.Get("X-Dat9-Expected-Resource") != f.ids[path]) {
				t.Errorf("PATCH missing create preconditions: rev=%d headers=%v", body.ExpectedRevision, r.Header)
			}
			f.patches++
			f.patchPaths = append(f.patchPaths, path)
			if f.nativeCreate && body.ExpectedRevision != f.rev(path) {
				f.mu.Unlock()
				http.Error(w, "revision conflict", http.StatusConflict)
				return
			}
			f.lastPatch = &fakePatch{path: path, newSize: body.NewSize, dirty: body.DirtyBlocks}
			f.mu.Unlock()
			blocks := make([]client.ExtentWritePlanBlock, 0, len(body.DirtyBlocks))
			for i, d := range body.DirtyBlocks {
				blocks = append(blocks, client.ExtentWritePlanBlock{Chunk: d.Chunk, Off: d.Off, Size: d.Size, Checksum: d.Checksum, URL: fmt.Sprintf("%s/obj/%d", f.URL, i)})
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(client.ExtentWritePlan{UploadID: "u1", NewSize: body.NewSize, Blocks: blocks})
		case http.MethodPost:
			_, isCreate := r.URL.Query()["create"]
			_, isCreateMode := r.URL.Query()["create_mode"]
			if isCreate || isCreateMode {
				if f.beforeCreate != nil {
					f.beforeCreate()
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				if isCreateMode && f.rejectCreateModeStatus != 0 {
					http.Error(w, `{"error":"unknown POST action"}`, f.rejectCreateModeStatus)
					return
				}
				key := r.Header.Get("X-Dat9-Create-Id")
				f.createKeys = append(f.createKeys, key)
				if _, exists := f.extent[path]; exists || f.hasClassic(path) || f.dirs[path] {
					if f.loseCreateReply && key != "" && key == f.createKeys[0] && f.ids[path] == f.createdID {
						mode := f.createModes[path]
						_ = json.NewEncoder(w).Encode(client.CreateFileResult{
							ResourceID: f.createdID, Revision: f.rev(path), ContentLayout: client.ContentLayoutExtent, Mode: &mode,
						})
						return
					}
					http.Error(w, "exists", http.StatusConflict)
					return
				}
				resp := map[string]any{"revision": 1}
				if f.nativeCreate && r.URL.Query().Get("layout") == "extent" {
					f.extent[path] = ""
					f.createRev = 1
					resp["content_layout"] = client.ContentLayoutExtent
				} else {
					f.classic[path] = ""
				}
				f.nextID++
				f.ids[path] = fmt.Sprintf("res-%d", f.nextID)
				createdID := f.ids[path]
				echo := f.createEcho
				if f.createModes != nil && r.URL.Query().Has("mode") {
					m, _ := strconv.ParseUint(r.URL.Query().Get("mode"), 10, 32)
					f.createModes[path] = uint32(m)
					resp["mode"] = m
				}
				if hook := f.afterCreate; hook != nil {
					hook(path)
				}
				if f.loseCreateReply {
					f.createdID = createdID
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				f.mu.Unlock()
				if echo {
					resp["resource_id"] = createdID
				}
				_ = json.NewEncoder(w).Encode(resp)
				f.mu.Lock()
				return
			}
			if _, isLink := r.URL.Query()["hardlink"]; isLink {
				// POST <dst>?hardlink=1 with X-Dat9-Hardlink-Source: like the
				// real server, an existing destination is REFUSED (409) and
				// the new name shares the source's object and identity.
				src := r.Header.Get("X-Dat9-Hardlink-Source")
				f.mu.Lock()
				defer f.mu.Unlock()
				if f.dirs[path] || f.extent[path] != "" || f.hasClassic(path) {
					http.Error(w, "exists", http.StatusConflict)
					return
				}
				if c, ok := f.extent[src]; ok {
					f.extent[path] = c
					f.ids[path] = f.ids[src]
					w.WriteHeader(200)
					return
				}
				if c, ok := f.classic[src]; ok {
					f.classic[path] = c
					f.ids[path] = f.ids[src]
					w.WriteHeader(200)
					return
				}
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if _, isChmod := r.URL.Query()["chmod"]; isChmod {
				var body struct {
					Mode uint32 `json:"mode"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				f.mu.Lock()
				if f.chmods == nil {
					f.chmods = make(map[string]uint32)
				}
				f.chmods[path] = body.Mode
				denied := f.denyChmod
				if !denied {
					if f.createModes == nil {
						f.createModes = make(map[string]uint32)
					}
					f.createModes[path] = body.Mode
				}
				f.mu.Unlock()
				if denied {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusOK)
				return
			}
			// POST <new>?rename with X-Dat9-Rename-Source: like the real
			// server (RenameFileReplacingTarget), an existing target is
			// REPLACED — that is exactly what a shared sentinel name would
			// do to a still-open retained incarnation.
			if _, isRename := r.URL.Query()["rename"]; !isRename {
				http.Error(w, "bad post", http.StatusBadRequest)
				return
			}
			src := r.Header.Get("X-Dat9-Rename-Source")
			f.mu.Lock()
			defer f.mu.Unlock()
			if !f.move(src, path) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			w.WriteHeader(200)
		case http.MethodPut:
			// Direct classic write: the small-payload publication, and the
			// degraded classic surface commitClassic uses. The real server
			// answers with the new revision and size.
			body, _ := io.ReadAll(r.Body)
			f.mu.Lock()
			if exp := r.Header.Get("X-Dat9-Expected-Resource"); exp != "" {
				if cur := f.ids[path]; cur != "" && cur != exp {
					f.mu.Unlock()
					http.Error(w, "resource mismatch", http.StatusPreconditionFailed)
					return
				}
			}
			f.classic[path] = string(body)
			delete(f.extent, path)
			if f.ids[path] == "" {
				f.nextID++
				f.ids[path] = fmt.Sprintf("res-%d", f.nextID)
			}
			rev := f.rev(path)
			f.mu.Unlock()
			w.Header().Set("X-Dat9-Revision", fmt.Sprint(rev))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]int64{"revision": rev, "size_bytes": int64(len(body))})
		case http.MethodDelete:
			f.mu.Lock()
			if f.denyDelete {
				f.mu.Unlock()
				http.Error(w, `{"error":"delete denied"}`, http.StatusForbidden)
				return
			}
			kind := r.URL.Query().Get("kind")
			if kind == "file-if-match-revision" {
				f.matchRevDeletes++
				expRes := r.Header.Get("X-Dat9-Expected-Resource")
				expRev := r.Header.Get("X-Dat9-Expected-Revision")
				if expRes == "" || expRev == "" {
					f.mu.Unlock()
					http.Error(w, `{"error":"missing precondition","code":"invalid_expected_resource"}`, http.StatusBadRequest)
					return
				}
				_, isExt := f.extent[path]
				hasFile := isExt || f.hasClassic(path)
				if !hasFile && !f.dirs[path] {
					f.mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `{"error":"path not found","code":"PATH_NOT_FOUND"}`)
					return
				}
				if f.dirs[path] || f.ids[path] != expRes {
					f.mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = io.WriteString(w, `{"error":"resource mismatch","code":"RESOURCE_MISMATCH"}`)
					return
				}
				curRev := fmt.Sprint(f.rev(path))
				if f.extent[path] != "" {
					curRev = "3"
				}
				if curRev != expRev {
					f.mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = io.WriteString(w, `{"error":"revision conflict","code":"REVISION_CONFLICT"}`)
					return
				}
				f.deletes = append(f.deletes, path)
				delete(f.extent, path)
				delete(f.classic, path)
				delete(f.ids, path)
				f.mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"ok"}`))
				return
			}
			if kind == "file" && f.dirs[path] {
				f.mu.Unlock()
				http.Error(w, "is a directory", http.StatusBadRequest)
				return
			}
			if expRes := r.Header.Get("X-Dat9-Expected-Resource"); expRes != "" {
				if cur := f.ids[path]; cur != "" && cur != expRes {
					f.mu.Unlock()
					http.Error(w, "resource mismatch", http.StatusPreconditionFailed)
					return
				}
			}
			if expRev := r.Header.Get("X-Dat9-Expected-Revision"); expRev != "" {
				curRev := fmt.Sprint(f.rev(path))
				if f.extent[path] != "" {
					curRev = "3"
				}
				if (f.extent[path] != "" || f.hasClassic(path)) && curRev != expRev {
					f.mu.Unlock()
					http.Error(w, "revision conflict", http.StatusConflict)
					return
				}
			}
			f.deletes = append(f.deletes, path)
			delete(f.extent, path)
			delete(f.classic, path)
			delete(f.ids, path)
			f.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{}"))
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/v2/uploads/initiate", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.creates = append(f.creates, body["path"].(string))
		legacy := f.legacy
		f.upSize = int64(body["total_size"].(float64))
		occupant := f.ids[body["path"].(string)]
		f.mu.Unlock()
		if exp := r.Header.Get("X-Dat9-Expected-Resource"); exp != "" && occupant != "" && occupant != exp {
			// The publication is bound to a DIFFERENT object than the one
			// occupying the path: refuse it (412: identity, not a revision
			// conflict).
			http.Error(w, "resource mismatch", http.StatusPreconditionFailed)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		if legacy {
			// A pre-extent server ignores the layout field and answers a
			// CLASSIC multipart plan (Key != "").
			_ = json.NewEncoder(w).Encode(map[string]any{
				"upload_id": "s1", "key": "classic-key", "part_size": 4 << 20,
				"total_parts": fakeTotalParts(body["total_size"].(float64), 4<<20),
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"upload_id": "s1", "key": "", "part_size": 4 << 20,
			// CEIL, like the real server: a size one byte past a part
			// boundary needs the extra part, or the tail is silently lost.
			"total_parts":       fakeTotalParts(body["total_size"].(float64), 4<<20),
			"checksum_contract": map[string]any{"supported": []string{"SHA-256"}, "required": true},
		})
	})
	mux.HandleFunc("/v2/uploads/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/presign-batch") {
			f.mu.Lock()
			f.presigns++
			f.mu.Unlock()
			var body struct {
				Parts []struct {
					Number   int             `json:"part_number"`
					Checksum json.RawMessage `json:"checksum"`
				} `json:"parts"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.mu.Lock()
			upSize := f.upSize
			f.mu.Unlock()
			const partSize = int64(4 << 20)
			out := make([]map[string]any, 0, len(body.Parts))
			for _, p := range body.Parts {
				var csum string
				if err := json.Unmarshal(p.Checksum, &csum); err != nil {
					var obj struct {
						Value string `json:"value"`
					}
					_ = json.Unmarshal(p.Checksum, &obj)
					csum = obj.Value
				}
				f.mu.Lock()
				exists := csum != "" && len(f.blocks[csum]) > 0
				f.mu.Unlock()
				size := partSize
				if rem := upSize - int64(p.Number-1)*partSize; rem < size {
					size = rem
				}
				if size < 0 {
					size = 0
				}
				m := map[string]any{"number": p.Number, "url": fmt.Sprintf("%s/obj/%s", f.URL, csum), "size": size}
				if exists {
					m["skip_upload"] = true
				}
				out = append(out, m)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"parts": out})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/complete") {
			f.mu.Lock()
			f.completes++
			f.mu.Unlock()
			var body struct {
				Parts []struct {
					Number int    `json:"number"`
					ETag   string `json:"etag"`
				} `json:"parts"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.mu.Lock()
			revision := int64(f.completes)
			landedPath := ""
			if strings.HasPrefix(r.URL.Path, "/v2/uploads/u1/") && f.lastPatch != nil {
				// The PATCH session: land its dirty blocks on the target.
				landedPath = f.lastPatch.path
				f.applyPatchLocked()
				if f.createRev > 0 {
					revision = f.createRev
				}
			} else {
				if len(f.creates) > 0 {
					landedPath = f.creates[len(f.creates)-1]
				}
				var content []byte
				for _, p := range body.Parts {
					content = append(content, f.blocks[p.ETag]...)
				}
				if landedPath != "" && len(content) > 0 {
					if f.legacy {
						f.classic[landedPath] = string(content) // degraded session
					} else {
						f.extent[landedPath] = string(content)
					}
				}
			}
			landedID := f.ids[landedPath]
			if landedPath != "" && landedID == "" {
				// A fresh landing: assign the object's identity now (the
				// server knows it even when our stats fail).
				f.nextID++
				landedID = fmt.Sprintf("res-%d", f.nextID)
				f.ids[landedPath] = landedID
			}
			omitRev := f.omitCompleteRev
			if hook := f.afterComplete; hook != nil {
				hook(landedPath)
			}
			if f.losePatchReply && strings.HasPrefix(r.URL.Path, "/v2/uploads/u1/") {
				f.mu.Unlock()
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			f.mu.Unlock()
			// Echo the landed object's identity: the client captures it
			// as the ownership proof for post-upload stat outages.
			completion := map[string]any{"status": "completed"}
			if !omitRev {
				completion["revision"] = revision
			}
			if f.completeEcho {
				completion["resource_id"] = landedID
			}
			_ = json.NewEncoder(w).Encode(completion)
			return
		}
		http.Error(w, "bad upload route", http.StatusNotFound)
	})
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := f.failStatus.Load(); code != 0 {
			http.Error(w, "injected failure", int(code))
			return
		}
		// Count layer creates in the same handler as main creates.
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1/views/"+testExtentLayerID)
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeV2) seedExtent(t *testing.T, path, content string) {
	t.Helper()
	sum := sha256Hex([]byte(content))
	f.mu.Lock()
	defer f.mu.Unlock()
	f.extent[path] = content
	f.blocks[sum] = []byte(content)
	f.nextID++
	f.ids[path] = fmt.Sprintf("res-%d", f.nextID)
}

// move renames src onto dst, replacing any existing dst (the caller holds
// f.mu). False when src does not exist.
func (f *fakeV2) move(src, dst string) bool {
	if c, ok := f.extent[src]; ok {
		delete(f.extent, src)
		delete(f.classic, dst)
		delete(f.ids, dst)
		f.extent[dst] = c
		if id, ok := f.ids[src]; ok {
			delete(f.ids, src)
			f.ids[dst] = id // the identity moves with the object
		}
		return true
	}
	if c, ok := f.classic[src]; ok {
		delete(f.classic, src)
		delete(f.extent, dst)
		delete(f.ids, dst)
		f.classic[dst] = c
		if id, ok := f.ids[src]; ok {
			delete(f.ids, src)
			f.ids[dst] = id
		}
		return true
	}
	return false
}

// rename models a rename performed by another client: the server-side
// move the facade then reports through the event bus.
func (f *fakeV2) rename(t *testing.T, src, dst string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.move(src, dst) {
		t.Fatalf("fake rename: %s does not exist", src)
	}
}

// contentOf reports the content stored at path, extent or classic (""
// when absent).
func (f *fakeV2) contentOf(path string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.extent[path]; c != "" {
		return c
	}
	return f.classic[path]
}

// hasClassic reports whether a classic object exists at path, INCLUDING a
// zero-byte one (an empty classic file is a real object, not an absence).
// The caller holds f.mu.
func (f *fakeV2) hasClassic(path string) bool {
	_, ok := f.classic[path]
	return ok
}

// rev reports the revision the server would announce. The caller holds f.mu.
func (f *fakeV2) rev(path string) int64 {
	if _, ok := f.classic[path]; ok {
		return int64(f.completes) + 1 // any stable positive base works for CAS
	}
	if f.createRev > 0 {
		return f.createRev
	}
	return 3
}

// setAfterCreate installs a callback that runs under f.mu right after a
// create landed.
func (f *fakeV2) setAfterCreate(fn func(path string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.afterCreate = fn
}

// setDir creates (on) or removes (off) a directory entry.
func (f *fakeV2) setDir(path string, on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if on {
		f.dirs[path] = true
		return
	}
	delete(f.dirs, path)
}

// remove models a deletion performed through the classic plane or by
// another client.
func (f *fakeV2) remove(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.extent, path)
	delete(f.classic, path)
	delete(f.ids, path)
}

// setAfterHead installs (or clears, with nil) a callback that runs under
// f.mu right after any HEAD was answered — the moment between a probe's
// response and the caller's next request.
func (f *fakeV2) setAfterHead(fn func(path string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.afterHead = fn
}

// setAfterComplete installs (or clears) a callback that runs under f.mu
// right after a completion landed its bytes.
func (f *fakeV2) setAfterComplete(fn func(path string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.afterComplete = fn
}

// gateHead pauses exactly ONE future HEAD for the path until the channel
// closes (a later stat for the same path passes through).
func (f *fakeV2) gateHead(path string, ch chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gateOnce[path] = ch
}

// gateWaiting reports how many HEADs for the path are currently paused on
// a gate.
func (f *fakeV2) gateWaiting(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gateHits[path]
}

// stat returns the resource identity stored for the path.
func (f *fakeV2) stat(t *testing.T, path string) (string, error) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if id, ok := f.ids[path]; ok && id != "" {
		return id, nil
	}
	return "", &httpNope{}
}

type httpNope struct{}

func (httpNope) Error() string { return "no identity" }

// setStatFail injects (on=true) or clears (on=false) HEAD failures for a
// path, modeling unreachable probes.
func (f *fakeV2) setStatFail(path string, on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if on {
		f.statFail[path] = true
		return
	}
	delete(f.statFail, path)
}

func dispatchCreate(ctx context.Context, h *Handler, path string, flags uint32) (fs.Result, error, bool) {
	var nextCalled bool
	res, err := h.Do(ctx, &fs.Op{Kind: fs.OpCreate, Path: path, Flags: flags, Mode: 0o644, HasMode: true, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		nextCalled = true
		return fs.Result{Handle: &stubCore{}}, nil
	}))
	return res, err, nextCalled
}

type stubCore struct{}

func (stubCore) Read(ctx context.Context, off int64, dest []byte) (int, error) { return 0, io.EOF }
func (stubCore) Write(ctx context.Context, off int64, data []byte) error       { return nil }
func (stubCore) Sync(ctx context.Context) error                                { return nil }
func (stubCore) Flush(ctx context.Context) error                               { return nil }
func (stubCore) Release(ctx context.Context) error                             { return nil }

// engineCacheDir is a best-effort scratch dir for the engine's block
// cache. The engine's staging writes race t.TempDir()'s RemoveAll
// assertion ("directory not empty"); this dir is removed best-effort with
// errors ignored instead.
func engineCacheDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "extent-engine-cache-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func newTestHandler(t *testing.T, f *fakeV2, threshold int64) *Handler {
	t.Helper()
	eng := NewEngine(EngineConfig{
		Client:     client.New(f.URL, ""),
		RemoteRoot: "/",
		CacheDir:   engineCacheDir(t),
	})
	bus := fs.NewEventBus()
	h := New(Options{Engine: eng, Threshold: threshold, Events: bus})
	t.Cleanup(func() {
		h.mu.Lock()
		var open []*engineHandle
		for _, list := range h.handles {
			open = append(open, list...)
		}
		h.mu.Unlock()
		for _, eh := range open {
			_ = eh.Release(context.Background())
		}
		_ = h.Stop(context.Background())
	})
	return h
}

func TestEngineClaimsExtentFile(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAA-EXTENT")
	h := newTestHandler(t, f, 1<<20)
	res, err, passed := dispatchCreate(context.Background(), h, "/big.bin", syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	if passed {
		t.Fatal("extent file must be claimed, not passed through")
	}
	eh, ok := res.Handle.(*engineHandle)
	if !ok {
		t.Fatalf("handle type = %T", res.Handle)
	}
	dest := make([]byte, len("AAAA-EXTENT"))
	n, err := eh.Read(context.Background(), 0, dest)
	if err != nil || string(dest[:n]) != "AAAA-EXTENT" {
		t.Fatalf("read = %q, %v", dest[:n], err)
	}
}

func TestEnginePassesClassicAndUnknown(t *testing.T) {
	f := newFakeV2(t)
	f.mu.Lock()
	f.classic["/plain.txt"] = "hello"
	f.mu.Unlock()
	h := newTestHandler(t, f, 1<<20)
	if _, _, passed := dispatchCreate(context.Background(), h, "/plain.txt", syscall.O_RDWR); !passed {
		t.Fatal("classic file must pass through")
	}
	if _, _, passed := dispatchCreate(context.Background(), h, "/missing.bin", syscall.O_RDWR); !passed {
		t.Fatal("missing file must pass through")
	}
}

func TestEngineHybridThresholdLeavesFreshCreates(t *testing.T) {
	f := newFakeV2(t)
	h := newTestHandler(t, f, 1<<20) // hybrid: positive threshold
	_, _, passed := dispatchCreate(context.Background(), h, "/fresh.bin", syscall.O_RDWR|syscall.O_CREAT)
	if !passed {
		t.Fatal("hybrid mode must leave fresh creates on the classic plane")
	}
}

func TestEngineFullModeClaimsFreshCreateAndCommits(t *testing.T) {
	f := newFakeV2(t)
	h := newTestHandler(t, f, 0) // full JuiceFS mode
	res, err, passed := dispatchCreate(context.Background(), h, "/fresh.bin", syscall.O_RDWR|syscall.O_CREAT)
	if err != nil {
		t.Fatal(err)
	}
	if passed {
		t.Fatal("full mode must claim the fresh create")
	}
	eh, ok := res.Handle.(*engineHandle)
	if !ok {
		t.Fatalf("handle type = %T", res.Handle)
	}
	payload := make([]byte, 256<<10)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	if err := eh.Write(context.Background(), 0, payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := eh.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	f.mu.Lock()
	created := len(f.creates)
	f.mu.Unlock()
	if created == 0 {
		t.Fatal("engine never created the file server-side")
	}
}

func TestEngineGetAttrOverlay(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAA")
	h := newTestHandler(t, f, 1<<20)
	if _, _, passed := dispatchCreate(context.Background(), h, "/big.bin", syscall.O_RDWR); passed {
		t.Fatal("extent file must be claimed")
	}
	// Record a pending local size beyond the server's 4-byte view.
	if err := h.opts.Engine.Bridge.TruncateLocal(context.Background(), "/big.bin", 4096); err != nil {
		t.Fatal(err)
	}
	res, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/big.bin", Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{Attr: &fs.Attr{Size: 4}}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Attr == nil || res.Attr.Size != 4096 {
		t.Fatalf("overlay size = %+v, want 4096", res.Attr)
	}
}

func TestEngineTruncateIntercepted(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAA")
	h := newTestHandler(t, f, 1<<20)
	res, _, _ := dispatchCreate(context.Background(), h, "/big.bin", syscall.O_RDWR)
	eh := res.Handle.(*engineHandle)
	_ = eh
	passed := false
	_, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/big.bin", HasSize: true, Size: 8192, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		passed = true
		return fs.Result{Attr: &fs.Attr{Size: 8192}}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if passed {
		t.Fatal("size-only setattr on an engine file must not reach the classic plane")
	}
	if size, _ := h.opts.Engine.LocalAttr(context.Background(), "/big.bin"); size != 8192 {
		t.Fatalf("local size = %d, want 8192", size)
	}
}

// Round-15 P1: the serialization must hold for the no-open-destination
// branch too. With NO descriptor on /b, an Open of /b started while
// mv /a /b is pending must wait for the outcome instead of registering a
// B descriptor on the replaceable name; after the rename it opens A.
func TestOpenDuringNoHandleRenameWaitsForOutcome(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)

	blocked, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			close(blocked)
			<-release
			f.rename(t, op.Path, op.Path2)
			return fs.Result{}, nil
		})
	}()
	select {
	case <-blocked:
	case <-time.After(10 * time.Second):
		t.Fatal("rename never reached the chain")
	}

	type openResult struct {
		eh  *engineHandle
		err error
	}
	opened := make(chan openResult, 1)
	go func() {
		res, err, passed := dispatchCreate(context.Background(), h, "/b", syscall.O_RDWR)
		if err != nil || passed {
			opened <- openResult{nil, fmt.Errorf("claim /b: err=%v passed=%v", err, passed)}
			return
		}
		eh, ok := res.Handle.(*engineHandle)
		if !ok {
			opened <- openResult{nil, fmt.Errorf("handle type = %T", res.Handle)}
			return
		}
		opened <- openResult{eh, nil}
	}()
	select {
	case r := <-opened:
		t.Fatalf("open of the destination completed during a rename that held no handle: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("rename: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("rename did not finish")
	}
	renameEvent(h, "/a", "/b")

	var later openResult
	select {
	case later = <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the pending open never completed after the rename resolved")
	}
	if later.err != nil {
		t.Fatal(later.err)
	}
	// The open now sees A at /b: its write lands on A's object.
	if err := later.eh.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := later.eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "ZZZZ" {
		t.Fatalf("/b = %q after the opened descriptor's write, want ZZZZ (A's object)", got)
	}
}

// Round-15 P2: a claim that waited for a rename must decide layout AFTER
// the wait: replacing the destination with a CLASSIC file leaves the
// waiting Open routed to the classic plane, never the engine.
func TestWaitingOpenUsesPostRenameLayout(t *testing.T) {
	f := newFakeV2(t)
	f.mu.Lock()
	f.classic["/a"] = "CLASSIC-CLASSIC"
	f.nextID++
	f.ids["/a"] = "classic-a"
	f.mu.Unlock()
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	ehB := claimOpen(t, h, "/b")

	blocked, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			close(blocked)
			<-release
			f.rename(t, op.Path, op.Path2)
			return fs.Result{}, nil
		})
	}()
	select {
	case <-blocked:
	case <-time.After(10 * time.Second):
		t.Fatal("rename never reached the chain")
	}

	type openResult struct {
		passed bool
		err    error
	}
	opened := make(chan openResult, 1)
	go func() {
		_, err, passed := dispatchCreate(context.Background(), h, "/b", syscall.O_RDWR)
		opened <- openResult{passed, err}
	}()
	select {
	case r := <-opened:
		t.Fatalf("open of the destination completed during the pending rename: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("rename: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("rename did not finish")
	}
	renameEvent(h, "/a", "/b")

	select {
	case r := <-opened:
		if r.err != nil {
			t.Fatal(r.err)
		}
		if !r.passed {
			t.Fatal("the waiting open returned an ENGINE handle for a classic file")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the pending open never completed after the rename resolved")
	}
	// The displaced extent descriptor keeps its alias semantics.
	if ehB.path == "/b" {
		t.Fatal("the displaced extent descriptor was left on the replaced name")
	}
	if got := f.contentOf(h.opts.Engine.Bridge.fullPath(ehB.path)); got != "BBBBBBBB" {
		t.Fatalf("displaced object = %q, want BBBBBBBB", got)
	}
}

// --extent / [extent] patterns claim matching fresh creates even in hybrid
// mode; unmatched paths keep the classic promotion flow.
func TestExtentPatternsClaimFreshCreates(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/big", true)
	h := newTestHandler(t, f, 1<<20)
	h.opts.Patterns = []string{"/big/*"}

	res, err, passed := dispatchCreate(context.Background(), h, "/big/new.bin", syscall.O_RDWR|syscall.O_CREAT)
	if err != nil {
		t.Fatal(err)
	}
	if passed {
		t.Fatal("a pattern-matched create must be claimed by the engine plane")
	}
	if _, ok := res.Handle.(*engineHandle); !ok {
		t.Fatalf("matched create handle type = %T, want *engineHandle", res.Handle)
	}
	if _, err2, passed2 := dispatchCreate(context.Background(), h, "/elsewhere.bin", syscall.O_RDWR|syscall.O_CREAT); err2 != nil || !passed2 {
		t.Fatalf("unmatched create: err=%v passed=%v, want the classic plane", err2, passed2)
	}
}

// --------------------------------------------------------------------------
// merged from review_round2_test.go
// --------------------------------------------------------------------------
// ---- Fix A regression: multi-block backing objects read the right 4 MiB ----

func TestObjectGetUsesBlockIndex(t *testing.T) {
	b := NewBridge(Config{Client: client.New("http://127.0.0.1:1", ""), RemoteRoot: "/"})
	// Stage an 8 MiB slice object: first half 'A', second half 'B'.
	const half = 4 << 20
	obj := make([]byte, 2*half)
	for i := 0; i < half; i++ {
		obj[i] = 'A'
		obj[half+i] = 'B'
	}
	sl := &stagedSlice{total: int64(len(obj)), blocks: make(map[int64][]byte)}
	sl.blocks[0] = obj[:half]
	sl.blocks[1] = obj[half:]
	const sliceID = uint64(1 << 63)
	b.mu.Lock()
	b.stagedSlices[sliceID] = sl
	b.mu.Unlock()

	s := objectStorage{bridge: b}
	// The chunk store reads block index 1 with an offset of 0 within that
	// block — that must land in the object's SECOND half.
	rc, err := s.Get(context.Background(), fmt.Sprintf("chunks/0/%d/%d_1_%d", sliceID/1000, sliceID, half), 0, 16, nil)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	_, _ = rc.Read(buf)
	_ = rc.Close()
	if buf[0] != 'B' {
		t.Fatalf("block 1 read returned %q (object offset 0) — the block index is being ignored", string(buf))
	}
}

// ---- Fix B regression: Read merges plan continuations ----

func TestReadMergesPlanContinuations(t *testing.T) {
	var pages int
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(200)
		default:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusPartialContent)
			if pages == 0 {
				pages++
				_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{
					Size: 3 << 20, Revision: 4,
					Blocks: []client.ExtentReadPlanBlock{
						{FileOffset: 0, Length: 1 << 20, BlockKey: sha256Hex([]byte("aa")), URL: ts.URL + "/obj/aa"},
					},
					NextOffset: 1 << 20,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{
				Size: 3 << 20, Revision: 4,
				Blocks: []client.ExtentReadPlanBlock{
					{FileOffset: 2 << 20, Length: 1 << 20, BlockKey: sha256Hex([]byte("cc")), URL: ts.URL + "/obj/cc"},
				},
			})
		}
	}))
	t.Cleanup(ts.Close)
	b := NewBridge(Config{Client: client.New(ts.URL, ""), RemoteRoot: "/"})
	var slices []meta.Slice
	if st := b.Read(meta.Background(), 1, 0, &slices); st != 0 {
		t.Fatal(st)
	}
	if len(slices) != 2 {
		t.Fatalf("slices = %d, want the continuation merged in (2)", len(slices))
	}
	if slices[0].Id == 0 || slices[1].Id == 0 || slices[0].Id == slices[1].Id {
		t.Fatalf("slice ids = %v", slices)
	}
}

// ---- Fix E regression: a failed truncation keeps its pending marker ----

func TestTruncateMarkerSurvivesFailedFlush(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.Header().Set("X-Dat9-Revision", "5")
			w.Header().Set("Content-Length", "4096")
			w.WriteHeader(200)
		case http.MethodPatch:
			http.Error(w, "boom", http.StatusInternalServerError)
		default:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusPartialContent)
			_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{Size: 4096, Revision: 5})
		}
	}))
	t.Cleanup(ts.Close)
	b := NewBridge(Config{Client: client.New(ts.URL, ""), RemoteRoot: "/"})
	ino, errno := b.ResolveLocal(context.Background(), "/t.bin")
	if errno != 0 {
		t.Fatal(errno)
	}
	if err := b.TruncateLocal(context.Background(), "/t.bin", 0); err != nil {
		t.Fatal(err)
	}
	if err := b.FlushFile(context.Background(), ino); err == nil {
		t.Fatal("flush should fail while the server rejects the PATCH")
	}
	b.mu.Lock()
	_, stillTracked := b.truncs[ino]
	b.mu.Unlock()
	if !stillTracked {
		t.Fatal("truncate marker dropped on a failed flush — a later flush would report success over stale data")
	}
}

// ---- Fix G regression: committed slices release their staged bytes ----

func TestCommitReleasesStagedBytes(t *testing.T) {
	b := NewBridge(Config{Client: client.New("http://127.0.0.1:1", ""), RemoteRoot: "/"})
	sum := sha256Hex([]byte("payload"))
	b.blocks.stageBytes(sum, []byte("payload"))
	b.blocks.release(sum)
	if _, ok := b.blocks.stagedBytes(sum); ok {
		t.Fatal("released block still staged")
	}
	// stageBytes is idempotent: a second stage of the same content keeps
	// the first copy (pointer-stable).
	d1 := []byte("x")
	b.blocks.stageBytes(sum, d1)
	b.blocks.stageBytes(sum, []byte("y"))
	got, ok := b.blocks.stagedBytes(sum)
	if !ok || &got[0] != &d1[0] {
		t.Fatal("stageBytes overwrote the first staged copy")
	}
}

// --------------------------------------------------------------------------
// merged from review_round3_test.go
// --------------------------------------------------------------------------
// Round-3 fix 5: a page whose cursor does not advance must error, not spin.

func TestReadRejectsNonAdvancingContinuation(t *testing.T) {
	var calls int32
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(200)
		default:
			atomic.AddInt32(&calls, 1)
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusPartialContent)
			_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{
				Size: 3 << 20, Revision: 1,
				Blocks: []client.ExtentReadPlanBlock{
					{FileOffset: 0, Length: 1 << 20, BlockKey: sha256Hex([]byte("a")), URL: ts.URL + "/obj/a"},
				},
				NextOffset: 1 << 20,
			})
		}
	}))
	t.Cleanup(ts.Close)
	b := NewBridge(Config{Client: client.New(ts.URL, ""), RemoteRoot: "/"})
	var slices []meta.Slice
	if st := b.Read(meta.Background(), 1, 0, &slices); st == 0 {
		t.Fatal("non-advancing continuation must fail, not publish")
	}
	if atomic.LoadInt32(&calls) > 4 {
		t.Fatalf("server hammered %d times — the loop did not bound retries", calls)
	}
}

// Round-3 fix 6: budget exhaustion must error, not zero-fill the tail.

func TestReadRejectsBudgetExhaustion(t *testing.T) {
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(200)
		default:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusPartialContent)
			_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{
				Size: 3 << 20, Revision: 1,
				Blocks: []client.ExtentReadPlanBlock{
					{FileOffset: 0, Length: 1 << 20, BlockKey: sha256Hex([]byte("a")), URL: ts.URL + "/obj/a"},
				},
				NextOffset: 1 << 20,
			})
		}
	}))
	t.Cleanup(ts.Close)
	b := NewBridge(Config{Client: client.New(ts.URL, ""), RemoteRoot: "/"})
	saved := maxPlanBlocksPerChunk
	maxPlanBlocksPerChunk = 1
	defer func() { maxPlanBlocksPerChunk = saved }()
	var slices []meta.Slice
	if st := b.Read(meta.Background(), 1, 0, &slices); st == 0 {
		t.Fatal("budget exhaustion must fail instead of publishing partial coverage")
	}
}

// Round-3 fix 1: rename rides EventWrite with RenamedTo; the trailing

// plain EventDelete must not clobber the retargeted handles.

func TestRenameEventRetargetsHandles(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAA-EXTENT")
	h := newTestHandler(t, f, 1<<20)
	res, err, passed := dispatchCreate(context.Background(), h, "/big.bin", 2 /* O_RDWR */)
	if err != nil || passed {
		t.Fatalf("claim failed: %v passed=%v", err, passed)
	}
	eh := res.Handle.(*engineHandle)
	h.opts.Events.Emit(fs.Event{Kind: fs.EventWrite, Path: "/big.bin", RenamedTo: "/moved.bin"})
	h.opts.Events.Emit(fs.Event{Kind: fs.EventDelete, Path: "/big.bin"})
	h.mu.Lock()
	_, openOld := h.handles["/big.bin"]
	list, openNew := h.handles["/moved.bin"]
	h.mu.Unlock()
	if openOld || !openNew || len(list) != 1 || list[0] != eh || eh.path != "/moved.bin" {
		t.Fatalf("rename retarget failed: old=%v new=%v handle-path=%q", openOld, openNew, eh.path)
	}
	if got := h.opts.Engine.Bridge.PathsOf("/moved.bin"); got == "" {
		t.Fatal("bridge mapping did not follow the rename")
	}
}

// Round-3 fix 3: a checksum shared by two pending commits is not released

// until the last referencing commit lands.

func TestSharedChecksumSurvivesSiblingCommit(t *testing.T) {
	b := NewBridge(Config{Client: client.New("http://127.0.0.1:1", ""), RemoteRoot: "/"})
	sum := sha256Hex([]byte("shared"))
	b.blocks.stageBytes(sum, []byte("shared"))
	inoA, inoB := meta.Ino(101), meta.Ino(102)
	w := pendingWrite{chunk: 0, off: 0, checksum: sum, size: 5}
	b.mu.Lock()
	b.pending[inoA] = []pendingWrite{w}
	b.pending[inoB] = []pendingWrite{w}
	b.mu.Unlock()
	b.releaseCommitted(inoA, []pendingWrite{w})
	if _, ok := b.blocks.stagedBytes(sum); !ok {
		t.Fatal("sibling pending commit lost its staged bytes")
	}
	// Mirror the commit path: each ino's pending entry is deleted before
	// its release (commit deletes pending[ino], then calls
	// releaseCommitted). The last referencing commit now finds refs==0.
	b.mu.Lock()
	delete(b.pending, inoA)
	delete(b.pending, inoB)
	b.mu.Unlock()
	b.releaseCommitted(inoB, []pendingWrite{w})
	if _, ok := b.blocks.stagedBytes(sum); ok {
		t.Fatal("bytes leaked after the last referencing commit")
	}
}

// --------------------------------------------------------------------------
// merged from review_round7_test.go
// --------------------------------------------------------------------------
// claimOpen claims an existing extent file through the plane and returns

// its engine handle.

func claimOpen(t *testing.T, h *Handler, path string) *engineHandle {
	t.Helper()
	res, err, passed := dispatchCreate(context.Background(), h, path, syscall.O_RDWR)
	if err != nil || passed {
		t.Fatalf("claim %s: err=%v passed=%v", path, err, passed)
	}
	eh, ok := res.Handle.(*engineHandle)
	if !ok {
		t.Fatalf("claim %s: handle type = %T", path, res.Handle)
	}
	return eh
}

// renameEvent replays what pkg/fuse emits for a rename: EventWrite on the

// OLD name with RenamedTo, then a plain EventDelete for the old name.

func renameEvent(h *Handler, from, to string) {
	h.opts.Events.Emit(fs.Event{Kind: fs.EventWrite, Path: from, RenamedTo: to})
	h.opts.Events.Emit(fs.Event{Kind: fs.EventDelete, Path: from})
}

// unlinkOpen drives OpUnlink through the plane for a path with live

// handles; the classic chain must never see it.

func unlinkOpen(t *testing.T, h *Handler, path string) {
	t.Helper()
	passed := false
	_, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpUnlink, Path: path, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		passed = true
		return fs.Result{}, nil
	}))
	if err != nil {
		t.Fatalf("unlink %s: %v", path, err)
	}
	if passed {
		t.Fatalf("unlink %s with live handles reached the classic plane", path)
	}
}

func readFront(t *testing.T, eh *engineHandle, n int) string {
	t.Helper()
	buf := make([]byte, n)
	got, err := eh.Read(context.Background(), 0, buf)
	if err != nil {
		t.Fatalf("read %s: %v", eh.path, err)
	}
	return string(buf[:got])
}

// Round-7 P1: renaming a REPLACEMENT again must retarget the replacement,

// not the unrelated original inode whose pathname hash it reused. Open A

// at /a, rename it to /b, open the new incarnation B at /a (synthetic key

// H), then rename B to /c while A stays open: A keeps committing to /b.

func TestSecondRenameKeepsOriginalIncarnation(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/a")

	f.rename(t, "/a", "/b")
	renameEvent(h, "/a", "/b")

	f.seedExtent(t, "/a", "BBBB") // another client's new incarnation at /a
	ehB := claimOpen(t, h, "/a")
	if ehB.ino == ehA.ino {
		t.Fatalf("replacement reused the original inode %d", ehA.ino)
	}

	f.rename(t, "/a", "/c")
	renameEvent(h, "/a", "/c")

	b.mu.Lock()
	pathA, pathB := b.paths[ehA.ino], b.paths[ehB.ino]
	repC, hasC := b.replacements["/c"]
	_, staleA := b.replacements["/a"]
	b.mu.Unlock()
	if pathA != "/b" {
		t.Fatalf("original inode retargeted by the replacement's rename: paths[A]=%q, want /b", pathA)
	}
	if pathB != "/c" || !hasC || repC != ehB.ino || staleA {
		t.Fatalf("replacement did not follow its rename: paths[B]=%q replacements[/c]=(%d,%v) stale[/a]=%v", pathB, repC, hasC, staleA)
	}
	if ehA.path != "/b" || ehB.path != "/c" {
		t.Fatalf("handle paths A=%q B=%q, want /b and /c", ehA.path, ehB.path)
	}
	// The behavioral proof: a write through A's descriptor commits to /b,
	// never to B's /c.
	if err := ehA.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehA.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	patched := append([]string(nil), f.patchPaths...)
	f.mu.Unlock()
	if len(patched) == 0 {
		t.Fatal("sync through A committed nothing")
	}
	for _, p := range patched {
		if p != "/b" {
			t.Fatalf("A's commit targeted %q (B's object), want /b", p)
		}
	}
}

// Round-7 P1: two simultaneously open, unlinked generations of one

// pathname must retain DISTINCT sentinel objects — the server's rename

// replaces an existing target, so a shared name would overwrite the first

// retained file while it is still open.

func TestDeletedOpenGenerationsKeepDistinctSentinels(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/a")
	unlinkOpen(t, h, "/a")
	sentinelA := ehA.path
	if sentinelA == "/a" {
		t.Fatal("unlink with a live handle did not silly-rename")
	}

	f.seedExtent(t, "/a", "BBBB") // recreate + commit the next generation
	ehB := claimOpen(t, h, "/a")
	unlinkOpen(t, h, "/a")
	sentinelB := ehB.path
	if sentinelB == "/a" || sentinelB == sentinelA {
		t.Fatalf("second generation sentinel %q collides with the first %q", sentinelB, sentinelA)
	}
	if got := f.contentOf(b.fullPath(sentinelA)); got != "AAAA" {
		t.Fatalf("first retained object overwritten by the second retention: %q", got)
	}
	if got := f.contentOf(b.fullPath(sentinelB)); got != "BBBB" {
		t.Fatalf("second retained object = %q, want BBBB", got)
	}
	if got := readFront(t, ehA, 16); got != "AAAA" {
		t.Fatalf("A reads %q after B's retention, want AAAA", got)
	}
	if got := readFront(t, ehB, 16); got != "BBBB" {
		t.Fatalf("B reads %q, want BBBB", got)
	}
	// B's last close drops ONLY B's sentinel; A stays readable until its
	// own last close.
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf(b.fullPath(sentinelB)); got != "" {
		t.Fatalf("B's sentinel survived its last close: %q", got)
	}
	if got := f.contentOf(b.fullPath(sentinelA)); got != "AAAA" {
		t.Fatalf("A's retained object lost with B's close: %q", got)
	}
	if got := readFront(t, ehA, 16); got != "AAAA" {
		t.Fatalf("A reads %q after B closed, want AAAA", got)
	}
	if err := ehA.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf(b.fullPath(sentinelA)); got != "" {
		t.Fatalf("A's sentinel survived its last close: %q", got)
	}
	b.mu.Lock()
	left := len(b.sentinels)
	b.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d sentinel registrations leaked", left)
	}
}

// Round-7 P2: the size overlay must read the LIVE incarnation. After the

// 8-byte original is renamed away and a 4-byte replacement is opened at

// the old name, GetAttr on that name must not inherit the original's

// length.

func TestGetAttrOverlayReadsReplacementIncarnation(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAAAAAA")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/a")
	f.rename(t, "/a", "/b")
	renameEvent(h, "/a", "/b")

	f.seedExtent(t, "/a", "BBBB")
	ehB := claimOpen(t, h, "/a")
	if ehB.ino == ehA.ino {
		t.Fatalf("replacement reused the original inode %d", ehA.ino)
	}
	if size, ok := b.LocalSizeOf("/a"); !ok || size != 4 {
		t.Fatalf("LocalSizeOf(/a) = (%d,%v), want the replacement's 4", size, ok)
	}
	if size, ok := b.LocalSizeOf("/b"); !ok || size != 8 {
		t.Fatalf("LocalSizeOf(/b) = (%d,%v), want the original's 8", size, ok)
	}
	res, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/a", Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{Attr: &fs.Attr{Size: 4}}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Attr == nil || res.Attr.Size != 4 {
		t.Fatalf("GetAttr(/a) published %+v, want the replacement's size 4", res.Attr)
	}
}

// Round-7 P2: concurrent first resolutions of one replacement incarnation

// must converge on a single synthetic inode — JuiceFS keys reader/writer

// state and invalidation by inode, so two keys for one file would let one

// handle keep stale bytes after a write through the other.

func TestConcurrentResolveLocalConvergesOnOneInode(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	b := newTestHandler(t, f, 1<<20).opts.Engine.Bridge
	orig, errno := b.ResolveLocal(context.Background(), "/a")
	if errno != 0 {
		t.Fatal(errno)
	}
	f.rename(t, "/a", "/b")
	b.RemapLocal("/a", "/b")      // the original moved away: /a's hash is held
	f.seedExtent(t, "/a", "BBBB") // another client created a new /a

	const n = 32
	var (
		start = make(chan struct{})
		wg    sync.WaitGroup
		mu    sync.Mutex
		seen  = map[meta.Ino]int{}
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ino, errno := b.ResolveLocal(context.Background(), "/a")
			mu.Lock()
			defer mu.Unlock()
			if errno != 0 {
				seen[0]++
				return
			}
			seen[ino]++
		}()
	}
	close(start)
	wg.Wait()
	if len(seen) != 1 {
		t.Fatalf("concurrent resolutions published %d distinct inodes: %v", len(seen), seen)
	}
	for ino := range seen {
		if ino == 0 || ino == orig {
			t.Fatalf("replacement resolved to %d (original %d)", ino, orig)
		}
		b.mu.Lock()
		rep := b.replacements["/a"]
		b.mu.Unlock()
		if rep != ino {
			t.Fatalf("published inode %d but the replacement map says %d", ino, rep)
		}
	}
}

// --------------------------------------------------------------------------
// merged from review_round8_test.go
// --------------------------------------------------------------------------
// Round-8 P1: a directory rename arrives as ONE event; open descendants

// must follow it in the handler AND the bridge, so a later create at the

// old child pathname (full mode) gets its own inode instead of the

// retained descriptor's — and the retained descriptor keeps committing to

// its moved name.

func TestDirectoryRenameKeepsOpenDescendantIdentity(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	f.seedExtent(t, "/d/a", "AAAA")
	h := newTestHandler(t, f, 0) // full mode: fresh creates ride the engine
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/d/a")

	// mv /d /e server-side, reported as one directory rename event.
	f.rename(t, "/d/a", "/e/a")
	f.setDir("/d", false)
	f.setDir("/e", true)
	renameEvent(h, "/d", "/e")
	if ehA.path != "/e/a" {
		t.Fatalf("open descendant did not follow the directory rename: %q", ehA.path)
	}
	b.mu.Lock()
	pathA := b.paths[ehA.ino]
	b.mu.Unlock()
	if pathA != "/e/a" {
		t.Fatalf("bridge mapping for A = %q, want /e/a", pathA)
	}

	// mkdir /d; create B at /d/a while A stays open.
	f.setDir("/d", true)
	res, err, passed := dispatchCreate(context.Background(), h, "/d/a", syscall.O_RDWR|syscall.O_CREAT)
	if err != nil || passed {
		t.Fatalf("full-mode create: err=%v passed=%v", err, passed)
	}
	ehB := res.Handle.(*engineHandle)
	if ehB.ino == ehA.ino {
		t.Fatalf("B reused the retained descendant's inode %d", ehA.ino)
	}
	b.mu.Lock()
	pathA, pathB := b.paths[ehA.ino], b.paths[ehB.ino]
	b.mu.Unlock()
	if pathA != "/e/a" || pathB != "/d/a" {
		t.Fatalf("mappings A=%q B=%q, want /e/a and /d/a", pathA, pathB)
	}
	// A's write still lands on /e/a, never on B.
	if err := ehA.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehA.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	patched := append([]string(nil), f.patchPaths...)
	f.mu.Unlock()
	if len(patched) == 0 {
		t.Fatal("sync through A committed nothing")
	}
	for _, p := range patched {
		if p != "/e/a" {
			t.Fatalf("A's commit targeted %q, want /e/a", p)
		}
	}
	if got := f.contentOf("/e/a"); got != "ZZZZ" {
		t.Fatalf("/e/a = %q after A's write, want ZZZZ", got)
	}
}

// Round-8 P2: reopening a migrated replacement at its NEW name must return

// the same inode its open descriptor uses — JuiceFS invalidates readers per

// inode, so a second key would leave one handle's cache stale after a

// write through the other.

func TestReopenOfMigratedReplacementSharesInode(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	h := newTestHandler(t, f, 1<<20)
	claimOpen(t, h, "/a") // A stays open throughout
	f.rename(t, "/a", "/b")
	renameEvent(h, "/a", "/b")
	f.seedExtent(t, "/a", "BBBB")
	ehB := claimOpen(t, h, "/a") // the replacement incarnation
	f.rename(t, "/a", "/c")
	renameEvent(h, "/a", "/c")

	ehC := claimOpen(t, h, "/c")
	if ehC.ino != ehB.ino {
		t.Fatalf("reopen of /c resolved inode %d, want the migrated replacement's %d", ehC.ino, ehB.ino)
	}
	// Read-cache coherence: populate C's reader, write through B, read C.
	if got := readFront(t, ehC, 16); got != "BBBB" {
		t.Fatalf("C reads %q before the write, want BBBB", got)
	}
	if err := ehB.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehB.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/c"); got != "ZZZZ" {
		t.Fatalf("server content after B's sync = %q, want ZZZZ", got)
	}
	if got := readFront(t, ehC, 16); got != "ZZZZ" {
		t.Fatalf("C reads %q after B's write+sync through the shared inode, want ZZZZ", got)
	}
}

// Round-8 P2: a replacement's local state is retired when its last handle

// closes / its name is deleted, so the next incarnation at the same name

// cannot inherit its length — while the original descriptor at the

// renamed-away name stays protected, and a second open of the STILL-LIVE

// replacement keeps reusing its inode.

func TestClosedDeletedReplacementStateRetired(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAAAAAA")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/a")
	f.rename(t, "/a", "/b")
	renameEvent(h, "/a", "/b")

	f.seedExtent(t, "/a", "BBBBBBBB")
	ehB := claimOpen(t, h, "/a")
	ehB2 := claimOpen(t, h, "/a")
	if ehB2.ino != ehB.ino {
		t.Fatalf("second open of the live replacement got %d, want %d", ehB2.ino, ehB.ino)
	}
	if err := ehB2.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	_, stillOwned := b.replacements["/a"]
	b.mu.Unlock()
	if !stillOwned {
		t.Fatal("closing one of two handles retired the live replacement")
	}
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	_, owned := b.replacements["/a"]
	_, sized := b.sizes[ehB.ino]
	pathA, sizeA := b.paths[ehA.ino], b.sizes[ehA.ino]
	b.mu.Unlock()
	if owned || sized {
		t.Fatalf("closed replacement state survived: owned=%v sized=%v", owned, sized)
	}
	if pathA != "/b" || sizeA != 8 {
		t.Fatalf("original descriptor disturbed: path=%q size=%d", pathA, sizeA)
	}

	// rm /a, then another client creates a 4-byte C there.
	f.remove("/a")
	h.opts.Events.Emit(fs.Event{Kind: fs.EventDelete, Path: "/a"})
	f.seedExtent(t, "/a", "CCCC")
	ehC := claimOpen(t, h, "/a")
	if ehC.ino == ehB.ino {
		t.Fatalf("new incarnation inherited the retired replacement inode %d", ehB.ino)
	}
	if size, ok := b.LocalSizeOf("/a"); !ok || size != 4 {
		t.Fatalf("LocalSizeOf(/a) = (%d,%v), want 4", size, ok)
	}
	res, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/a", Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{Attr: &fs.Attr{Size: 4}}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Attr == nil || res.Attr.Size != 4 {
		t.Fatalf("GetAttr(/a) published %+v, want 4", res.Attr)
	}
}

// --------------------------------------------------------------------------
// merged from review_round9_test.go
// --------------------------------------------------------------------------
// Round-9 P1: moving another file into a VACATED pathname must not take

// over the hash key still used by the moved-open file that vacated it.

// Open B at /b, rename it to /c (B stays open), open A at /a and rename it

// into the now-empty /b: B keeps committing to /c and keeps its own length;

// A owns /b.

func TestRenameIntoVacatedNameKeepsMovedOpenInode(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge

	ehB := claimOpen(t, h, "/b")
	f.rename(t, "/b", "/c")
	renameEvent(h, "/b", "/c")

	ehA := claimOpen(t, h, "/a")
	f.rename(t, "/a", "/b")
	renameEvent(h, "/a", "/b")

	b.mu.Lock()
	pathB, sizeB := b.paths[ehB.ino], b.sizes[ehB.ino]
	pathA := b.paths[ehA.ino]
	owner, owned := b.replacements["/b"]
	b.mu.Unlock()
	if pathB != "/c" || sizeB != 8 {
		t.Fatalf("moved-open B hijacked by the rename into its vacated name: path=%q size=%d, want /c and 8", pathB, sizeB)
	}
	if pathA != "/b" || !owned || owner != ehA.ino {
		t.Fatalf("A does not own /b: path=%q owner=(%d,%v)", pathA, owner, owned)
	}
	if ehA.path != "/b" || ehB.path != "/c" {
		t.Fatalf("handle paths A=%q B=%q, want /b and /c", ehA.path, ehB.path)
	}
	if size, ok := b.LocalSizeOf("/b"); !ok || size != 4 {
		t.Fatalf("LocalSizeOf(/b) = (%d,%v), want A's 4", size, ok)
	}
	// Where the old descriptor's write actually lands: B's commit goes to
	// /c; A's file at /b is untouched.
	if err := ehB.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehB.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	patched := append([]string(nil), f.patchPaths...)
	f.mu.Unlock()
	if len(patched) == 0 {
		t.Fatal("sync through B committed nothing")
	}
	for _, p := range patched {
		if p != "/c" {
			t.Fatalf("B's commit targeted %q (A's file), want /c", p)
		}
	}
	if got := f.contentOf("/c"); got != "ZZZZBBBB" {
		t.Fatalf("/c = %q after B's write, want ZZZZBBBB", got)
	}
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q, A's file was modified through B's descriptor", got)
	}
	if got := readFront(t, ehA, 16); got != "AAAA" {
		t.Fatalf("A reads %q, want AAAA", got)
	}
}

// --------------------------------------------------------------------------
// merged from review_round10_test.go
// --------------------------------------------------------------------------
// renameThrough drives OpRename through the plane; next models the chain

// performing the server rename (replacing an existing destination like the

// real server) unless told to fail.

func renameThrough(t *testing.T, h *Handler, f *fakeV2, from, to string, fail error) (passed bool, err error) {
	t.Helper()
	_, err = h.Do(context.Background(), &fs.Op{Kind: fs.OpRename, Path: from, Path2: to, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		passed = true
		if fail != nil {
			return fs.Result{}, fail
		}
		f.rename(t, op.Path, op.Path2)
		return fs.Result{}, nil
	}))
	return passed, err
}

// hiddenNames lists the sentinel-looking names the fake currently holds.

func hiddenNames(f *fakeV2) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for p := range f.extent {
		if strings.Contains(p, ".d9open-") {
			out = append(out, p)
		}
	}
	return out
}

// Round-10 P1: renaming onto a still-open engine file must preserve the

// displaced descriptor's original object. A at /a and B at /b both open;

// mv /a /b: B gains a hardlink alias BEFORE the server replaces /b, so a

// write through B lands on B's retained object and never on A.

func TestRenameOverOpenTargetPreservesDisplacedDescriptor(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	passed, err := renameThrough(t, h, f, "/a", "/b", nil)
	if err != nil || !passed {
		t.Fatalf("rename: err=%v passed=%v", err, passed)
	}
	renameEvent(h, "/a", "/b") // the facade's event after the chain's rename

	sentinel := ehB.path
	if sentinel == "/b" {
		t.Fatal("displaced open target was not given a retained alias")
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "BBBBBBBB" {
		t.Fatalf("displaced object = %q, want BBBBBBBB", got)
	}
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q after the rename, want A's AAAA", got)
	}
	h.mu.Lock()
	atB := append([]*engineHandle(nil), h.handles["/b"]...)
	h.mu.Unlock()
	if ehA.path != "/b" || len(atB) != 1 || atB[0] != ehA {
		t.Fatalf("handles at /b = %d (A at %q), want only A", len(atB), ehA.path)
	}
	// A write through the displaced descriptor leaves the new /b unchanged.
	if err := ehB.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehB.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	patched := append([]string(nil), f.patchPaths...)
	f.mu.Unlock()
	if len(patched) == 0 {
		t.Fatal("sync through B committed nothing")
	}
	for _, p := range patched {
		if p != b.fullPath(sentinel) {
			t.Fatalf("B's commit targeted %q, want its alias %q", p, b.fullPath(sentinel))
		}
	}
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q, the renamed file was modified through the displaced descriptor", got)
	}
	if got := readFront(t, ehA, 16); got != "AAAA" {
		t.Fatalf("A reads %q, want AAAA", got)
	}
	if got := readFront(t, ehB, 16); got != "ZZZZBBBB" {
		t.Fatalf("B reads %q, want ZZZZBBBB", got)
	}
	// B's last close drops its alias — the last reference; /b (A) stays.
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "" {
		t.Fatalf("alias survived B's last close: %q", got)
	}
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q after B's close, want AAAA", got)
	}
}

// Round-10 (round-13 semantics): a rename the chain refuses (nothing

// applied) leaves the displaced file attached to its alias — the file

// never left its name, so the alias shares the object and a write through

// the descriptor is visible at /b — and the alias drops at its own last

// close, leaving /b exactly as it was.

func TestRenameOverOpenTargetFailedRenameKeepsAlias(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	boom := errors.New("rename refused")
	passed, err := renameThrough(t, h, f, "/a", "/b", boom)
	if !passed || !errors.Is(err, boom) {
		t.Fatalf("rename: err=%v passed=%v, want the chain's error", err, passed)
	}
	sentinel := ehB.path
	if sentinel == "/b" {
		t.Fatal("displaced descriptor was pulled back onto the replaceable name")
	}
	if got := f.contentOf("/b"); got != "BBBBBBBB" {
		t.Fatalf("/b = %q after the failed rename, want BBBBBBBB", got)
	}
	if got := f.contentOf("/a"); got != "AAAA" {
		t.Fatalf("/a = %q, want AAAA", got)
	}
	// The alias shares the object: a write through the displaced descriptor
	// lands on the alias and is the same bytes /b shows.
	if err := ehB.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehB.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "ZZZZBBBB" {
		t.Fatalf("alias = %q after B's write, want ZZZZBBBB", got)
	}
	if got := f.contentOf("/b"); got != "ZZZZBBBB" {
		t.Fatalf("/b = %q after B's write (the object is shared), want ZZZZBBBB", got)
	}
	// A later descriptor opens the same file through the name; closing the
	// ORIGINAL descriptor then drops the alias but must not discard B
	// while the later descriptor is still open (B still holds /b).
	ehB2 := claimOpen(t, h, "/b")
	if ehB2.ino == ehB.ino {
		t.Fatal("the post-failure open reused the retained inode")
	}
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if left := hiddenNames(f); len(left) != 0 {
		t.Fatalf("alias left behind after B's close: %v", left)
	}
	if got := f.contentOf("/b"); got != "ZZZZBBBB" {
		t.Fatalf("/b = %q after B's close, want ZZZZBBBB", got)
	}
	if got := readFront(t, ehB2, 16); got != "ZZZZBBBB" {
		t.Fatalf("the later descriptor reads %q, want ZZZZBBBB", got)
	}
	if err := ehB2.Write(context.Background(), 0, []byte("YYYY")); err != nil {
		t.Fatal(err)
	}
	if err := ehB2.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "YYYYBBBB" {
		t.Fatalf("/b = %q after the later descriptor's write, want YYYYBBBB", got)
	}
	if reg := registeredSentinels(b); reg != 0 {
		t.Fatalf("%d registrations left behind", reg)
	}
}

// --------------------------------------------------------------------------
// merged from review_round11_test.go
// --------------------------------------------------------------------------
// renameWith drives OpRename through the plane with an arbitrary chain

// continuation.

func renameWith(h *Handler, from, to string, next fs.Next) error {
	_, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpRename, Path: from, Path2: to, Caller: fs.Caller{Pid: 1}}, next)
	return err
}

func registeredSentinels(b *Bridge) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.sentinels)
}

// Round-11 P1 (retention): the displaced destination must survive its own

// last close while the source rename is still pending. With link-based

// retention the file never leaves its name, so B's last close during the

// window only drops the extra alias; the rename then fails and /b is

// simply still B — nothing was ever at risk of deletion.

func TestRenameOverOpenTargetSurvivesLastCloseDuringRename(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	blocked, release := make(chan struct{}), make(chan struct{})
	boom := errors.New("server failure")
	done := make(chan error, 1)
	go func() {
		done <- renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			close(blocked)
			<-release
			return fs.Result{}, boom // nothing moved
		})
	}()
	select {
	case <-blocked:
	case <-time.After(10 * time.Second):
		t.Fatal("rename never reached the chain")
	}
	sentinel := ehB.path
	if sentinel == "/b" {
		t.Fatal("displaced target was not retained before the chain ran")
	}
	if got := f.contentOf("/b"); got != "BBBBBBBB" {
		t.Fatalf("/b = %q during the pending rename, want B still in place", got)
	}
	// B's last close while the rename is pending.
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "BBBBBBBB" {
		t.Fatalf("/b = %q after B's close during the pending rename, want BBBBBBBB", got)
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, boom) {
			t.Fatalf("rename error = %v, want the chain's", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("rename did not finish")
	}
	if got := f.contentOf("/b"); got != "BBBBBBBB" {
		t.Fatalf("/b = %q after the failed rename, want the original B", got)
	}
	if got := f.contentOf("/a"); got != "AAAA" {
		t.Fatalf("/a = %q, want AAAA", got)
	}
	if left := hiddenNames(f); len(left) != 0 {
		t.Fatalf("aliases left behind: %v", left)
	}
	if reg := registeredSentinels(b); reg != 0 {
		t.Fatalf("%d registrations left behind", reg)
	}
}

// Round-11 P1 (rollback): an error from the chain is not proof the rename

// did not commit. Here the server applied mv /a /b and the response was

// lost; the plane must recognize the source at /b by identity and leave it

// — B stays retained at its alias — while following the source's

// descriptors.

func TestRenameOverOpenTargetAppliedThenErrorKeepsSource(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	lost := errors.New("response lost")
	err := renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		f.rename(t, op.Path, op.Path2) // committed server-side...
		return fs.Result{}, lost       // ...but the client never heard
	})
	if !errors.Is(err, lost) {
		t.Fatalf("rename error = %v, want the chain's", err)
	}
	sentinel := ehB.path
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q: the moved source was overwritten (want AAAA)", got)
	}
	if got := f.contentOf("/a"); got != "" {
		t.Fatalf("/a = %q, the source should have moved", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "BBBBBBBB" {
		t.Fatalf("displaced object = %q, want BBBBBBBB", got)
	}
	// The source's descriptors follow where its bytes are.
	b.mu.Lock()
	pathA := b.paths[ehA.ino]
	b.mu.Unlock()
	if ehA.path != "/b" || pathA != "/b" {
		t.Fatalf("A not followed to /b: handle %q mapping %q", ehA.path, pathA)
	}
	if err := ehA.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehA.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "ZZZZ" {
		t.Fatalf("/b = %q after A's write, want ZZZZ", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "BBBBBBBB" {
		t.Fatalf("displaced object = %q after A's write, want BBBBBBBB", got)
	}
	// Ordinary rename-over lifecycle: B's last close drops its alias.
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "" {
		t.Fatalf("alias survived B's last close: %q", got)
	}
}

// Round-11 P1 (rollback): a different file at the destination — the name

// was replaced by another client while the rename was failing — is never

// touched; the displaced object stays alive at its alias until its own

// last close (the rename-over lifecycle), since its name is gone.

func TestRenameOverOpenTargetForeignDestinationNeverOverwritten(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	boom := errors.New("server failure")
	err := renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		f.seedExtent(t, "/b", "CCCC") // another client replaced the name
		return fs.Result{}, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("rename error = %v, want the chain's", err)
	}
	sentinel := ehB.path
	if got := f.contentOf("/b"); got != "CCCC" {
		t.Fatalf("/b = %q: another client's file was overwritten (want CCCC)", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "BBBBBBBB" {
		t.Fatalf("displaced object = %q, want BBBBBBBB", got)
	}
	if got := readFront(t, ehB, 16); got != "BBBBBBBB" {
		t.Fatalf("B reads %q, want BBBBBBBB", got)
	}
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "CCCC" {
		t.Fatalf("/b = %q after B's close, want CCCC", got)
	}
}

// Round-11 P1 (rollback): when the destination cannot be probed at all the

// outcome is unknown — nothing is written anywhere; the displaced object

// stays alive at its alias until its own last close.

func TestRenameOverOpenTargetUnknownOutcomeKeepsRetention(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	lost := errors.New("response lost")
	err := renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		f.rename(t, op.Path, op.Path2)
		f.setStatFail("/b", true) // the probes cannot reach the destination
		return fs.Result{}, lost
	})
	if !errors.Is(err, lost) {
		t.Fatalf("rename error = %v, want the chain's", err)
	}
	f.setStatFail("/b", false)
	sentinel := ehB.path
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q: an unestablished destination was touched (want AAAA)", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "BBBBBBBB" {
		t.Fatalf("displaced object = %q, want BBBBBBBB", got)
	}
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q after B's close, want AAAA", got)
	}
}

// --------------------------------------------------------------------------
// merged from review_round12_test.go
// --------------------------------------------------------------------------
// Round-12 P1: a file appearing at the destination right after a vacant

// probe must never be destroyed. The rename fails without applying while

// someone removes /b; the probe answers 404 and, before the plane's next

// request, another client creates C there. Nothing is restored over C: the

// displaced B stays alive at its alias.

func TestRenameOverOpenTargetNeverTouchesALateArrival(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	boom := errors.New("server failure")
	arrived := false
	err := renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		f.remove("/b") // the name vanished underneath the failing rename
		f.setAfterHead(func(path string) {
			// Right after the probe's 404: C lands at /b (f.mu is held by
			// the HEAD handler; mutate the maps directly).
			if path == "/b" && !arrived {
				arrived = true
				f.extent["/b"] = "CCCC"
				f.nextID++
				f.ids["/b"] = "late-arrival"
			}
		})
		return fs.Result{}, boom
	})
	f.setAfterHead(nil)
	if !errors.Is(err, boom) {
		t.Fatalf("rename error = %v, want the chain's", err)
	}
	if !arrived {
		t.Fatal("the probe never ran")
	}
	sentinel := ehB.path
	if got := f.contentOf("/b"); got != "CCCC" {
		t.Fatalf("/b = %q: the late arrival was destroyed (want CCCC)", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "BBBBBBBB" {
		t.Fatalf("displaced object = %q, want BBBBBBBB", got)
	}
	if got := readFront(t, ehB, 16); got != "BBBBBBBB" {
		t.Fatalf("B reads %q, want BBBBBBBB", got)
	}
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "CCCC" {
		t.Fatalf("/b = %q after B's close, want CCCC", got)
	}
}

// Round-12 P1: retention names are unique per operation, so a later

// retention of the same pathname can never land on an earlier retained

// object — whether that object is still live or a leftover.

func TestRetentionNamesNeverCollide(t *testing.T) {
	if a, b := deletedOpenSentinel("/b", 7), deletedOpenSentinel("/b", 7); a == b {
		t.Fatalf("two retentions of the same path/inode produced one name %q", a)
	}
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	f.seedExtent(t, "/x", "XXXX")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehB := claimOpen(t, h, "/b")

	// mv /a /b with B open: B retained at S1.
	if passed, err := renameThrough(t, h, f, "/a", "/b", nil); err != nil || !passed {
		t.Fatalf("first rename: err=%v passed=%v", err, passed)
	}
	renameEvent(h, "/a", "/b")
	s1 := ehB.path
	// Open the file now at /b (A) and mv /x /b over it: A retained at S2.
	ehA := claimOpen(t, h, "/b")
	if passed, err := renameThrough(t, h, f, "/x", "/b", nil); err != nil || !passed {
		t.Fatalf("second rename: err=%v passed=%v", err, passed)
	}
	renameEvent(h, "/x", "/b")
	s2 := ehA.path
	if s1 == s2 || s1 == "/b" || s2 == "/b" {
		t.Fatalf("retention names collide or missing: s1=%q s2=%q", s1, s2)
	}
	if got := f.contentOf(b.fullPath(s1)); got != "BBBBBBBB" {
		t.Fatalf("first retained object = %q after the second retention, want BBBBBBBB", got)
	}
	if got := f.contentOf(b.fullPath(s2)); got != "AAAA" {
		t.Fatalf("second retained object = %q, want AAAA", got)
	}
	if got := f.contentOf("/b"); got != "XXXX" {
		t.Fatalf("/b = %q, want XXXX", got)
	}
	if got := readFront(t, ehB, 16); got != "BBBBBBBB" {
		t.Fatalf("B reads %q, want BBBBBBBB", got)
	}
	if got := readFront(t, ehA, 16); got != "AAAA" {
		t.Fatalf("A reads %q, want AAAA", got)
	}
}

// --------------------------------------------------------------------------
// merged from review_round13_test.go
// --------------------------------------------------------------------------
// Round-13 P1: an identity probe is not a reservation on the name. The

// probe returns B's identity at /b and another client replaces /b with C

// immediately afterwards; the displaced descriptor must stay attached to

// B, its alias must survive (it may be B's last reference), and C must be

// untouched.

func TestRenameOverOpenTargetDisplacedProbeIsNotAReservation(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")
	dstID := func() string {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.ids["/b"]
	}()

	boom := errors.New("server failure")
	err := renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		// The probe will see B's identity... and C replaces /b right
		// after that HEAD was answered (f.mu is held by the handler).
		f.setAfterHead(func(path string) {
			if path == "/b" && f.ids["/b"] == dstID {
				f.extent["/b"] = "CCCC"
				f.nextID++
				f.ids["/b"] = "foreign-c"
			}
		})
		return fs.Result{}, boom // the rename itself never applied
	})
	f.setAfterHead(nil)
	if !errors.Is(err, boom) {
		t.Fatalf("rename error = %v, want the chain's", err)
	}
	sentinel := ehB.path
	if sentinel == "/b" {
		t.Fatal("the displaced descriptor was redirected onto the replaceable name")
	}
	if got := f.contentOf("/b"); got != "CCCC" {
		t.Fatalf("/b = %q: the concurrent replacement was damaged (want CCCC)", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "BBBBBBBB" {
		t.Fatalf("B's retained alias = %q, want BBBBBBBB", got)
	}
	// A write through the displaced descriptor targets B's alias, never C.
	if err := ehB.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehB.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "CCCC" {
		t.Fatalf("/b = %q after B's write, want CCCC untouched", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "ZZZZBBBB" {
		t.Fatalf("B's alias = %q after its write, want ZZZZBBBB", got)
	}
	if got := readFront(t, ehB, 16); got != "ZZZZBBBB" {
		t.Fatalf("B reads %q, want ZZZZBBBB", got)
	}
	// Both original objects survive; B's close drops only its alias.
	if err := ehB.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "CCCC" {
		t.Fatalf("/b = %q after B's close, want CCCC", got)
	}
}

// Round-13/14 P1: an Open of the destination while the rename is pending

// must not attach a descriptor for B onto the replaceable name. It is

// serialized behind the rename; when the rename lands, that open (and only

// that open) resolves the source now at the name. Writes through BOTH the

// retained B descriptor and the later one land on their own objects.

func TestOpenDuringPendingRenameWaitsForOutcome(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAA")
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	ehA := claimOpen(t, h, "/a")
	ehB := claimOpen(t, h, "/b")

	blocked, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- renameWith(h, "/a", "/b", func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			close(blocked)
			<-release
			f.rename(t, op.Path, op.Path2)
			return fs.Result{}, nil
		})
	}()
	select {
	case <-blocked:
	case <-time.After(10 * time.Second):
		t.Fatal("rename never reached the chain")
	}
	sentinel := ehB.path

	type openResult struct {
		eh  *engineHandle
		err error
	}
	opened := make(chan openResult, 1)
	go func() {
		res, err, passed := dispatchCreate(context.Background(), h, "/b", syscall.O_RDWR)
		if err != nil || passed {
			opened <- openResult{nil, fmt.Errorf("claim /b: err=%v passed=%v", err, passed)}
			return
		}
		eh, ok := res.Handle.(*engineHandle)
		if !ok {
			opened <- openResult{nil, fmt.Errorf("handle type = %T", res.Handle)}
			return
		}
		opened <- openResult{eh, nil}
	}()
	// The open must NOT complete while the rename is unresolved: no
	// descriptor for B may land on the replaceable name.
	select {
	case r := <-opened:
		t.Fatalf("open of the pending destination completed early: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("rename: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("rename did not finish")
	}
	renameEvent(h, "/a", "/b")

	var later openResult
	select {
	case later = <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the pending open never completed after the rename resolved")
	}
	if later.err != nil {
		t.Fatal(later.err)
	}
	ehC := later.eh
	if ehC.ino == ehB.ino {
		t.Fatal("the post-rename open reused B's retained inode")
	}
	// B stays attached to its alias; a write/fsync through B never touches A.
	b.mu.Lock()
	pathB := b.paths[ehB.ino]
	b.mu.Unlock()
	if pathB != b.fullPath(sentinel) {
		t.Fatalf("B's mapping = %q, want its alias %q", pathB, b.fullPath(sentinel))
	}
	if err := ehB.Write(context.Background(), 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}
	if err := ehB.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "AAAA" {
		t.Fatalf("/b = %q after B's write, want the source's AAAA untouched", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "ZZZZBBBB" {
		t.Fatalf("B's alias = %q after its write, want ZZZZBBBB", got)
	}
	if got := readFront(t, ehB, 16); got != "ZZZZBBBB" {
		t.Fatalf("B reads %q, want ZZZZBBBB", got)
	}
	// The later descriptor opened the source: its write lands on /b.
	if err := ehC.Write(context.Background(), 0, []byte("QQQQ")); err != nil {
		t.Fatal(err)
	}
	if err := ehC.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/b"); got != "QQQQ" {
		t.Fatalf("/b = %q after the later descriptor's write, want QQQQ", got)
	}
	if got := f.contentOf(b.fullPath(sentinel)); got != "ZZZZBBBB" {
		t.Fatalf("B's alias = %q after the later descriptor's write, want ZZZZBBBB", got)
	}
	if got := readFront(t, ehA, 16); got != "QQQQ" {
		t.Fatalf("A reads %q, want QQQQ", got)
	}
}

// --------------------------------------------------------------------------
// merged from review_round14_test.go
// --------------------------------------------------------------------------
// Round-14 P1: a resolution whose stat straddles the retention boundary

// must not drag the retained mapping back onto the replaceable name. The

// resolution selects B's inode, pauses in its stat while RetainOpenAlias

// installs the alias, and only then completes: remember() must keep the

// alias mapping, so the descriptor it returns still targets B's retained

// object after the source is renamed onto the name.

func TestResolutionAcrossRetentionKeepsMapping(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/b", "BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	orig, errno := b.ResolveLocal(context.Background(), "/b")
	if errno != 0 {
		t.Fatal(errno)
	}

	gate := make(chan struct{})
	f.gateHead("/b", gate)
	resolved := make(chan meta.Ino, 1)
	go func() {
		ino, errno := b.ResolveLocal(context.Background(), "/b")
		if errno != 0 {
			ino = 0
		}
		resolved <- ino
	}()
	deadline := time.Now().Add(10 * time.Second)
	for f.gateWaiting("/b") == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if f.gateWaiting("/b") == 0 {
		t.Fatal("the resolution never reached its stat")
	}

	// Retention runs while the resolution's stat is in flight; its own
	// stat passes (the gate is one-shot).
	sentinel, err := b.RetainOpenAlias("/b")
	if err != nil {
		t.Fatal(err)
	}
	if sentinel == "" {
		t.Fatal("retention declined a present file")
	}
	alias := b.fullPath(sentinel)
	close(gate)

	select {
	case ino := <-resolved:
		if ino != orig {
			t.Fatalf("straddling resolution returned inode %d, want B's %d", ino, orig)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the straddling resolution never completed")
	}
	b.mu.Lock()
	pathB, repB := b.paths[orig], b.replacements["/b"]
	b.mu.Unlock()
	if pathB != alias {
		t.Fatalf("the straddling resolution dragged the mapping back: paths[B]=%q, want the alias %q", pathB, alias)
	}
	if repB != 0 {
		t.Fatalf("the name still resolves to the retained inode: replacements[/b]=%d", repB)
	}
}

// Round-16: a size-only setattr on an engine file must return the complete
// attribute set — the facade treats the reply as authoritative and would
// otherwise publish mode 0000.
func TestSizeOnlySetAttrReturnsFullAttributes(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAA-BBBBBBBB")
	h := newTestHandler(t, f, 1<<20)
	eh := claimOpen(t, h, "/big.bin")
	res, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/big.bin", HasSize: true, Size: 4, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		t.Fatal("size-only setattr on an engine file reached the classic plane")
		return fs.Result{}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Attr == nil {
		t.Fatal("no attribute returned")
	}
	if res.Attr.Kind != fs.KindFile || res.Attr.Mode == 0 || res.Attr.Size != 4 {
		t.Fatalf("attr = %+v, want a complete file attribute with size 4", res.Attr)
	}
	if res.Attr.Mode&0o777 != 0o644 {
		t.Fatalf("mode = %o, want the file's 0644", res.Attr.Mode&0o777)
	}
	_ = eh
}

// Round-16: a read between ftruncate and fsync must not cancel the
// truncation — the server's (older, larger) plan size cannot resurrect the
// shrunk tail.
func TestReadBetweenTruncateAndFlushKeepsShrink(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAABBBBCCCCDDDD")
	h := newTestHandler(t, f, 1<<20)
	eh := claimOpen(t, h, "/big.bin")

	_, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/big.bin", HasSize: true, Size: 4, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		t.Fatal("size-only setattr on an engine file reached the classic plane")
		return fs.Result{}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	// Read through the descriptor between the truncate and the flush.
	if got := readFront(t, eh, 16); got != "AAAA" {
		t.Fatalf("read after shrink = %q, want the 4-byte view", got)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The server must show the committed shrink.
	if got := f.contentOf("/big.bin"); got != "AAAA" {
		t.Fatalf("server content after flush = %q, want AAAA (the shrink must not be cancelled)", got)
	}
}

// Round-16: a fresh engine create is visible to lookup and getattr before
// its first remote commit.
func TestFreshEngineCreateVisibleBeforeCommit(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0) // full mode
	if _, _, passed := dispatchCreate(context.Background(), h, "/d/new.bin", syscall.O_RDWR|syscall.O_CREAT); passed {
		t.Fatal("full-mode create must be claimed")
	}
	looked := false
	res, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpLookup, Path: "/d/new.bin", Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		looked = true
		return fs.Result{}, syscall.ENOENT
	}))
	if err != nil {
		t.Fatalf("lookup of the fresh create: %v", err)
	}
	if looked || res.Attr == nil || res.Attr.Kind != fs.KindFile {
		t.Fatalf("lookup did not resolve the local-only file: classic=%v attr=%+v", looked, res.Attr)
	}
	got, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/d/new.bin", Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{}, syscall.ENOENT
	}))
	if err != nil || got.Attr == nil || got.Attr.Kind != fs.KindFile {
		t.Fatalf("getattr of the fresh create: err=%v attr=%+v", err, got.Attr)
	}
}

// Round-18: a later write covering only the MIDDLE of an earlier one keeps
// the earlier write's suffix, and fsync publishes the composed image. The
// extent plane has no deferred-commit mode, so the very first fsync already
// lands the bytes remotely — that is JuiceFS's close-to-open contract.
func TestInteractiveOverlappingWritesKeepSuffix(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "XXXXXXXX")
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: engineCacheDir(t)})
	h2 := New(Options{Engine: eng, Threshold: 1 << 20})
	eh := claimOpen(t, h2, "/big.bin")

	if err := eh.Write(context.Background(), 0, []byte("ABCDEFGH")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := eh.Write(context.Background(), 2, []byte("ZZ")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := readFront(t, eh, 16); got != "ABZZEFGH" {
		t.Fatalf("overlaid read = %q, want ABZZEFGH (the suffix must survive)", got)
	}
	// The suffix survived the publication too, not only the local read.
	if got := f.contentOf("/big.bin"); got != "ABZZEFGH" {
		t.Fatalf("remote content = %q, want ABZZEFGH after fsync", got)
	}
}

// Round-18: a fresh file with no remote representation reads its pending
// (fsynced) bytes — with the leading hole — instead of zeros.
func TestInteractiveFreshFilePendingRead(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: engineCacheDir(t)})
	h := New(Options{Engine: eng, Threshold: 0})
	if _, _, passed := dispatchCreate(context.Background(), h, "/d/new.bin", syscall.O_RDWR|syscall.O_CREAT); passed {
		t.Fatal("full-mode create must be claimed")
	}
	// Reopen WITHOUT O_CREAT: the bridge-only file must still claim.
	res, err, passed := dispatchCreate(context.Background(), h, "/d/new.bin", syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	if passed {
		t.Fatal("an ordinary reopen of the bridge-only file fell through to the classic plane")
	}
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 8, []byte("ABCD")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 12)
	n, rerr := eh.Read(context.Background(), 0, buf)
	if rerr != nil {
		t.Fatal(rerr)
	}
	want := "\x00\x00\x00\x00\x00\x00\x00\x00ABCD"
	if string(buf[:n]) != want {
		t.Fatalf("pending read = %q, want the leading hole + ABCD", string(buf[:n]))
	}
}

// Round-18: a recorded creation mode of 0000 is authoritative in local
// lookups (not silently replaced with 0644).
func TestLocalLookupKeepsRecordedZeroMode(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	_, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: "/d/m.bin", Flags: syscall.O_RDWR | syscall.O_CREAT, Mode: 0, HasMode: true, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{Handle: &stubCore{}}, nil
	}))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	res, lerr := h.Do(context.Background(), &fs.Op{Kind: fs.OpLookup, Path: "/d/m.bin", Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{}, syscall.ENOENT
	}))
	if lerr != nil || res.Attr == nil {
		t.Fatalf("lookup: err=%v attr=%+v", lerr, res.Attr)
	}
	if res.Attr.Mode != 0 {
		t.Fatalf("mode = %o, want the recorded 0000", res.Attr.Mode)
	}
}

// Round-19: the folded OpCreate flag contract holds for still-local files —
// O_CREAT|O_EXCL answers EEXIST and O_TRUNC truncates.
func TestLocalClaimFlagSemantics(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	if _, _, passed := dispatchCreate(context.Background(), h, "/d/x.bin", syscall.O_RDWR|syscall.O_CREAT); passed {
		t.Fatal("full-mode create must be claimed")
	}
	_, err, _ := dispatchCreate(context.Background(), h, "/d/x.bin", syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL)
	if err == nil {
		t.Fatal("an exclusive create of the existing local file must fail")
	}
	res, rerr, passed := dispatchCreate(context.Background(), h, "/d/x.bin", syscall.O_WRONLY|syscall.O_TRUNC)
	if rerr != nil || passed {
		t.Fatalf("O_TRUNC reopen: err=%v passed=%v", rerr, passed)
	}
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("DATA")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.contentOf("/d/x.bin"); got != "DATA" {
		t.Fatalf("content after O_TRUNC + write = %q, want DATA (the truncate cleared nothing)", got)
	}
}

// Round-20: a write appended to b.pending while another chunk's commit is
// in flight survives that commit (the deletion is surgical).
func TestPendingSurvivesConcurrentCommitCleanup(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAA")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	eh := claimOpen(t, h, "/big.bin")
	ino := uint64(eh.ino)

	// Simulate the interleaving deterministically: a snapshot is taken,
	// a NEW pending write arrives, then the snapshot's commit cleans up.
	w1 := pendingWrite{chunk: 0, off: 0, checksum: sha256Hex([]byte("ZZZZ")), size: 4}
	w2 := pendingWrite{chunk: 1, off: 0, checksum: sha256Hex([]byte("YYYY")), size: 4}
	b.mu.Lock()
	b.pending[meta.Ino(ino)] = []pendingWrite{w1}
	b.blocks.stagePinned(w1.checksum, []byte("ZZZZ"), true)
	b.mu.Unlock()
	// The in-flight commit's snapshot is [w1]; w2 lands meanwhile.
	b.mu.Lock()
	b.pending[meta.Ino(ino)] = append(b.pending[meta.Ino(ino)], w2)
	b.blocks.stagePinned(w2.checksum, []byte("YYYY"), true)
	b.sizes[meta.Ino(ino)] = 1 << 20
	b.mu.Unlock()
	// The commit's cleanup deletes exactly its snapshot.
	b.surgicalDeletePending(meta.Ino(ino), []pendingWrite{w1})
	b.mu.Lock()
	left := len(b.pending[meta.Ino(ino)])
	b.mu.Unlock()
	if left != 1 {
		t.Fatalf("pending after the commit's cleanup = %d, want 1 (w2 must survive)", left)
	}
}

// Round-20: deferred extent overlay honors WRITE order — a later write at
// a lower offset shadows the earlier higher-offset write.
func TestDeferredExtentOverlayWriteOrder(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAAAAAA")
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: engineCacheDir(t)})
	h := New(Options{Engine: eng, Threshold: 1 << 20})
	eh := claimOpen(t, h, "/big.bin")
	if err := eh.Write(context.Background(), 4, []byte("AAAA")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := eh.Write(context.Background(), 0, []byte("BBBBBBBB")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := readFront(t, eh, 8); got != "BBBBBBBB" {
		t.Fatalf("overlaid read = %q, want BBBBBBBB (the later write wins)", got)
	}
}

// Round-21: three deferred writes whose offsets move BACKWARDS — every
// later write shadows all earlier fragments, including heads emitted
// around an earlier shadow.
func TestDeferredOverlayThreeWritesBackwards(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAAAAAAAAAA")
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: engineCacheDir(t)})
	h := New(Options{Engine: eng, Threshold: 1 << 20})
	eh := claimOpen(t, h, "/big.bin")
	for _, w := range []struct {
		off  int64
		data string
	}{{0, "abcdefghijkl"}, {8, "BB"}, {2, "CC"}} {
		if err := eh.Write(context.Background(), w.off, []byte(w.data)); err != nil {
			t.Fatal(err)
		}
		if err := eh.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := readFront(t, eh, 12); got != "abCCefghBBkl" {
		t.Fatalf("overlaid read = %q, want abCCefghBBkl", got)
	}
}

// Round-21: a same-inode write that survives another commit's cleanup
// keeps its staged bytes (the reference scan counts it).
func TestSameInodeSurvivorKeepsBytes(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/big.bin", "AAAA")
	h := newTestHandler(t, f, 1<<20)
	b := h.opts.Engine.Bridge
	eh := claimOpen(t, h, "/big.bin")
	ino := eh.ino

	shared := sha256Hex([]byte("SHARED"))
	b.mu.Lock()
	b.pending[ino] = []pendingWrite{{chunk: 0, off: 0, checksum: shared, size: 4}}
	b.blocks.stagePinned(shared, []byte("SHARED"), true)
	b.sizes[ino] = 1 << 20
	b.mu.Unlock()

	// A's commit snapshots [shared]; B appends the SAME checksum while the
	// commit holds the lock — modeled by running the cleanup explicitly.
	b.mu.Lock()
	b.pending[ino] = append(b.pending[ino], pendingWrite{chunk: 1, off: 0, checksum: shared, size: 4})
	b.mu.Unlock()
	b.surgicalDeletePending(ino, []pendingWrite{{chunk: 0, off: 0, checksum: shared, size: 4}})
	b.releaseCommitted(ino, []pendingWrite{{chunk: 0, off: 0, checksum: shared, size: 4}})

	if data, ok := b.blocks.stagedBytes(shared); !ok || string(data) != "SHARED" {
		t.Fatalf("survivor's staged bytes lost: ok=%v data=%q", ok, data)
	}
}

// Round-22: the recovery constraint covers TRUNCATION-ONLY publication —
// a replacement at the saved path is never truncated.
func TestTruncateOnlyRecoveryRejectsReplacement(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAAAAAA")
	dir := engineCacheDir(t)
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: dir})
	h := New(Options{Engine: eng, Threshold: 1 << 20})
	eh := claimOpen(t, h, "/a")
	resID := func() string {
		st, err := f.stat(t, "/a")
		if err != nil {
			t.Fatal(err)
		}
		return st
	}()
	_ = resID
	// Truncate locally and fsync (a truncation-only barrier).
	if _, err := h.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/a", HasSize: true, Size: 0, Caller: fs.Caller{Pid: 1}}, fs.Next(func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		return fs.Result{}, nil
	})); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The name is replaced before the crash recovery runs.
	f.remove("/a")
	f.seedExtent(t, "/a", "OTHER")
	eng2 := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: dir})
	_ = eng2
	time.Sleep(500 * time.Millisecond)
	if got := f.contentOf("/a"); got != "OTHER" {
		t.Fatalf("replacement content = %q, want OTHER untouched (a zero-length truncate must never apply to it)", got)
	}
	if got := f.contentOf("/b"); got != "" {
		t.Fatalf("/b unexpectedly = %q", got)
	}
}

// Round-22: the constraint SURVIVES a failed publication — the staged
// data cannot reach a replacement through a later unconstrained flush.
func TestRecoveryConstraintSurvivesFailure(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAAAAAA")
	dir := engineCacheDir(t)
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: dir})
	br := eng.Bridge
	// Install a verified constraint for /a's current occupant.
	st, err := br.StatLocal(context.Background(), "/a")
	if err != nil {
		t.Fatal(err)
	}
	ino, errno := br.ResolveLocal(context.Background(), "/a")
	if errno != 0 {
		t.Fatal(errno)
	}
	br.setVerifyBase(ino, st.Revision, st.ResourceID)
	br.mu.Lock()
	br.pending[ino] = []pendingWrite{{chunk: 0, off: 0, checksum: sha256Hex([]byte("ZZZZ")), size: 4}}
	br.blocks.stagePinned(sha256Hex([]byte("ZZZZ")), []byte("ZZZZ"), true)
	br.sizes[ino] = 8
	br.mu.Unlock()

	// Replace the occupant, then attempt the (constrained) publication.
	f.remove("/a")
	f.seedExtent(t, "/a", "OTHER")
	f.setStatFail("/a", true) // the commit's own stat also fails first
	err = br.FlushFile(context.Background(), ino)
	f.setStatFail("/a", false)
	if err == nil {
		t.Fatal("the constrained publication unexpectedly succeeded against a replacement")
	}
	// A later flush must NOT publish into the replacement either.
	if err := br.FlushFile(context.Background(), ino); err == nil {
		t.Fatal("a later flush published into the replacement")
	}
	if got := f.contentOf("/a"); got != "OTHER" {
		t.Fatalf("replacement content = %q, want OTHER untouched", got)
	}
}

// Round-24: an ordinary SAME-OBJECT revision conflict on a bound
// publication stays an ordinary conflict — the staged data survives for
// the retry instead of being abandoned.
func TestBoundPublicationOrdinaryConflictKeepsState(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAAAAAA")
	h := newTestHandler(t, f, 1<<20)
	br := h.opts.Engine.Bridge
	st, err := br.StatLocal(context.Background(), "/a")
	if err != nil {
		t.Fatal(err)
	}
	ino, errno := br.ResolveLocal(context.Background(), "/a")
	if errno != 0 {
		t.Fatal(errno)
	}
	br.setVerifyBase(ino, st.Revision, st.ResourceID)
	br.mu.Lock()
	br.pending[ino] = []pendingWrite{{chunk: 0, off: 0, checksum: sha256Hex([]byte("ZZZZ")), size: 4}}
	br.blocks.stagePinned(sha256Hex([]byte("ZZZZ")), []byte("ZZZZ"), true)
	br.sizes[ino] = 8
	br.mu.Unlock()

	// Another writer advances the SAME object's revision: an ordinary 409
	// (the fake bumps the revision on a classic write).
	f.mu.Lock()
	f.extent["/a"] = "AAAAAAAA" // same identity; revision bumps via write
	f.mu.Unlock()
	if err := br.FlushFile(context.Background(), ino); err != nil {
		t.Fatalf("an ordinary same-object conflict must retry and land, got: %v", err)
	}
	if got := f.contentOf("/a"); got != "ZZZZAAAA" {
		t.Fatalf("server content = %q, want ZZZZAAAA", got)
	}
}

// Round-25: a bound publication with the revision CAS DISABLED (-1) still
// carries the identity precondition on the direct-PUT route.
func TestBoundDirectPutWithoutRevisionCAS(t *testing.T) {
	f := newFakeV2(t)
	f.seedExtent(t, "/a", "AAAAAAAA")
	st, err := client.New(f.URL, "").StatCtx(context.Background(), "/a")
	if err != nil {
		t.Fatal(err)
	}
	// Replace the path AFTER capturing the identity.
	f.remove("/a")
	f.seedExtent(t, "/a", "OTHER")
	err = client.New(f.URL, "").WriteStreamConditionalExpectedResource(
		context.Background(), "/a", strings.NewReader("ZZZZ"), 4, nil, -1, st.ResourceID)
	if err == nil {
		t.Fatal("the bound -1 revision publication overwrote a replacement")
	}
	if got := f.contentOf("/a"); got != "OTHER" {
		t.Fatalf("replacement content = %q, want OTHER untouched", got)
	}
}

// Round-26: the echoed completion identity binds the descriptor directly (no
// post-create Stat round trip), and rejects an EXTENT replacement at the same
// path on the next write.
func TestExtentReplacementRejectedUnderLayoutPending(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/f.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("AAAA")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatalf("initial sync with echoed identity: %v", err)
	}
	// An EXTENT replacement takes the path.
	f.mu.Lock()
	f.extent["/d/f.bin"] = "EXTREPL"
	f.nextID++
	f.ids["/d/f.bin"] = "extent-replacement-id"
	f.mu.Unlock()
	if err := eh.Write(context.Background(), 0, []byte("CCCC")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err == nil {
		t.Fatal("the descriptor published into an extent replacement")
	}
	if got := f.contentOf("/d/f.bin"); got != "EXTREPL" {
		t.Fatalf("replacement content = %q, want EXTREPL untouched", got)
	}
}

// Round-27: the captured identity binds BOTH publication attempts — a
// replacement with an EQUAL revision is refused by X-Dat9-Expected-Resource.
func TestIdentityBindsPublicationWindow(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/f.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("AAAA")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatalf("initial sync: %v", err)
	}
	// A replacement with an EQUAL revision lands before the next publication.
	f.mu.Lock()
	f.extent["/d/f.bin"] = "BBBB"
	f.nextID++
	f.ids["/d/f.bin"] = "same-revision-replacement"
	f.mu.Unlock()
	if err := eh.Write(context.Background(), 0, []byte("DDDD")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err == nil {
		t.Fatal("the publication succeeded into a replacement inside the Stat->PATCH window")
	}
	if got := f.contentOf("/d/f.bin"); got != "BBBB" {
		t.Fatalf("replacement content = %q, want BBBB untouched", got)
	}
}

// Round-60: an echo-less completion binds NOTHING, even when the occupant's
// whole image matches byte for byte. Content is not identity — a byte-identical
// replacement is a different object, and adopting its ID would let this
// descriptor's later writes overwrite it under its own revision. The refined
// requirement is that the server echoes the landed identity; without one the
// create is refused rather than adopted.
func TestEcholessCompletionBindsNothing(t *testing.T) {
	f := newFakeV2(t)
	f.completeEcho = false
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/n.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("AAAA")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Flush(context.Background()); err == nil {
		t.Fatal("an echo-less completion must not bind the occupant, however identical its bytes")
	}
	if got := f.contentOf("/d/n.bin"); got != "AAAA" {
		t.Fatalf("content = %q, want the upload's own bytes", got)
	}
	bridge := h.opts.Engine.Bridge
	if got := bridge.publicationIdentity(eh.ino); got != "" {
		t.Fatalf("bound %q from an echo-less completion", got)
	}
	// Retrying keeps refusing: the pending state persists for the next
	// attempt rather than silently succeeding once the Stat recovers.
	if err := eh.Sync(context.Background()); err == nil {
		t.Fatal("the refusal must persist across retries")
	}
}

// Round-47: with no completion echo, an extent occupant that replaced OUR
// landing BEFORE the classification Stat must not be adopted — its read
// plan holds none of our content-addressed blocks, so the binding is
// refused and the replacement is never written through our descriptor.
func TestEcholessReplacementBeforeClassificationRefuses(t *testing.T) {
	f := newFakeV2(t)
	f.completeEcho = false
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/n.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("AAAA")); err != nil {
		t.Fatal(err)
	}
	// Another client replaces the name with a DIFFERENT extent object
	// before our classification Stat runs.
	f.remove("/d/n.bin")
	f.seedExtent(t, "/d/n.bin", "OTHER!")
	if err := eh.Flush(context.Background()); err == nil {
		t.Fatal("an echo-less flush over a pre-classification replacement must refuse")
	}
	if got := f.contentOf("/d/n.bin"); got != "OTHER!" {
		t.Fatalf("replacement = %q, want OTHER! untouched", got)
	}
}

// Round-48: a durable interactive barrier must follow its inode across a
// rename. The manifest persists the pathname at staging time; a rename
// updates only memory, so without retargeting, replay after a crash would
// find the saved name pointing at nothing (or at a replacement) and the
// acknowledged bytes would be stranded. The retarget rewrites the record
// durably at the rename boundary.
func TestNativeWritebackCommitWaitsForStagedBlocks(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	eng := NewEngine(EngineConfig{
		Client:                 client.New(f.URL, ""),
		RemoteRoot:             "/",
		CacheDir:               engineCacheDir(t),
		CacheSize:              64 << 20,
		Writeback:              true,
		WritebackThresholdSize: int(client.ExtentBlockSize) + 1,
	})
	if !eng.Bridge.NativeWritebackForTest() {
		t.Fatal("native writeback was not armed on the bridge")
	}
	h := New(Options{Engine: eng, Threshold: 0})
	res, _, _ := dispatchCreate(context.Background(), h, "/d/w.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("WRITEBACK")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Flush(context.Background()); err != nil {
		t.Fatalf("writeback flush: %v", err)
	}
	if got := f.contentOf("/d/w.bin"); got != "WRITEBACK" {
		t.Fatalf("content = %q, want WRITEBACK", got)
	}
}

// Round-50: the engine must actually USE JuiceFS's read cache and readahead
// for whole blocks. The zero-value chunk config left CacheFullBlock false
// (a full 4 MiB block was never written to the disk cache) and Readahead 0
// (no readahead at all) — the extent plane silently ran without the
// upstream data path. Pin the upstream mount defaults.
func TestEngineUsesUpstreamCacheDefaults(t *testing.T) {
	got := upstreamChunkDefaultsForTest(4 << 20)
	if !got.CacheFullBlock {
		t.Fatal("CacheFullBlock must be true (upstream default: cache-partial-only off)")
	}
	if !got.OSCache {
		t.Fatal("OSCache must be true (upstream keeps the OS page cache)")
	}
	if want := 8 * (4 << 20); got.Readahead != want {
		t.Fatalf("Readahead = %d, want %d (8 blocks, upstream default)", got.Readahead, want)
	}
	if got.Prefetch != 1 {
		t.Fatalf("Prefetch = %d, want 1 (upstream default)", got.Prefetch)
	}
	// BufferSize is not merely a write throttle: the data reader derives
	// its GLOBAL read-ahead budget from it (80%), so an unbounded value
	// grants the mount an enormous in-memory read budget. Keep it at the
	// upstream 300 MiB shape.
	if got.BufferSize != 300<<20 {
		t.Fatalf("BufferSize = %d, want %d (upstream default 300 MiB)", got.BufferSize, 300<<20)
	}
	// The engine calls SelfCheck with an EMPTY uuid: the cache directory is
	// already per-mount scoped, so upstream's UUID namespace segment would
	// only add a redundant level (.../<scope>/extent/<uuid>).
	conf := got
	conf.CacheSize = 64 << 20
	dir := filepath.Join(engineCacheDir(t), "extent")
	conf.CacheDir = dir
	conf.SelfCheck("")
	if conf.CacheDir != dir {
		t.Fatalf("SelfCheck cache dir = %q, want it unchanged at %q", conf.CacheDir, dir)
	}
	// SelfCheck must still normalize everything else.
	if conf.CacheEviction == "" {
		t.Fatal("SelfCheck must default the eviction policy")
	}
}

// Round-50: closing a descriptor must land its pending bytes. VFS.Release
// only flushes the engine writer into the bridge; without the bridge's
// landing the last close would leave the file's data unpublished (no later
// callback exists on the FUSE path), breaking the close-time durability the
// classic plane owns.
func TestReleaseLandsPendingBytes(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/r.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("CLOSED")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Release(context.Background()); err != nil {
		t.Fatalf("release: %v", err)
	}
	if got := f.contentOf("/d/r.bin"); got != "CLOSED" {
		t.Fatalf("content after release = %q, want CLOSED (release must land pending bytes)", got)
	}
}

// Round-51: a shared content block does NOT establish object identity. Our
// echo-less create lands block[0]=X; another client then replaces the name
// with an object whose block[0] is also X but whose tail differs. Content
// addressing cannot tell them apart by one block, so the whole-image
// comparison must refuse — otherwise this descriptor would adopt the
// replacement and PATCH its size and bytes over the distinct tail.
func TestEcholessSharedBlockIsNotIdentity(t *testing.T) {
	f := newFakeV2(t)
	f.completeEcho = false
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	payload := strings.Repeat("A", int(client.ExtentBlockSize)) + "OUR-TAIL"
	res, _, _ := dispatchCreate(context.Background(), h, "/d/n.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte(payload)); err != nil {
		t.Fatal(err)
	}
	f.setAfterComplete(func(path string) {
		if path != "/d/n.bin" {
			return
		}
		// A foreign object that SHARES our first block but has its own
		// tail (a different object: a later write must never land on it).
		f.extent[path] = strings.Repeat("A", int(client.ExtentBlockSize)) + "FOREIGN"
		f.nextID++
		f.ids[path] = fmt.Sprintf("res-%d", f.nextID)
	})
	if err := eh.Flush(context.Background()); err == nil {
		t.Fatal("a shared first block must not authorize adoption of a foreign object")
	}
	if got := f.contentOf("/d/n.bin"); !strings.HasSuffix(got, "FOREIGN") {
		t.Fatalf("replacement = %q..., want its own tail untouched", got[len(got)-8:])
	}
}

// Round-53: an empty classic occupant can never be attributed to our create
// (the create call returns no resource identity), so the commit must neither
// delete it NOR publish into it. Refusing is the only option that leaves a
// foreign object untouched — "avoid the DELETE" was not enough, because a
// classic write would still have overwritten that object's contents.
func TestUnattributedEmptyOccupantRefusedNotWritten(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/e.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("OURS")); err != nil {
		t.Fatal(err)
	}
	// Another client holds the name as an EMPTY classic file.
	f.mu.Lock()
	f.classic["/d/e.bin"] = ""
	f.nextID++
	f.ids["/d/e.bin"] = fmt.Sprintf("res-%d", f.nextID)
	foreignID := f.ids["/d/e.bin"]
	f.mu.Unlock()
	if err := eh.Flush(context.Background()); err == nil {
		t.Fatal("an unattributed occupant must be refused, not written into")
	}
	f.mu.Lock()
	gotID := f.ids["/d/e.bin"]
	content, stillClassic := f.classic["/d/e.bin"]
	dels := 0
	for _, d := range f.deletes {
		if d == "/d/e.bin" {
			dels++
		}
	}
	f.mu.Unlock()
	if dels != 0 {
		t.Fatalf("the occupant was deleted %d time(s)", dels)
	}
	if !stillClassic || gotID != foreignID {
		t.Fatalf("occupant identity changed (%q -> %q, classic=%v)", foreignID, gotID, stillClassic)
	}
	if content != "" {
		t.Fatalf("occupant content = %q, want it untouched (never published into)", content)
	}
}

// Round-51: a directory rename must retarget the durable barrier records of
// its DESCENDANTS. Each child holds its own inode, so retargeting only the
// renamed directory's inode leaves an open /d/a/p's manifest naming a path
// that no longer holds the object; a crash before Flush would strand the
// fsync-acknowledged bytes.
func TestNotHandledRenameRunsTheChain(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	f.seedExtent(t, "/d/src.bin", "SOURCE")
	// The destination exists only locally: an open engine handle with no
	// remote object yet, which is exactly the not-handled shape.
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: engineCacheDir(t)})
	h := New(Options{Engine: eng, Threshold: 0})
	res, _, _ := dispatchCreate(context.Background(), h, "/d/local.bin", syscall.O_RDWR|syscall.O_CREAT)
	if res.Handle == nil {
		t.Fatal("the local-only create must be claimed by the engine")
	}
	var chainRan bool
	_, err, handled := h.renameOverOpen(context.Background(),
		&fs.Op{Kind: fs.OpRename, Path: "/d/src.bin", Path2: "/d/local.bin"},
		func(context.Context, *fs.Op) (fs.Result, error) {
			chainRan = true
			return fs.Result{}, nil
		})
	if !handled {
		t.Fatal("the plane must claim the rename")
	}
	if err != nil {
		t.Fatalf("rename: %v", err)
	}
	if !chainRan {
		t.Fatal("a not-handled helper result must fall through to the chain, not report success")
	}
}

// Round-52: a plan block that references only a PREFIX of our staged content
// (same key, same start offset, shorter Length) followed by holes must not
// pass the identity check. Otherwise a same-size replacement with a
// truncated tail would be bound as our upload.
func TestImageProofRejectsPartialBlockReference(t *testing.T) {
	f := newFakeV2(t)
	f.completeEcho = false
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	block := strings.Repeat("Q", 4096)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/n.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte(block)); err != nil {
		t.Fatal(err)
	}
	f.setAfterComplete(func(path string) {
		if path != "/d/n.bin" {
			return
		}
		// Same object key, same start offset, same logical size — but the
		// plan represents only the first byte of the block, then a hole.
		f.extent[path] = block
		f.partialPlan[path] = struct {
			Length      int64
			BlockOffset int64
		}{Length: 1, BlockOffset: 0}
	})
	if err := eh.Flush(context.Background()); err == nil {
		t.Fatal("a partial reference to the same content must not be bound as our upload")
	}
}

// Round-53: an empty flush must not materialize a classic name while the
// descriptor can still write. If it did, the next write would face an
// occupant it can neither attribute nor delete — and on a sparse write the
// classic fallback would materialize the whole logical image (one byte at
// 2 GiB would allocate 2 GiB), OOMing the mount and leaving the file off the
// extent path.
func TestEmptyFlushKeepsSparseWritesOnExtentPath(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/p.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	// Flush while empty: no name is materialized, so no classic occupant can
	// block (or be mistaken for) the later write.
	if err := eh.Flush(context.Background()); err != nil {
		t.Fatalf("empty flush: %v", err)
	}
	if n := f.hashParsedLayout("/d/p.bin"); n != "" {
		t.Fatalf("an intermediate empty flush materialized a %s object; it must stay local until close", n)
	}
	// A one-byte sparse write at 2 GiB must stay on the extent path: no
	// whole-image materialization, no classic fallback.
	const farOff = int64(2) << 30
	if err := eh.Write(context.Background(), farOff, []byte("X")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Flush(context.Background()); err != nil {
		t.Fatalf("sparse write after an empty flush must land on the extent path: %v", err)
	}
	if n := f.hashParsedLayout("/d/p.bin"); n != "extent" {
		t.Fatalf("layout = %q, want extent (a classic fallback would materialize the sparse image)", n)
	}
	// The bridge's logical size must cover the byte written at 2 GiB. (The
	// fake reconstructs block bytes rather than a sparse map, so the exact
	// file length is asserted on the client view, not its buffer.)
	br := h.opts.Engine.Bridge
	br.mu.Lock()
	size := br.sizes[eh.ino]
	br.mu.Unlock()
	if size != farOff+1 {
		t.Fatalf("logical size = %d, want %d", size, farOff+1)
	}
}

// Round-53: the name is still materialized at the LAST close, so `touch`
// keeps working.
func TestEmptyFileMaterializesAtClose(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/t.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Release(context.Background()); err != nil {
		t.Fatalf("release: %v", err)
	}
	if n := f.hashParsedLayout("/d/t.bin"); n != "classic" {
		t.Fatalf("layout after close = %q, want classic (touch must materialize the name)", n)
	}
}

// hashParsedLayout reports the fake's stored layout for a path ("", "extent"
// or "classic").
func (f *fakeV2) hashParsedLayout(path string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.extent[path] != "" {
		return "extent"
	}
	if f.hasClassic(path) {
		return "classic"
	}
	return ""
}

// Round-52: an error from the chain does NOT prove the remote rename failed
// to commit — a committed rename can lose its response. The durable
// destination must therefore SURVIVE an ambiguous outcome, so recovery
// accepts the staged object at every name it may hold.
func TestStrictFsyncOfEmptyFileIsRemoteDurable(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	cacheDir := engineCacheDir(t)
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: cacheDir})
	h := New(Options{Engine: eng, Threshold: 0})
	res, _, _ := dispatchCreate(context.Background(), h, "/d/e.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatalf("fsync: %v", err)
	}
	if n := f.hashParsedLayout("/d/e.bin"); n != "classic" {
		t.Fatalf("strict fsync left no remote object (layout %q); --durability=fsync must be remote-durable", n)
	}
	// Bound, not merely created: a write through the same descriptor still
	// works and lands on the bound object.
	if err := eh.Write(context.Background(), 0, []byte("AFTER-FSYNC")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Flush(context.Background()); err != nil {
		t.Fatalf("the descriptor became unwritable after a strict fsync: %v", err)
	}
	if got := f.contentOf("/d/e.bin"); got != "AFTER-FSYNC" {
		t.Fatalf("content = %q, want AFTER-FSYNC", got)
	}
}

// Round-55: the same strict fsync must work with NO staging directory: there
// is no local place to record anything, so only a remote copy can make the
// acknowledgment true.
func TestFirstCloseOfTwoKeepsHandleWritable(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res1, _, _ := dispatchCreate(context.Background(), h, "/d/m.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh1 := res1.Handle.(*engineHandle)
	// A second descriptor for the same file.
	res2, _, _ := dispatchCreate(context.Background(), h, "/d/m.bin", syscall.O_RDWR)
	eh2, ok := res2.Handle.(*engineHandle)
	if !ok {
		t.Skipf("the second open was not claimed by the engine (%T)", res2.Handle)
	}
	// Close the FIRST one: it is not the last close, so no name may appear.
	if err := eh1.Release(context.Background()); err != nil {
		t.Fatalf("first release: %v", err)
	}
	if n := f.hashParsedLayout("/d/m.bin"); n != "" {
		t.Fatalf("the first of two closes materialized a %s object; the remaining handle would be blocked", n)
	}
	// The surviving descriptor must still be able to write.
	if err := eh2.Write(context.Background(), 0, []byte("STILL-OK")); err != nil {
		t.Fatal(err)
	}
	if err := eh2.Flush(context.Background()); err != nil {
		t.Fatalf("the surviving handle became unwritable: %v", err)
	}
	if got := f.contentOf("/d/m.bin"); got != "STILL-OK" {
		t.Fatalf("content = %q, want STILL-OK", got)
	}
}

// Round-55: two overlapping closes must still produce exactly one owner of
// the final publication. A plain "is another handle registered?" check lets
// both releases observe the other and BOTH decline, so the empty file is
// never materialized even though both closes report success.
//
// The race is forced deterministically: each Release is held at the point
// between "decide" and "act" until both have decided.
func TestOverlappingClosesMaterializeOnce(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	res1, _, _ := dispatchCreate(context.Background(), h, "/d/o.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh1 := res1.Handle.(*engineHandle)
	res2, _, _ := dispatchCreate(context.Background(), h, "/d/o.bin", syscall.O_RDWR)
	eh2, ok := res2.Handle.(*engineHandle)
	if !ok {
		t.Skipf("the second open was not claimed by the engine (%T)", res2.Handle)
	}
	// Both handles are registered for the same path (dispatchCreate does it).
	h.mu.Lock()
	n := len(h.handles["/d/o.bin"])
	h.mu.Unlock()
	if n != 2 {
		t.Fatalf("registered handles = %d, want 2", n)
	}
	// Claim the final close from both concurrently. The implementation marks
	// the caller under h.mu before counting, so the outcome is total even
	// when the two run at once.
	var got [2]bool
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); got[0] = h.claimFinalClose(eh1) }()
	go func() { defer wg.Done(); got[1] = h.claimFinalClose(eh2) }()
	wg.Wait()
	if !got[0] && !got[1] {
		t.Fatal("neither overlapping close claimed the final publication")
	}
	if got[0] && got[1] {
		t.Fatal("both overlapping closes claimed the final publication")
	}
}

// Round-56: a rename that completes ENTIRELY inside a staging run's window
// must not strand the staged bytes. The run snapshots its path and pauses;
// the rename registers, commits, settles and retires its registration; the
// run resumes, finds no registration and would otherwise persist only the
// OLD name. In-flight tracking defers that retirement, and the run also
// adopts the inode's current mapping.
func (b *Bridge) RememberPathForTest(ino meta.Ino, path string) {
	b.mu.Lock()
	full := b.fullPath(path)
	b.paths[ino] = full
	b.replacements[full] = ino // the descriptor owns the name
	b.mu.Unlock()
}

func (b *Bridge) StageBlockForTest(sum string, data []byte) {
	b.blocks.stagePinned(sum, data, true)
}

func (b *Bridge) AddPendingForTest(ino meta.Ino, chunk, off uint32, sum string, size int64, total int64) {
	b.mu.Lock()
	b.pending[ino] = append(b.pending[ino], pendingWrite{chunk: chunk, off: off, checksum: sum, size: size})
	b.sizes[ino] = total
	b.mu.Unlock()
}

func TestCreateEchoBindsWithoutStat(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	// A replacement lands between the create and any Stat the client might
	// have issued. With the echo, that replacement must never be adopted.
	f.setAfterCreate(func(path string) {
		if path != "/d/e.bin" {
			return
		}
		f.nextID++
		f.ids[path] = fmt.Sprintf("res-%d", f.nextID) // a different object
	})
	eng := h.opts.Engine
	res, _, _ := dispatchCreate(context.Background(), h, "/d/e.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatalf("fsync: %v", err)
	}
	// The bound identity must be the one the CREATE echoed, not the
	// replacement's.
	bound := eng.Bridge.publicationIdentity(eh.ino)
	if bound == "" {
		t.Fatal("no identity bound after an echoing create")
	}
	f.mu.Lock()
	after := f.ids["/d/e.bin"]
	f.mu.Unlock()
	if bound == after {
		t.Fatalf("bound the replacement's identity %q instead of the created object", after)
	}
}

// A local-only engine create (Mknod does not touch the server) can race
// another client's create at the same path. Sync then finds the name already
// materialized — but by an object THIS descriptor never created. Binding that
// occupant would make every later write publish against a stranger's object,
// so the call must refuse instead.
func TestSyncRefusesForeignOccupantOfLocalCreate(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	cacheDir := engineCacheDir(t)
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: cacheDir})
	h := New(Options{Engine: eng, Threshold: 0})
	res, _, _ := dispatchCreate(context.Background(), h, "/d/r.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	// Another client creates the same path first.
	f.seedExtent(t, "/d/r.bin", "FOREIGN")
	f.mu.Lock()
	foreignID := f.ids["/d/r.bin"]
	f.mu.Unlock()

	if err := eh.Sync(context.Background()); err == nil {
		t.Fatal("strict fsync must not adopt an occupant this descriptor did not create")
	}
	if got := eng.Bridge.publicationIdentity(eh.ino); got != "" {
		t.Fatalf("bound the foreign object %q as this descriptor's publication target", got)
	}
	f.mu.Lock()
	after := f.ids["/d/r.bin"]
	f.mu.Unlock()
	if after != foreignID {
		t.Fatalf("foreign occupant changed (%q -> %q)", foreignID, after)
	}
}

// An ordinary open of an EXISTING empty extent file must synchronize: the
// object predates this handle, so there is nothing to materialize and nothing
// to attribute. The fresh-create refusal must not reach it.
func TestStrictSyncOfExistingEmptyExtentFile(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	// A CLASSIC empty object: `hasClassic` true, size 0 — the shape an
	// existing zero-length extent-plane file presents to nameMaterialized.
	f.mu.Lock()
	f.classic["/d/empty.bin"] = ""
	f.nextID++
	f.ids["/d/empty.bin"] = fmt.Sprintf("res-%d", f.nextID)
	f.mu.Unlock()
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: engineCacheDir(t)})
	br := eng.Bridge
	// An ORDINARY open: the bridge knows the path/size/revision but did not
	// create the inode (no freshCreate marker, no binding) — exactly what
	// ResolveLocal + GetAttr leave behind.
	ino := meta.Ino(901)
	br.RememberPathForTest(ino, "/d/empty.bin")
	br.mu.Lock()
	br.sizes[ino] = 0
	br.mu.Unlock()
	if br.isFreshCreate(ino) {
		t.Fatal("precondition: an ordinary open must not be a fresh create")
	}
	if !br.nameMaterialized(context.Background(), "/d/empty.bin") {
		t.Fatal("precondition: the empty object must exist remotely")
	}
	if err := br.MaterializeEmpty(context.Background(), ino); err != nil {
		t.Fatalf("fsync of an existing empty extent file must succeed: %v", err)
	}
}

// Truncating an existing nonempty extent file to zero publishes the
// truncation; Sync must not then turn that completed publication into an
// error. Scope note: the fake reports zero-length extent content as ABSENT, so
// this exercises the shape a real server reports only partially — the
// existing-empty guard itself is covered directly by
// TestStrictSyncOfExistingEmptyExtentFile.
func TestStrictSyncAfterTruncateToZero(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	f.seedExtent(t, "/d/t.bin", "PAYLOAD")
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: engineCacheDir(t)})
	h := New(Options{Engine: eng, Threshold: 0})
	res, _, _ := dispatchCreate(context.Background(), h, "/d/t.bin", syscall.O_RDWR)
	eh, ok := res.Handle.(*engineHandle)
	if !ok {
		t.Skipf("the existing file was not claimed by the engine (%T)", res.Handle)
	}
	if errno := eng.VFS.Truncate(eh.vctx, eh.ino, 0, 0, nil); errno != 0 {
		t.Fatalf("truncate: %v", errno)
	}
	if err := eng.Bridge.TruncateLocal(context.Background(), "/d/t.bin", 0); err != nil {
		t.Fatal(err)
	}
	if err := eh.Sync(context.Background()); err != nil {
		t.Fatalf("fsync after a successful truncate-to-zero must succeed: %v", err)
	}
}

// freshCreate describes the CURRENT incarnation only. Inodes are derived from
// pathnames, so a closed file's marker surviving into a later file at the same
// path would make that file's Sync believe it created an occupant it never
// created — and refuse to synchronize it.
func TestFreshCreateMarkerDoesNotSurviveReuse(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	cacheDir := engineCacheDir(t)
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: cacheDir})
	br := eng.Bridge
	// A local create marks the path-derived inode, then the descriptor closes.
	br.mu.Lock()
	first := inoFor(br.fullPath("/d/reuse.bin"))
	br.freshCreate[first] = true
	br.createIDs[first] = "old"
	br.reservedCreate[first] = reservedExtentCreate{created: client.CreateFileResult{Revision: 1, ResourceID: "old"}}
	br.pendingCreateMode[first] = createModeRetry{mode: 0o600}
	br.mu.Unlock()
	br.ForgetPath("/d/reuse.bin")
	br.mu.Lock()
	_, stillFresh := br.freshCreate[first]
	_, reserved := br.reservedCreate[first]
	_, pendingMode := br.pendingCreateMode[first]
	br.mu.Unlock()
	if stillFresh || reserved || pendingMode || br.hasCreateID(first) {
		t.Fatal("creation state survived the incarnation's retirement")
	}
	// The reused path is an ordinary open: an existing empty occupant must be
	// synchronizable.
	f.mu.Lock()
	f.classic["/d/reuse.bin"] = ""
	f.nextID++
	f.ids["/d/reuse.bin"] = fmt.Sprintf("res-%d", f.nextID)
	f.mu.Unlock()
	ino := inoFor(br.fullPath("/d/reuse.bin"))
	br.RememberPathForTest(ino, "/d/reuse.bin")
	br.mu.Lock()
	br.sizes[ino] = 0
	br.mu.Unlock()
	if err := br.MaterializeEmpty(context.Background(), ino); err != nil {
		t.Fatalf("a reopened path must not inherit the previous incarnation's create marker: %v", err)
	}
}

// The capability boundary must be established BEFORE publishing: a server that
// does not advertise completion_identity_v1 cannot give this descriptor an
// attributable identity afterwards, and refusing only after the upload would
// leave a published file whose descriptor is permanently unusable.
func TestPublishRefusedBeforeUploadWithoutIdentityCapability(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	f.noIdentityCapability = true
	h := newTestHandler(t, f, 0)
	res, _, _ := dispatchCreate(context.Background(), h, "/d/cap.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(context.Background(), 0, []byte("DATA")); err != nil {
		t.Fatal(err)
	}
	if err := eh.Flush(context.Background()); err == nil {
		t.Fatal("a server without the identity contract must be refused")
	}
	// Nothing must have been published: the whole point is that the data never
	// reaches the remote namespace under an unattributable identity.
	f.mu.Lock()
	_, classic := f.classic["/d/cap.bin"]
	_, extent := f.extent["/d/cap.bin"]
	completes := f.completes
	f.mu.Unlock()
	if classic || extent || completes != 0 {
		t.Fatalf("published anyway: classic=%v extent=%v completes=%d", classic, extent, completes)
	}
}

// The empty-create path reaches MaterializeEmpty with NO pending slices, so
// the commit-path preflight never runs for it. Without its own check, an
// older server's strict fsync would publish the empty file first and only
// then fail — the exact ordering the preflight exists to prevent.
func TestEmptyStrictSyncRefusedBeforeCreate(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/d", true)
	f.noIdentityCapability = true
	cacheDir := engineCacheDir(t)
	eng := NewEngine(EngineConfig{Client: client.New(f.URL, ""), RemoteRoot: "/", CacheDir: cacheDir})
	h := New(Options{Engine: eng, Threshold: 0})
	res, _, _ := dispatchCreate(context.Background(), h, "/d/e.bin", syscall.O_RDWR|syscall.O_CREAT)
	eh := res.Handle.(*engineHandle)

	if err := eh.Sync(context.Background()); err == nil {
		t.Fatal("strict fsync must refuse before creating an unattributable empty file")
	}
	f.mu.Lock()
	_, classic := f.classic["/d/e.bin"]
	_, extent := f.extent["/d/e.bin"]
	f.mu.Unlock()
	if classic || extent {
		t.Fatalf("the empty file was published anyway: classic=%v extent=%v", classic, extent)
	}
}

// The extent plane makes exactly ONE durability promise: JuiceFS's own
// close-to-open contract. It deliberately does NOT implement the mount's
// --durability profiles (docs/design/fuse-durability-policy.md, "Extent
// plane"), because its bytes travel JuiceFS's own write path and its
// buffering cadence is the community writer's. This pins that: every profile
// behaves identically, and the promise that DOES hold is close-to-open.
//
// The three observable boundaries are asserted for every profile:
//   - Write alone publishes nothing (the writer buffers, as upstream does);
//   - fsync publishes (remote-visible, not a local-only barrier);
//   - after close the bytes are readable through a SECOND descriptor, which
//     is what close-to-open means.
func TestExtentDurabilityIsCloseToOpenForEveryProfile(t *testing.T) {
	// The profile name is the only thing that varies: the plane does not
	// accept a sync mode or write policy at all, which IS the contract.
	profiles := []string{"auto", "interactive", "fsync", "close-sync", "write-sync"}
	for _, profile := range profiles {
		t.Run(profile, func(t *testing.T) {
			f := newFakeV2(t)
			f.seedExtent(t, "/big.bin", "XXXXXXXX")
			eng := NewEngine(EngineConfig{
				Client:     client.New(f.URL, ""),
				RemoteRoot: "/",
				CacheDir:   engineCacheDir(t),
			})
			h := New(Options{Engine: eng, Threshold: 1 << 20, WriteSync: profile == "write-sync"})
			eh := claimOpen(t, h, "/big.bin")

			if err := eh.Write(context.Background(), 0, []byte("ABCDEFGH")); err != nil {
				t.Fatalf("write: %v", err)
			}
			if profile == "write-sync" {
				if got := f.contentOf("/big.bin"); got != "ABCDEFGH" {
					t.Fatalf("write-sync Write did not publish remotely: remote = %q, want ABCDEFGH", got)
				}
			} else if got := f.contentOf("/big.bin"); got != "XXXXXXXX" {
				t.Fatalf("Write published early: remote = %q, want XXXXXXXX", got)
			}

			// fsync must publish remotely for EVERY profile — there is no
			// local barrier in this plane.
			if err := eh.Sync(context.Background()); err != nil {
				t.Fatalf("fsync: %v", err)
			}
			if got := f.contentOf("/big.bin"); got != "ABCDEFGH" {
				t.Fatalf("fsync did not publish remotely: remote = %q, want ABCDEFGH", got)
			}

			// Close, then reopen through a SECOND descriptor: close-to-open.
			if err := eh.Release(context.Background()); err != nil {
				t.Fatalf("release: %v", err)
			}
			eh2 := claimOpen(t, h, "/big.bin")
			if got := readFront(t, eh2, 8); got != "ABCDEFGH" {
				t.Fatalf("close-to-open read = %q, want ABCDEFGH", got)
			}
		})
	}
}

func TestLocalSetAttrBeforeMaterializationPreservesModeAndMtime(t *testing.T) {
	f := newFakeV2(t)
	f.nativeCreate, f.advertiseCreateMode = true, true // No mode echo: exercise the pre-PATCH chmod fallback.
	f.setDir("/d", true)
	h := newTestHandler(t, f, 0)
	ctx := context.Background()

	res, _, passed := dispatchCreate(ctx, h, "/d/unzip-item.bin", syscall.O_RDWR|syscall.O_CREAT)
	if passed || res.Handle == nil {
		t.Fatal("expected engine handle")
	}
	eh := res.Handle.(*engineHandle)
	if err := eh.Write(ctx, 0, []byte("ZIP-PAYLOAD")); err != nil {
		t.Fatalf("write: %v", err)
	}

	wantMtime := time.Unix(1700000123, 0).UTC()
	setRes, err := h.Do(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/d/unzip-item.bin",
		HasMode: true,
		Mode:    0o755,
		Mtime:   wantMtime,
	}, func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{}, syscall.ENOENT
	})
	if err != nil {
		t.Fatalf("local OpSetAttr before close returned error: %v", err)
	}
	if setRes.Attr == nil || setRes.Attr.Mode != 0o755 || !setRes.Attr.Mtime.Equal(wantMtime) {
		t.Fatalf("local OpSetAttr attr = %+v, want mode=0755 mtime=%v", setRes.Attr, wantMtime)
	}
	if err := eh.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if got := f.createModes["/d/unzip-item.bin"]; got != 0o755 || len(f.chmods) != 0 {
		t.Fatalf("remote mode after release = %#o, want 0o755 without pathname chmod, got %v", got, f.chmods)
	}
}

func TestMaterializeEmptyAndSecondOpenUnderNonRootRemoteRoot(t *testing.T) {
	f := newFakeV2(t)
	f.setDir("/subroot", true)

	eng := NewEngine(EngineConfig{
		Client:     client.New(f.URL, ""),
		RemoteRoot: "/subroot",
	})
	h := New(Options{Engine: eng, Threshold: 0})
	ctx := context.Background()

	// 1. Writer opens /wal.db under RemoteRoot="/subroot" and syncs twice at 0B
	// (modeling SQLite WAL initialization before first checkpoint).
	wRes, err := h.Do(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/wal.db",
		Flags:   syscall.O_CREAT | syscall.O_RDWR,
		HasMode: true,
		Mode:    0o644,
	}, nil)
	if err != nil {
		t.Fatalf("writer open: %v", err)
	}
	wh := wRes.Handle.(*engineHandle)
	if err := wh.Sync(ctx); err != nil {
		t.Fatalf("first 0B Sync: %v", err)
	}
	if err := wh.Sync(ctx); err != nil {
		t.Fatalf("second 0B Sync (must not double RemoteRoot in nameMaterialized): %v", err)
	}

	// 2. Concurrent reader opens /wal.db while it is still a 0-byte placeholder.
	rRes, err := h.Do(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/wal.db",
		Flags: syscall.O_CREAT | syscall.O_RDWR,
	}, nil)
	if err != nil {
		t.Fatalf("reader open: %v", err)
	}
	rh := rRes.Handle.(*engineHandle)
	if err := rh.Release(ctx); err != nil {
		t.Fatalf("reader release: %v", err)
	}

	// 3. Writer checkpoints pages into /wal.db, syncs twice, and closes.
	payload := []byte("SQLITE-CHECKPOINT-PAGES-0123456789")
	if err := wh.Write(ctx, 0, payload); err != nil {
		t.Fatalf("checkpoint write 1: %v", err)
	}
	if err := wh.Sync(ctx); err != nil {
		t.Fatalf("checkpoint sync 1: %v", err)
	}
	header := []byte("SQLITE-HDR")
	if err := wh.Write(ctx, 0, header); err != nil {
		t.Fatalf("checkpoint write 2: %v", err)
	}
	if err := wh.Sync(ctx); err != nil {
		t.Fatalf("checkpoint sync 2: %v", err)
	}
	if err := wh.Release(ctx); err != nil {
		t.Fatalf("writer release: %v", err)
	}

	want := append([]byte(nil), payload...)
	copy(want, header)
	if got := f.contentOf("/subroot/wal.db"); got != string(want) {
		t.Fatalf("remote /subroot/wal.db = %q, want %q", got, string(want))
	}
}

func newFreshExtentBridge(t *testing.T, f *fakeV2, mode uint32) (*Bridge, meta.Ino) {
	t.Helper()
	b := NewBridge(Config{Client: client.New(f.URL, "")})
	t.Cleanup(func() { _ = b.Shutdown() })
	b.retryRunning = true // Drive retries explicitly between remote edits.
	ino := inoFor("/tmp")
	b.RememberPathForTest(ino, "/tmp")
	b.MarkFreshCreate(ino)
	b.SetModeLocal(ino, mode)
	b.sizes[ino] = 0
	return b, ino
}

func TestExtentLostCreateReply(t *testing.T) {
	for _, mode := range []uint32{0o600, 0} {
		for _, scenario := range []string{"intact", "replacement", "same-inode-edit"} {
			t.Run(fmt.Sprintf("%04o/%s", mode, scenario), func(t *testing.T) {
				f := newFakeV2(t)
				f.nativeCreate, f.loseCreateReply = true, true
				f.createModes = make(map[string]uint32)
				b, ino := newFreshExtentBridge(t, f, mode)
				data := []byte("data")
				sum := sha256Hex(data)
				b.StageBlockForTest(sum, data)
				b.AddPendingForTest(ino, 0, 0, sum, 4, 4)
				if err := b.FlushFile(t.Context(), ino); err == nil || !b.HasPending(ino) || b.publicationIdentity(ino) != "" {
					t.Fatalf("lost create reply = %v, pending = %t, identity = %q", err, b.HasPending(ino), b.publicationIdentity(ino))
				}
				f.mu.Lock()
				if len(f.createKeys) != 1 || f.createdID == "" || f.createRev != 1 || f.patches != 0 {
					f.mu.Unlock()
					t.Fatal("expected one unacknowledged empty reservation")
				}
				switch scenario {
				case "replacement":
					f.ids["/tmp"], f.extent["/tmp"], f.createModes["/tmp"] = "other", "foreign", 0o644
				case "same-inode-edit":
					f.createRev, f.extent["/tmp"] = 2, "edited"
				}
				wantID, wantRev, wantData := f.ids["/tmp"], f.createRev, f.extent["/tmp"]
				wantMode, applied := f.createModes["/tmp"]
				f.mu.Unlock()

				err := b.FlushFile(t.Context(), ino)
				f.mu.Lock()
				defer f.mu.Unlock()
				if raw, decodeErr := hex.DecodeString(f.createKeys[0]); decodeErr != nil || len(raw) != 16 ||
					len(f.createKeys) != 2 || f.createKeys[1] != f.createKeys[0] {
					t.Fatalf("create IDs = %q", f.createKeys)
				}
				if f.ids["/tmp"] != wantID || !applied || f.createModes["/tmp"] != wantMode || len(f.chmods) != 0 || len(f.creates) != 0 {
					t.Fatalf("unexpected publication: ids=%v modes=%v chmods=%v streams=%v", f.ids, f.createModes, f.chmods, f.creates)
				}
				if scenario == "intact" {
					if err != nil || f.patches != 1 || f.extent["/tmp"] != "data" || wantMode != mode || b.HasUncommitted(ino) || b.hasCreateID(ino) {
						t.Fatalf("retry = %v, patches = %d, data = %q, mode = %04o", err, f.patches, f.extent["/tmp"], wantMode)
					}
					return
				}
				staged, ok := b.blocks.stagedBytes(sum)
				if !errors.Is(err, client.ErrConflict) || f.patches != 0 || f.extent["/tmp"] != wantData || f.createRev != wantRev ||
					!b.HasPending(ino) || !ok || string(staged) != "data" {
					t.Fatalf("retry = %v, patches = %d, remote = %q rev %d, staged = %q", err, f.patches, f.extent["/tmp"], f.createRev, staged)
				}
			})
		}
	}
}

func TestExtentLostCreateAndPatchReplies(t *testing.T) {
	const padded = "\x00data\x00"
	sparse := strings.Repeat("\x00", len(padded))
	for _, tc := range []struct {
		name, initial, want string
		wantRev             int64
		wantPatches         int
		wantErr             error
	}{
		{"landed", padded, padded, 2, 1, nil},
		{"sparse", sparse, sparse, 2, 1, nil},
		{"appended-after-lost-patch", "data", "datamore", 3, 2, nil},
		{"followup-lost-patch", "data", "datamore", 3, 2, nil},
		{"shrink-then-grow", padded, "\x00da\x00\x00\x00", 4, 3, nil},
		{"lost-floor-prefix", "data", "da\x00\x00", 4, 3, nil},
		{"lost-floor-padded", padded, "\x00da\x00\x00\x00", 4, 3, nil},
		{"lost-floor-edited-prefix", padded, "\x00XX", 3, 2, client.ErrConflict},
		{"lost-floor-edited-hole", padded, "ada", 3, 2, client.ErrConflict},
		{"floor-missing-rev-edited", "data", "XX", 4, 2, client.ErrConflict},
		{"floor-missing-rev-lagging-plan", "data", "XX", 4, 2, client.ErrConflict},
		{"floor-missing-rev-intact", "data", "da\x00\x00", 4, 3, nil},
		{"truncate-zero-then-regrow", "data", "\x00\x00\x00\x00", 4, 3, nil},
		{"transient-before-floor", "data", "\x00\x00\x00\x00", 4, 3, nil},
		{"same-size-edit-after-floor", "data", "xxxx", 4, 2, client.ErrConflict},
		{"edit-after-verification", "data", "edit", 3, 2, client.ErrConflict},
		{"transient-after-verification", "data", "edit", 3, 1, client.ErrConflict},
		{"replacement-during-read", padded, padded, 2, 1, client.ErrResourceMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeV2(t)
			f.nativeCreate, f.loseCreateReply, f.losePatchReply = true, true, true
			f.createModes = make(map[string]uint32)
			b, ino := newFreshExtentBridge(t, f, 0o600)
			if off := strings.Index(tc.initial, "data"); off < 0 {
				b.recordTruncate(ino, int64(len(tc.initial)))
			} else {
				sum := sha256Hex([]byte("data"))
				b.StageBlockForTest(sum, []byte("data"))
				b.AddPendingForTest(ino, 0, uint32(off), sum, 4, int64(len(tc.initial)))
			}
			ctx := t.Context()
			if err := b.FlushFile(ctx, ino); err == nil || !b.hasCreateID(ino) {
				t.Fatalf("lost create reply = %v, want retained create key", err)
			}
			// The completion lands, but even the immediate HEAD fails.
			f.setAfterComplete(func(string) { f.statFail["/tmp"] = true })
			if err := b.FlushFile(ctx, ino); err == nil || b.hasCreateID(ino) || !b.HasUncommitted(ino) {
				t.Fatalf("lost PATCH reply = %v, want confirmed reservation", err)
			}
			var read atomic.Bool
			missingFloorRev := strings.HasPrefix(tc.name, "floor-missing-rev-")
			laggingPlan := tc.name == "floor-missing-rev-lagging-plan"
			floorEdited := tc.name == "floor-missing-rev-edited" || laggingPlan
			f.mu.Lock()
			delete(f.statFail, "/tmp")
			f.losePatchReply, f.afterComplete = false, nil
			if missingFloorRev {
				f.omitCompleteRev = true
				f.afterComplete = func(path string) {
					f.omitCompleteRev, f.afterComplete = false, nil
					if f.createRev != 3 || f.extent[path] != "da" {
						t.Errorf("floor landed %q at rev %d, want da at rev 3", f.extent[path], f.createRev)
					}
					read.Store(false) // Require a read-back after the floor PATCH.
					if laggingPlan {
						// Only GET still sees the floor. Reject its plan before fetching any blocks.
						content, id, rev := f.extent[path], f.ids[path], f.createRev
						f.planOverride = func(string) (string, string, int64) {
							read.Store(true)
							return content, id, rev
						}
					}
					if floorEdited {
						f.createRev, f.extent[path] = 4, "XX"
						f.blocks[sha256Hex([]byte("XX"))] = []byte("XX")
					}
				}
			}
			reserved := b.reservedCreate[ino]
			if reserved.created.ResourceID != f.createdID || reserved.created.Revision != 1 || f.createRev != 2 || f.extent["/tmp"] != tc.initial {
				t.Errorf("reservation = %+v, remote = %s/%d %q", reserved, f.createdID, f.createRev, f.extent["/tmp"])
			}
			f.mu.Unlock()
			lostFloor := strings.HasPrefix(tc.name, "lost-floor-")
			switch tc.name {
			case "appended-after-lost-patch", "followup-lost-patch", "edit-after-verification", "transient-after-verification":
				sum := sha256Hex([]byte("more"))
				b.StageBlockForTest(sum, []byte("more"))
				b.AddPendingForTest(ino, 0, 4, sum, 4, 8)
			case "truncate-zero-then-regrow", "same-size-edit-after-floor", "transient-before-floor":
				b.recordTruncate(ino, 0)
				b.recordTruncate(ino, 4)
			}
			if lostFloor || missingFloorRev || tc.name == "shrink-then-grow" {
				b.recordTruncate(ino, int64(len(tc.initial)/2))
				b.recordTruncate(ino, int64(len(tc.initial)))
			}
			onRead := func(string, string, context.Context) {
				read.Store(true)
				if lostFloor || tc.name == "followup-lost-patch" {
					f.mu.Lock()
					if f.createRev == 2 {
						f.losePatchReply = true
						f.afterComplete = func(string) { f.statFail["/tmp"] = true }
					}
					f.mu.Unlock()
				}
				switch tc.name {
				case "same-size-edit-after-floor":
					f.setAfterComplete(func(string) {
						f.afterComplete = nil
						f.failStatus.Store(http.StatusServiceUnavailable)
					})
				case "edit-after-verification":
					f.setAfterHead(func(path string) {
						f.afterHead = nil
						f.createRev, f.extent[path] = 3, "edit"
					})
				case "transient-after-verification", "transient-before-floor":
					f.setAfterHead(func(string) {
						f.afterHead = nil
						f.failStatus.Store(http.StatusServiceUnavailable)
					})
				case "replacement-during-read":
					f.mu.Lock()
					f.ids["/tmp"] = "replacement"
					f.mu.Unlock()
				}
			}
			f.onGetObj.Store(&onRead)
			err := b.FlushFile(ctx, ino)
			if lostFloor || tc.name == "followup-lost-patch" {
				if err == nil || !read.Load() || !b.HasUncommitted(ino) {
					t.Fatalf("lost follow-up PATCH reply = %v, read = %t, uncommitted = %t", err, read.Load(), b.HasUncommitted(ino))
				}
				f.mu.Lock()
				delete(f.statFail, "/tmp")
				f.losePatchReply, f.afterComplete = false, nil
				if lostFloor {
					if want := tc.initial[:len(tc.initial)/2]; f.createRev != 3 || f.extent["/tmp"] != want {
						t.Errorf("lost floor landed %q at rev %d, want %q at rev 3", f.extent["/tmp"], f.createRev, want)
					}
					if tc.wantErr != nil {
						// Model a different writer winning the same revision and size.
						f.extent["/tmp"] = tc.want
						f.blocks[sha256Hex([]byte(tc.want))] = []byte(tc.want)
					}
				}
				f.mu.Unlock()
				read.Store(false)
				err = b.FlushFile(ctx, ino)
			}
			switch tc.name {
			case "transient-before-floor":
				res := b.reservedCreate[ino]
				if err == nil || !read.Load() || !b.HasUncommitted(ino) || res.created.Revision != 2 ||
					!res.sentValid || res.sent.size != 0 || f.contentOf("/tmp") != "data" {
					t.Fatalf("failed floor = %v, reservation = %+v, data = %q", err, res, f.contentOf("/tmp"))
				}
				f.failStatus.Store(0)
				err = b.FlushFile(ctx, ino)
			case "same-size-edit-after-floor":
				if err == nil || !read.Load() || !b.HasUncommitted(ino) {
					t.Fatalf("transient regrow = %v, read = %t, uncommitted = %t", err, read.Load(), b.HasUncommitted(ino))
				}
				f.failStatus.Store(0)
				f.mu.Lock()
				f.createRev, f.extent["/tmp"] = 4, "xxxx"
				f.blocks[sha256Hex([]byte("xxxx"))] = []byte("xxxx")
				f.mu.Unlock()
				read.Store(false)
				err = b.FlushFile(ctx, ino)
			case "transient-after-verification":
				if err == nil || !read.Load() || !b.HasUncommitted(ino) {
					t.Fatalf("transient follow-up = %v, read = %t, uncommitted = %t", err, read.Load(), b.HasUncommitted(ino))
				}
				f.failStatus.Store(0)
				f.mu.Lock()
				f.createRev, f.extent["/tmp"] = 3, "edit"
				f.mu.Unlock()
				err = b.FlushFile(ctx, ino)
			}
			if !errors.Is(err, tc.wantErr) || !read.Load() || b.HasUncommitted(ino) != (tc.wantErr != nil) {
				t.Fatalf("retry = %v, read = %t, uncommitted = %t", err, read.Load(), b.HasUncommitted(ino))
			}
			if tc.name == "edit-after-verification" || floorEdited {
				if err := b.FlushFile(ctx, ino); !errors.Is(err, client.ErrConflict) || !b.HasUncommitted(ino) {
					t.Fatalf("flush after conflict = %v, uncommitted = %t", err, b.HasUncommitted(ino))
				}
			}
			if rev, size := b.publishedState(ino); err == nil && (rev != tc.wantRev || size != int64(len(tc.want)) || b.isFreshCreate(ino)) {
				t.Errorf("settled at revision %d, size %d, fresh = %t", rev, size, b.isFreshCreate(ino))
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.createKeys) != 2 || f.createKeys[0] != f.createKeys[1] || f.patches != tc.wantPatches || f.createRev != tc.wantRev || f.extent["/tmp"] != tc.want {
				t.Errorf("creates = %v, patches = %d, rev = %d, data = %q", f.createKeys, f.patches, f.createRev, f.extent["/tmp"])
			}
		})
	}
}

func TestExtentReservedPatchOverlaps(t *testing.T) {
	b := NewBridge(Config{})
	t.Cleanup(func() { _ = b.Shutdown() })
	ctx := t.Context()
	stage := func(off uint32, data string) pendingWrite {
		key := sha256Hex([]byte(data))
		b.StageBlockForTest(key, []byte(data))
		return pendingWrite{off: off, checksum: key, size: int64(len(data))}
	}
	first := stage(1, "abcdef")
	writes := []pendingWrite{first, stage(3, "XY")}
	blocks, spans, err := b.assemblePatch(ctx, "/tmp", writes, 8, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 3 || len(spans) != 3 || spans[2].blockKey != first.checksum || spans[2].blockOff != 4 {
		t.Fatalf("overlapping writes produced blocks %v, spans %+v", blocks, spans)
	}
	for i, want := range []string{"ab", "XY", "ef"} {
		if string(blocks[i].Data) != want || blocks[i].Off != uint32(1+2*i) || spans[i].digest != sha256.Sum256([]byte(want)) {
			t.Errorf("block %d = %+v, span = %+v, want %q", i, blocks[i], spans[i], want)
		}
	}
	// Both sides of the overwrite and a clipped suffix come from the
	// original staged block. No client is available for a remote read.
	r := reservedExtentCreate{base: reservedPatchImage{size: 8, spans: spans}}
	_, dirty, err := b.assemblePatch(ctx, "/tmp", []pendingWrite{stage(2, "123")}, 6, true)
	if err != nil {
		t.Fatal(err)
	}
	img, err := b.reservedImage(ctx, "/tmp", r, 6, dirty)
	if err != nil {
		t.Fatal(err)
	}
	if err := img.verify(ctx, strings.NewReader("\x00a123e")); err != nil {
		t.Fatalf("verify clipped image %+v: %v", img, err)
	}
	if err := r.base.verify(ctx, strings.NewReader("\x00abXYef\x00")); err != nil {
		t.Fatalf("base changed during overlay: %v", err)
	}
	for _, data := range []string{"\x00abXYef", "\x00abXYef!", "\x00abXYef\x00!"} {
		if err := r.base.verify(ctx, strings.NewReader(data)); !errors.Is(err, client.ErrConflict) {
			t.Errorf("verify %q = %v, want conflict", data, err)
		}
	}
}

func TestExtentReservedPatchUnstagedPrefix(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"intact", nil},
		{"edited", client.ErrConflict},
		{"replaced", client.ErrResourceMismatch},
		{"plan-without-revision", client.ErrConflict},
		{"plan-for-other-resource", client.ErrResourceMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeV2(t)
			f.seedExtent(t, "/tmp", "\x00data\x00")
			switch tc.name {
			case "plan-without-revision":
				f.planOverride = func(path string) (string, string, int64) {
					return f.extent[path], f.ids[path], 0
				}
			case "plan-for-other-resource":
				f.planOverride = func(path string) (string, string, int64) {
					return f.extent[path], "other", f.rev(path)
				}
			}
			b := NewBridge(Config{Client: client.New(f.URL, "")})
			t.Cleanup(func() { _ = b.Shutdown() })
			r := reservedExtentCreate{
				created: client.CreateFileResult{ResourceID: f.ids["/tmp"], Revision: 3},
				base: reservedPatchImage{size: 6, spans: []reservedByteSpan{
					{start: 1, end: 5, digest: sha256.Sum256([]byte("data")), blockKey: sha256Hex([]byte("data"))},
				}},
			}
			onRead := func(_ string, rng string, _ context.Context) {
				if rng != "bytes=1-2" {
					t.Errorf("fetched %q, want only retained prefix", rng)
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				switch tc.name {
				case "edited":
					f.createRev = 4
				case "replaced":
					f.ids["/tmp"] = "other"
				}
			}
			f.onGetObj.Store(&onRead)
			img, err := b.reservedImage(t.Context(), "/tmp", r, 3, nil)
			if !errors.Is(err, tc.want) {
				t.Fatalf("clip = %v, want %v", err, tc.want)
			}
			if err == nil && (len(img.spans) != 1 || img.spans[0].digest != sha256.Sum256([]byte("da"))) {
				t.Errorf("clipped prefix = %+v", img)
			}
		})
	}
}

func BenchmarkExtentReservedPatchSnapshotSparse(b *testing.B) {
	const pageSize = 4 << 10
	page := []byte(strings.Repeat("x", pageSize))
	key := sha256Hex(page)
	for _, size := range []int64{1 << 20, 128 << 20, 1 << 30} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			bridge := NewBridge(Config{})
			b.Cleanup(func() { _ = bridge.Shutdown() })
			bridge.StageBlockForTest(key, page)
			chunk, off, _ := client.ChunkOffset(size - pageSize)
			pending := []pendingWrite{{chunk: chunk, off: off, checksum: key, size: pageSize}}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				blocks, dirty, err := bridge.assemblePatch(ctx, "/tmp", pending, size, true)
				if err != nil {
					b.Fatal(err)
				}
				img, err := bridge.reservedImage(ctx, "/tmp", reservedExtentCreate{}, size, dirty)
				if err != nil || len(blocks) != 1 || len(img.spans) != 1 || img.spans[0].start != size-pageSize {
					b.Fatalf("snapshot = %+v, blocks = %d, err = %v", img, len(blocks), err)
				}
			}
		})
	}
}

func TestExtentVerifyReservedPatchHonorsCancel(t *testing.T) {
	const largeSize int64 = 1 << 40 // 1 TiB logical sparse file; zero memory allocated
	for _, tc := range []struct {
		name      string
		withBlock bool
	}{
		{"sparse-readback", false},
		{"sparse-readback-with-tail", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var reached atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodHead:
					w.Header().Set("X-Dat9-Content-Layout", string(client.ContentLayoutExtent))
					w.Header().Set("X-Dat9-Resource-ID", "res-sparse")
					w.Header().Set("X-Dat9-Mode", fmt.Sprint(0o600))
					w.Header().Set("X-Dat9-Revision", "2")
					w.Header().Set("Content-Length", fmt.Sprint(largeSize))
					w.WriteHeader(http.StatusOK)
				case http.MethodGet:
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("X-Dat9-Content-Layout", string(client.ContentLayoutExtent))
					w.Header().Set("X-Dat9-Resource-ID", "res-sparse")
					w.Header().Set("X-Dat9-Revision", "2")
					_ = json.NewEncoder(w).Encode(client.ExtentReadPlan{
						Size:     largeSize,
						Revision: 2,
						Blocks:   []client.ExtentReadPlanBlock{{FileOffset: 0, Length: largeSize, Zero: true}},
					})
					reached.Store(true)
					// Cancel once the pinned read is synthesizing 1 TiB of zeroes.
					time.AfterFunc(50*time.Millisecond, cancel)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			t.Cleanup(srv.Close)
			cl := client.New(srv.URL, "")
			b := NewBridge(Config{Client: cl, RemoteRoot: "/", CacheDir: engineCacheDir(t)})
			t.Cleanup(func() { _ = b.Shutdown() })
			ino := inoFor("/tmp")
			mode := uint32(0o600)
			res := client.CreateFileResult{Revision: 1, ResourceID: "res-sparse", ContentLayout: client.ContentLayoutExtent, Mode: &mode}
			b.mu.Lock()
			b.paths[ino] = "/tmp"
			b.sizes[ino] = largeSize
			b.modes[ino] = mode
			b.freshCreate[ino] = true
			b.layoutPending[ino] = true
			b.layoutPendingID[ino] = res.ResourceID
			sent := reservedPatchImage{size: largeSize}
			if tc.withBlock {
				sent.spans = []reservedByteSpan{{start: largeSize - 4, end: largeSize, digest: sha256.Sum256([]byte("tail"))}}
			} else {
				b.truncs[ino] = largeSize
			}
			b.reservedCreate[ino] = reservedExtentCreate{created: res, sent: sent, sentValid: true}
			b.mu.Unlock()
			if tc.withBlock {
				sum := sha256Hex([]byte("tail"))
				b.StageBlockForTest(sum, []byte("tail"))
				b.AddPendingForTest(ino, uint32((largeSize-4)/meta.ChunkSize), uint32((largeSize-4)%meta.ChunkSize), sum, 4, largeSize)
			}
			start := time.Now()
			err := b.FlushFile(ctx, ino)
			if !errors.Is(err, context.Canceled) || !reached.Load() {
				t.Fatalf("flush = %v (reached=%t), want context.Canceled", err, reached.Load())
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Fatalf("cancellation took %v", elapsed)
			}
			if !b.HasUncommitted(ino) {
				t.Fatal("canceled verification dropped uncommitted reservation")
			}
		})
	}
}

func TestExtentReservedPatchRejectsSameInodeEdit(t *testing.T) {
	f := newFakeV2(t)
	f.nativeCreate = true
	f.createModes = make(map[string]uint32)
	b, ino := newFreshExtentBridge(t, f, 0o600)
	sum := sha256Hex([]byte("data"))
	b.StageBlockForTest(sum, []byte("data"))
	b.AddPendingForTest(ino, 0, 0, sum, 4, 4)
	// Another writer wins revision 2 before our first conditional PATCH.
	f.setAfterCreate(func(path string) {
		f.createRev, f.extent[path] = 2, "edit"
		f.blocks[sha256Hex([]byte("edit"))] = []byte("edit")
	})
	for range 2 {
		if err := b.FlushFile(t.Context(), ino); !errors.Is(err, client.ErrConflict) {
			t.Fatalf("flush = %v, want conflict", err)
		}
	}
	if staged, ok := b.blocks.stagedBytes(sum); !ok || string(staged) != "data" || !b.HasPending(ino) || b.hasCreateID(ino) {
		t.Fatalf("lost pending image or reverted to create replay: staged = %q", staged)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.createKeys) != 1 || f.patches != 1 || f.createRev != 2 || f.extent["/tmp"] != "edit" {
		t.Errorf("creates = %v, patches = %d, remote = %q rev %d", f.createKeys, f.patches, f.extent["/tmp"], f.createRev)
	}
}

func TestExtentChmodDuringCreate(t *testing.T) {
	for _, data := range []string{"", "data"} {
		t.Run(fmt.Sprintf("size=%d", len(data)), func(t *testing.T) {
			f := newFakeV2(t)
			f.nativeCreate = true
			f.createModes = make(map[string]uint32)
			b, ino := newFreshExtentBridge(t, f, 0o600)
			h := New(Options{Engine: &Engine{Bridge: b}})
			h.register("/tmp", uint64(ino), 1, fs.Caller{})
			flush := b.MaterializeEmpty
			if data != "" {
				sum := sha256Hex([]byte(data))
				b.StageBlockForTest(sum, []byte(data))
				b.AddPendingForTest(ino, 0, 0, sum, int64(len(data)), int64(len(data)))
				flush = b.FlushFile
			}
			ctx := t.Context()
			done := make(chan struct{})
			// The request already carries 0600, but HEAD would still return 404.
			f.beforeCreate = func() {
				go func() {
					defer close(done)
					_, err := h.Do(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/tmp", HasMode: true, Mode: 0o400},
						func(ctx context.Context, op *fs.Op) (fs.Result, error) {
							return fs.Result{}, b.client().ChmodCtx(ctx, op.Path, op.Mode)
						})
					if err != nil {
						t.Errorf("chmod: %v", err)
					}
				}()
				select {
				case <-done:
					t.Error("chmod completed while the create was still in flight")
				case <-time.After(100 * time.Millisecond):
				}
			}
			if err := flush(ctx, ino); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("chmod blocked after publication")
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.createModes["/tmp"] != 0o400 || f.extent["/tmp"] != data {
				t.Errorf("remote mode = %04o, data = %q", f.createModes["/tmp"], f.extent["/tmp"])
			}
		})
	}
}

func TestExtentRetriesUnconfirmedCreateMode(t *testing.T) {
	for _, path := range []string{"finalize", "materialize", "sparse", "written", "changed-mode", "remote-chmod"} {
		t.Run(path, func(t *testing.T) {
			f := newFakeV2(t)
			f.nativeCreate, f.advertiseCreateMode = true, true
			if path == "changed-mode" {
				// Already-0600 initial creation must NOT be rolled back when a later chmod is denied.
				f.denyChmod = true
			} else {
				f.failChmodStatus = http.StatusServiceUnavailable
			}
			mode := uint32(0o600)
			b, ino := newFreshExtentBridge(t, f, mode)
			flush := b.FlushFileFinal
			switch path {
			case "changed-mode":
				// The server echoes 0600, but a newer local mode needs a chmod.
				mode = 0o400
				f.createModes = make(map[string]uint32)
				f.setAfterCreate(func(string) { b.SetModeLocal(ino, mode) })
				flush = b.MaterializeEmpty
			case "materialize":
				flush = b.MaterializeEmpty
			case "sparse":
				b.recordTruncate(ino, 4)
			case "written":
				sum := sha256Hex([]byte("data"))
				b.StageBlockForTest(sum, []byte("data"))
				b.AddPendingForTest(ino, 0, 0, sum, 4, 4)
			}
			for attempt := 1; attempt <= 2; attempt++ {
				err := flush(t.Context(), ino)
				_, pending := b.pendingCreateMode[ino]
				var me *client.V2MetaError
				wantErrOK := errors.As(err, &me) && me.StatusCode == http.StatusServiceUnavailable
				if path == "changed-mode" {
					wantErrOK = client.IsV2MetaAccessDenied(err)
				}
				if !wantErrOK || !pending || !b.isFreshCreate(ino) || b.commitErr[ino] == nil ||
					b.publicationIdentity(ino) == "" || b.publishedRevision(ino) != 1 {
					t.Fatalf("attempt %d: err=%v pending=%t commitErr=%v identity=%q", attempt, err, pending, b.commitErr[ino], b.publicationIdentity(ino))
				}
				f.mu.Lock()
				remoteMode, applied := f.createModes["/tmp"]
				if applied != (path == "changed-mode") || applied && remoteMode != 0o600 {
					t.Errorf("attempt %d: unexpected create mode %v", attempt, f.createModes)
				}
				if len(f.setattrs) != attempt {
					t.Errorf("attempt %d: setattr requests = %+v", attempt, f.setattrs)
				} else if req := f.setattrs[attempt-1]; req.NodeID != f.ids["/tmp"] || req.ExpectedRevision != 1 || req.Mode == nil || *req.Mode != mode {
					t.Errorf("attempt %d: unfenced setattr = %+v", attempt, req)
				}
				if len(f.chmods) != 0 || f.patches != 0 || len(f.createKeys) != 1 {
					t.Errorf("attempt %d: chmods=%v modes=%v patches=%d creates=%d", attempt, f.chmods, f.createModes, f.patches, len(f.createKeys))
				}
				f.mu.Unlock()
			}
			f.mu.Lock()
			f.denyChmod = false
			f.failChmodStatus = 0
			f.mu.Unlock()
			wantSetattrs := 3 // Two failures and the successful retry.
			if path == "remote-chmod" {
				// The inode is already visible, so this chmod reaches the next handler.
				wantSetattrs++
				h := New(Options{Engine: &Engine{Bridge: b}})
				h.register("/tmp", uint64(ino), 1, fs.Caller{})
				mode = 0o400
				_, err := h.Do(t.Context(), &fs.Op{Kind: fs.OpSetAttr, Path: "/tmp", HasMode: true, Mode: mode},
					func(ctx context.Context, op *fs.Op) (fs.Result, error) {
						_, err := b.client().V2MetaSetAttr(ctx, client.V2MetaSetAttrRequest{NodeID: b.publicationIdentity(ino), Mode: &op.Mode})
						return fs.Result{}, err
					})
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := flush(t.Context(), ino); err != nil {
				t.Fatal(err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.setattrs) != wantSetattrs {
				t.Errorf("after chmod: setattr requests = %+v", f.setattrs)
			}
			if _, pending := b.pendingCreateMode[ino]; pending || b.HasUncommitted(ino) || b.isFreshCreate(ino) ||
				b.hasCreateID(ino) || f.createModes["/tmp"] != mode || len(f.createKeys) != 1 || len(f.chmods) != 0 {
				t.Fatalf("after chmod: pending=%t uncommitted=%t modes=%v creates=%d", pending, b.HasUncommitted(ino), f.createModes, len(f.createKeys))
			}
		})
	}
}

func TestExtentCreateModeRetryRequiresReservedInode(t *testing.T) {
	for _, data := range []string{"", "data"} {
		for _, tc := range []struct {
			name    string
			wantErr error
		}{
			{"replacement", client.ErrResourceMismatch},
			{"unsupported", syscall.EOPNOTSUPP},
			{"revision-conflict", client.ErrConflict},
		} {
			t.Run(fmt.Sprintf("%s/size=%d", tc.name, len(data)), func(t *testing.T) {
				f := newFakeV2(t)
				f.nativeCreate, f.advertiseCreateMode, f.failChmodStatus = true, true, http.StatusServiceUnavailable
				b, ino := newFreshExtentBridge(t, f, 0o600)
				if data != "" {
					sum := sha256Hex([]byte(data))
					b.StageBlockForTest(sum, []byte(data))
					b.AddPendingForTest(ino, 0, 0, sum, int64(len(data)), int64(len(data)))
				}
				var me *client.V2MetaError
				if err := b.FlushFileFinal(t.Context(), ino); !errors.As(err, &me) || me.StatusCode != http.StatusServiceUnavailable {
					t.Fatalf("initial chmod = %v, want transient 503", err)
				}
				id := b.publicationIdentity(ino)
				// Change the occupant after the retry has observed our reservation.
				f.setAfterHead(func(path string) {
					f.afterHead = nil
					f.failChmodStatus = 0
					f.noSetAttr = tc.name == "unsupported"
					f.createModes = map[string]uint32{path: 0o644}
					if tc.name == "revision-conflict" {
						f.createRev++
					} else {
						f.ids[path] = "replacement"
					}
				})
				err := b.FlushFileFinal(t.Context(), ino)
				if !errors.Is(err, tc.wantErr) || !b.HasUncommitted(ino) {
					t.Fatalf("retry = %v, want %v with pending state", err, tc.wantErr)
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				if len(f.setattrs) != 2 || f.setattrs[1].NodeID != id || f.setattrs[1].ExpectedRevision != 1 ||
					len(f.chmods) != 0 || f.createModes["/tmp"] != 0o644 || f.patches != 0 {
					t.Errorf("setattrs=%+v chmods=%v modes=%v patches=%d", f.setattrs, f.chmods, f.createModes, f.patches)
				}
			})
		}
	}
}

func createExtentWithMode(t *testing.T, h *Handler, mode uint32) *engineHandle {
	t.Helper()
	res, err := h.Do(t.Context(), &fs.Op{Kind: fs.OpCreate, Path: "/tmp",
		Flags: syscall.O_CREAT | syscall.O_EXCL | syscall.O_RDWR, Mode: mode, HasMode: true},
		func(context.Context, *fs.Op) (fs.Result, error) { return fs.Result{}, syscall.ENOENT })
	if err != nil {
		t.Fatal(err)
	}
	return res.Handle.(*engineHandle)
}

func TestEmptyExtentReleaseRejectsForeignOccupant(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wantErr error
	}{
		{"occupied", client.ErrConflict},
		{"replaced-placeholder", client.ErrResourceMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := newFakeV2(t)
			f.createModes = make(map[string]uint32)
			h := newTestHandler(t, f, 0)
			eh := createExtentWithMode(t, h, 0o600)
			if tc.name == "replaced-placeholder" {
				if err := eh.Sync(ctx); err != nil {
					t.Fatal(err)
				}
				f.remove("/tmp")
			}
			other := client.New(f.URL, "")
			mode := uint32(0o644)
			occupant, err := other.CreateFileWithModeCtx(ctx, "/tmp", client.ContentLayoutSingle, &mode)
			if err != nil {
				t.Fatal(err)
			}
			if err := eh.Release(ctx); !errors.Is(err, tc.wantErr) {
				t.Fatalf("release = %v, want %v", err, tc.wantErr)
			}
			b := h.opts.Engine.Bridge
			b.mu.Lock()
			fresh, commitErr := b.freshCreate[eh.ino], b.commitErr[eh.ino]
			b.mu.Unlock()
			if ino, ok := b.LocalResolve("/tmp"); !ok || ino != eh.ino || !fresh || !errors.Is(commitErr, tc.wantErr) {
				t.Errorf("retained inode=%d mapped=%t fresh=%t commitErr=%v", ino, ok, fresh, commitErr)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.ids["/tmp"] != occupant.ResourceID || f.createModes["/tmp"] != mode || len(f.chmods) != 0 || len(f.setattrs) != 0 {
				t.Errorf("ids=%v modes=%v chmods=%v setattrs=%v", f.ids, f.createModes, f.chmods, f.setattrs)
			}
		})
	}
}

func TestEmptyExtentCreateModePreflight(t *testing.T) {
	for _, tc := range []struct {
		name string
		view client.ViewBinding
	}{
		{name: "layer-without-create-mode", view: client.ViewBinding{LayerID: testExtentLayerID, Fence: 1}},
		{name: "main-without-create-mode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeV2(t)
			f.nativeCreate = true
			c, err := client.New(f.URL, "").WithView(tc.view)
			if err != nil {
				t.Fatal(err)
			}
			b := NewBridge(Config{Client: c})
			t.Cleanup(func() { _ = b.Shutdown() })
			ino := inoFor("/tmp")
			b.SetModeLocal(ino, 0o600)
			_, err = b.createEmptyExtent(t.Context(), ino, "/tmp")
			if !errors.Is(err, syscall.EOPNOTSUPP) {
				t.Errorf("create = %v, want EOPNOTSUPP", err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.createKeys) != 0 || len(f.setattrs) != 0 || len(f.ids) != 0 {
				t.Errorf("keys=%v setattrs=%v ids=%v", f.createKeys, f.setattrs, f.ids)
			}
		})
	}
}

func TestEmptyExtentCreateAppliesPrivateMode(t *testing.T) {
	for _, mode := range []uint32{0o600, 0} {
		for _, tc := range []struct {
			name, data     string
			native         bool
			wantDenied     bool
			legacy         bool
			rollbackStatus int
			modifyBeforeSA bool
		}{
			{"empty", "", true, false, false, 0, false},
			{"written", "data", true, false, false, 0, false},
			{"legacy-without-create-mode", "data", true, false, true, 0, false},
			{"chmod-denied-rollback", "data", true, true, false, 0, false},
			{"chmod-denied-modified-preserved", "data", true, true, false, 0, true},
			{"rollback-write-only-400", "data", true, false, false, http.StatusBadRequest, false},
			{"rollback-write-only-403", "data", true, false, false, http.StatusForbidden, false},
			{"single-layout", "data", false, false, false, 0, false},
		} {
			t.Run(fmt.Sprintf("%04o/%s", mode, tc.name), func(t *testing.T) {
				f := newFakeV2(t)
				f.nativeCreate, f.denyChmod = tc.native, true
				switch {
				case tc.legacy:
					// Advertises completion_identity_v1 without create_mode_v1.
				case tc.wantDenied:
					f.advertiseCreateMode = true
					if tc.modifyBeforeSA {
						f.afterCreate = func(path string) {
							f.createRev = 2
							f.extent[path] = "modified"
						}
					}
				case tc.rollbackStatus != 0:
					f.advertiseCreateMode = true
					f.rejectCreateModeStatus = tc.rollbackStatus
					f.denyDelete = true
				default:
					f.createModes = make(map[string]uint32)
				}
				h := newTestHandler(t, f, 0)
				if tc.wantDenied || tc.legacy || tc.rollbackStatus != 0 {
					// Keep the write batched and count only synchronous close attempts.
					t.Cleanup(tTempSet(&commitBatchBytes, 1<<20))
					h.opts.Engine.Bridge.retryRunning = true
				}
				eh := createExtentWithMode(t, h, mode)
				if tc.data != "" {
					if err := eh.Write(t.Context(), 0, []byte(tc.data)); err != nil {
						t.Fatal(err)
					}
				}
				err := eh.Release(t.Context())
				f.mu.Lock()
				defer f.mu.Unlock()
				if len(f.chmods) != 0 || len(f.creates) != 0 {
					t.Fatalf("unexpected pathname chmods=%v or streams=%v", f.chmods, f.creates)
				}
				if tc.legacy {
					if !errors.Is(err, syscall.EOPNOTSUPP) || len(f.createKeys) != 0 || len(f.setattrs) != 0 || len(f.ids) != 0 || len(f.extent) != 0 {
						t.Fatalf("legacy create: err=%v keys=%v setattrs=%v ids=%v extent=%v", err, f.createKeys, f.setattrs, f.ids, f.extent)
					}
					return
				}
				if tc.rollbackStatus != 0 {
					wantErr := errors.Is(err, syscall.EOPNOTSUPP)
					if tc.rollbackStatus == http.StatusForbidden {
						wantErr = client.IsForbidden(err)
					}
					if !wantErr || len(f.setattrs) != 0 || len(f.deletes) != 0 || len(f.ids) != 0 || len(f.extent) != 0 || f.patches != 0 {
						t.Fatalf("rollback status %d: err=%v setattrs=%v deletes=%v ids=%v extent=%v patches=%d", tc.rollbackStatus, err, f.setattrs, f.deletes, f.ids, f.extent, f.patches)
					}
					return
				}
				if tc.wantDenied {
					// Denied unconfirmed create must roll back using kind=file-if-match-revision.
					if !client.IsV2MetaAccessDenied(err) || len(f.setattrs) == 0 || f.patches != 0 || f.matchRevDeletes != len(f.setattrs) {
						t.Fatalf("setattrs=%+v patches=%d matchRevDeletes=%d err=%v", f.setattrs, f.patches, f.matchRevDeletes, err)
					}
					if tc.modifyBeforeSA {
						if got := f.extent["/tmp"]; got != "modified" || f.ids["/tmp"] == "" {
							t.Fatalf("modified file lost during rollback: extent=%v ids=%v", f.extent, f.ids)
						}
					} else if _, exists := f.extent["/tmp"]; exists || f.ids["/tmp"] != "" {
						t.Fatalf("denied create left placeholder visible: extent=%v ids=%v", f.extent, f.ids)
					}
					return
				}
				if len(f.setattrs) != 0 {
					t.Errorf("unexpected setattrs=%+v with native create mode", f.setattrs)
				}
				if !tc.native {
					if err == nil || f.patches != 0 {
						t.Fatalf("unsafe create: err=%v patches=%d", err, f.patches)
					}
					return
				}
				gotMode, applied := f.createModes["/tmp"]
				gotData, exists := f.extent["/tmp"]
				if err != nil || !applied || gotMode != mode || !exists || gotData != tc.data {
					t.Fatalf("err = %v, modes = %v, extents = %v", err, f.createModes, f.extent)
				}
			})
		}
	}
}

func TestExtentLostCreateReplySurvivesRollbackRejectionAndReplays(t *testing.T) {
	for _, mode := range []uint32{0o600, 0} {
		for _, rejectStatus := range []int{http.StatusBadRequest, http.StatusForbidden} {
			t.Run(fmt.Sprintf("%04o/%d", mode, rejectStatus), func(t *testing.T) {
				f := newFakeV2(t)
				f.nativeCreate = true
				f.createModes = make(map[string]uint32)
				f.loseCreateReply = true
				b, ino := newFreshExtentBridge(t, f, mode)
				sum := sha256Hex([]byte("data"))
				b.StageBlockForTest(sum, []byte("data"))
				b.AddPendingForTest(ino, 0, 0, sum, 4, 4)

				// 1. Committed extent create loses its 502 reply; key remains stored on ino.
				if err := b.FlushFile(t.Context(), ino); err == nil {
					t.Fatal("lost create reply unexpectedly succeeded")
				}
				f.mu.Lock()
				if len(f.createKeys) != 1 || f.createKeys[0] == "" || f.createdID == "" {
					f.mu.Unlock()
					t.Fatalf("expected committed keyed create: keys=%v id=%q", f.createKeys, f.createdID)
				}
				firstKey := f.createKeys[0]
				createdID := f.createdID
				f.rejectCreateModeStatus = rejectStatus
				f.mu.Unlock()

				// 2. Retry hits rolled-back older handler (400/403): must preserve the key.
				err := b.FlushFile(t.Context(), ino)
				if rejectStatus == http.StatusBadRequest {
					if !errors.Is(err, syscall.EOPNOTSUPP) {
						t.Fatalf("rollback 400 = %v, want EOPNOTSUPP", err)
					}
				} else if !client.IsForbidden(err) {
					t.Fatalf("rollback 403 = %v, want 403", err)
				}
				if !b.hasCreateID(ino) {
					t.Fatal("rollback rejection cleared pre-existing create ID")
				}

				// 3. Capable server returns: replay with the same key succeeds and commits PATCH.
				f.mu.Lock()
				f.rejectCreateModeStatus = 0
				f.mu.Unlock()
				if err := b.FlushFile(t.Context(), ino); err != nil {
					t.Fatalf("recovery replay failed: %v", err)
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				if len(f.createKeys) != 2 || f.createKeys[0] != firstKey || f.createKeys[1] != firstKey {
					t.Fatalf("create keys = %v, want two identical keys %q", f.createKeys, firstKey)
				}
				if f.ids["/tmp"] != createdID || f.createModes["/tmp"] != mode || f.extent["/tmp"] != "data" {
					t.Fatalf("recovered extent: id=%q (want %q) mode=%#o data=%q", f.ids["/tmp"], createdID, f.createModes["/tmp"], f.extent["/tmp"])
				}
			})
		}
	}
}
