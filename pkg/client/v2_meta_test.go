package client

import (
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func decodeStrictJSON(t *testing.T, r *http.Request, dst any) {
	t.Helper()
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		t.Fatalf("strict decode %s %s: %v", r.Method, r.URL.Path, err)
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected trailing JSON on %s %s: %v", r.Method, r.URL.Path, err)
	}
}

func writeTestJSON(t *testing.T, w http.ResponseWriter, status int, payload any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		t.Fatalf("encode response: %v", err)
	}
}

func TestV2MetaAll21Endpoints(t *testing.T) {
	ctx := context.Background()
	sampleAttr := V2MetaAttr{
		NodeID:        "n_file_1",
		Kind:          V2MetaKindFile,
		Size:          12,
		Revision:      3,
		Mode:          0o644,
		Nlink:         2,
		StorageType:   "db9",
		ContentLayout: "single",
		ContentType:   "text/plain",
		Checksum:      "abcd",
		MtimeMs:       1700000000000,
		CtimeMs:       1700000000000,
		Tags:          map[string]string{"env": "test"},
	}

	seenPaths := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer v2-secret-key" {
			t.Errorf("%s %s Authorization = %q, want Bearer v2-secret-key", r.Method, r.URL.Path, got)
		}
		if got := r.Header.Get("X-Dat9-Actor"); got != "mount-actor-42" {
			t.Errorf("%s %s X-Dat9-Actor = %q, want mount-actor-42", r.Method, r.URL.Path, got)
		}
		seenPaths[r.Method+" "+r.URL.Path]++

		switch r.URL.Path {
		case "/v2/meta/capabilities":
			if r.Method != http.MethodGet {
				t.Fatalf("capabilities method = %s", r.Method)
			}
			if got := r.URL.Query().Get("view"); got != "main" {
				t.Fatalf("capabilities view query = %q, want main", got)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaCapabilitiesResponse{
				DriveID:        "t_01",
				View:           V2MetaView{Kind: V2MetaViewMain},
				BaseRootPath:   "/",
				SupportedViews: []string{"main"},
				RootID:         "root",
				ReadOnly:       false,
				PseudoRoots:    []string{"/"},
				EventSeq:       99,
				Capabilities: V2MetaCapabilities{
					InlineThreshold:      1 << 20,
					MaxInlineBytes:       4 << 20,
					MaxBlockSize:         4 << 20,
					ChunkWindowSize:      64 << 20,
					MaxPresignTTLSeconds: 600,
					MaxReadPlanBlocks:    512,
					MaxCommitWrites:      10000,
					MaxBatchReadItems:    128,
					MaxBatchReadBytes:    4 << 20,
					MaxBatchCreateItems:  64,
					MaxBatchCreateBytes:  4 << 20,
					LookupRelPath:        true,
					Symlink:              true,
					AppendLog:            true,
					CopyRange:            true,
				},
			})

		case "/v2/meta/lookup":
			var req V2MetaLookupRequest
			decodeStrictJSON(t, r, &req)
			if req.ParentID != "root" || req.RelPath != "dir/a.txt" {
				t.Fatalf("lookup req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaLookupResponse{
				Attr: sampleAttr,
				Chain: []V2MetaLookupStep{
					{ParentID: "root", Name: "dir", Attr: V2MetaAttr{NodeID: "n_dir", Kind: V2MetaKindDir}},
					{ParentID: "n_dir", Name: "a.txt", Attr: sampleAttr},
				},
			})

		case "/v2/meta/getattr":
			var req V2MetaGetAttrRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_file_1" || !req.IncludeTags {
				t.Fatalf("getattr req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaGetAttrResponse{Attr: sampleAttr})

		case "/v2/meta/readdir":
			var req V2MetaReadDirRequest
			decodeStrictJSON(t, r, &req)
			if req.DirID != "n_dir" || req.Cursor != "cur1" || req.Limit != 50 || !req.IncludeAttrs {
				t.Fatalf("readdir req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaReadDirResponse{
				Entries: []V2MetaDirEntry{
					{Name: "a.txt", NodeID: "n_file_1", Kind: V2MetaKindFile, Attr: &sampleAttr},
					{Name: "virt", NodeID: "virtual:abc", Kind: V2MetaKindDir, Virtual: true},
				},
				NextCursor: "cur2",
			})

		case "/v2/meta/readlink":
			var req V2MetaReadLinkRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_sym" {
				t.Fatalf("readlink req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaReadLinkResponse{Target: "../target"})

		case "/v2/meta/read-plan":
			var req V2MetaReadPlanRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_ext" || req.Offset != 4096 || req.Length != 8192 || req.ExpectedRevision != 5 {
				t.Fatalf("read-plan req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaReadPlanResponse{
				Attr:             sampleAttr,
				InlineDataBase64: "",
				Extents: []V2MetaReadExtent{
					{FileOffset: 4096, Length: 4096, IsHole: true},
					{
						FileOffset:   8192,
						Length:       4096,
						URL:          "https://s3.example.test/x/abc",
						Headers:      map[string]string{"x-amz-request-payer": "requester"},
						ObjectOffset: 0,
						BlockKey:     "x/abc",
					},
				},
				ExpiresAtMs: 1766000600000,
				NextOffset:  12288,
			})

		case "/v2/meta/batch-read":
			var req V2MetaBatchReadRequest
			decodeStrictJSON(t, r, &req)
			if !reflect.DeepEqual(req.NodeIDs, []string{"n_file_1", "n_missing"}) {
				t.Fatalf("batch-read req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaBatchReadResponse{
				Items: []V2MetaBatchItem{
					{NodeID: "n_file_1", Status: V2MetaBatchStatusOK, InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("hi")), Revision: 3},
					{NodeID: "n_missing", Status: V2MetaBatchStatusNotFound},
				},
			})

		case "/v2/meta/create":
			var req V2MetaCreateRequest
			decodeStrictJSON(t, r, &req)
			if req.ParentID != "root" || req.Name != "new.txt" || req.Mode == nil || *req.Mode != 0o640 || !req.Exclusive || req.Layout != "single" {
				t.Fatalf("create req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaCreateResponse{Attr: sampleAttr})

		case "/v2/meta/batch-create":
			var req V2MetaBatchCreateRequest
			decodeStrictJSON(t, r, &req)
			if len(req.Items) != 2 || req.Items[0].Name != "f1" || req.Items[1].Kind != V2MetaKindSymlink {
				t.Fatalf("batch-create req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaBatchCreateResponse{
				Items: []V2MetaBatchCreateResult{
					{Attr: &sampleAttr},
					{Error: &V2MetaErrorResponse{Code: V2MetaErrCodeAlreadyExists, Errno: 17, Message: "entry already exists"}},
				},
			})

		case "/v2/meta/mkdir":
			var req V2MetaMkdirRequest
			decodeStrictJSON(t, r, &req)
			if req.ParentID != "root" || req.Name != "sub" || req.Mode == nil || *req.Mode != 0o755 {
				t.Fatalf("mkdir req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaAttrResponse{Attr: V2MetaAttr{NodeID: "n_sub", Kind: V2MetaKindDir, Mode: 0o755, Nlink: 2}})

		case "/v2/meta/symlink":
			var req V2MetaSymlinkRequest
			decodeStrictJSON(t, r, &req)
			if req.ParentID != "root" || req.Name != "ln" || req.Target != "./a" {
				t.Fatalf("symlink req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaAttrResponse{Attr: V2MetaAttr{NodeID: "n_sym", Kind: V2MetaKindSymlink}})

		case "/v2/meta/link":
			var req V2MetaLinkRequest
			decodeStrictJSON(t, r, &req)
			if req.SrcNodeID != "n_file_1" || req.DstParentID != "root" || req.DstName != "alias" {
				t.Fatalf("link req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaAttrResponse{Attr: sampleAttr})

		case "/v2/meta/setattr":
			var req V2MetaSetAttrRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_file_1" || req.ExpectedRevision != 3 || req.Mode == nil || *req.Mode != 0o600 || req.Size == nil || *req.Size != 8 || req.MtimeMs == nil || *req.MtimeMs != 1700000000123 {
				t.Fatalf("setattr req = %+v", req)
			}
			if req.Tags == nil || len(req.Tags) != 0 {
				t.Fatalf("setattr expected explicit empty non-nil tags map to clear tags, got %#v", req.Tags)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaAttrResponse{Attr: sampleAttr})

		case "/v2/meta/alloc-write":
			var req V2MetaAllocWriteRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_ext" || req.ExpectedRevision != 5 || req.NewSize != 16384 || req.IdempotencyKey != "idem-1" || len(req.Blocks) != 1 {
				t.Fatalf("alloc-write req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaAllocWriteResponse{
				UploadID:       "up_1",
				ExpiresAtMs:    1766086400000,
				URLExpiresAtMs: 1766000600000,
				Blocks: []V2MetaWriteBlock{
					{
						Chunk:      0,
						Off:        0,
						Size:       4096,
						SHA256:     req.Blocks[0].SHA256,
						BlockKey:   "x/" + req.Blocks[0].SHA256,
						SkipUpload: false,
						URL:        "https://s3.example.test/put/1",
						Headers:    map[string]string{"x-amz-checksum-sha256": "abc="},
					},
				},
			})

		case "/v2/meta/alloc-write/refresh":
			var req V2MetaAllocWriteRefreshRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_ext" || req.UploadID != "up_1" || len(req.Blocks) != 1 {
				t.Fatalf("alloc-write/refresh req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaAllocWriteRefreshResponse{
				UploadID:       "up_1",
				ExpiresAtMs:    1766086400000,
				URLExpiresAtMs: 1766001200000,
				Blocks: []V2MetaWriteBlock{
					{
						SHA256:   req.Blocks[0].SHA256,
						BlockKey: "x/" + req.Blocks[0].SHA256,
						URL:      "https://s3.example.test/put/1?refreshed=1",
						Headers:  map[string]string{"x-amz-checksum-sha256": "abc="},
					},
				},
			})

		case "/v2/meta/commit-write":
			var req V2MetaCommitWriteRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_ext" || req.Mode != V2MetaCommitPatchExtent || req.UploadID != "up_1" || len(req.Slices) != 1 {
				t.Fatalf("commit-write req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaCommitWriteResponse{
				Attr:              &sampleAttr,
				CommittedRevision: 6,
				FileID:            "n_ext",
			})

		case "/v2/meta/append":
			var req V2MetaAppendRequest
			decodeStrictJSON(t, r, &req)
			if req.NodeID != "n_log" || req.ExpectedRevision != 1 || req.ExpectedSize != 0 || req.ExpectedResource != "n_log" || req.DataBase64 == "" {
				t.Fatalf("append req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaAppendResponse{
				Attr:              &sampleAttr,
				CommittedRevision: 2,
				Size:              3,
				ResourceID:        "n_log",
			})

		case "/v2/meta/unlink":
			var req V2MetaUnlinkRequest
			decodeStrictJSON(t, r, &req)
			if req.ParentID != "root" || req.Name != "a.txt" || req.ExpectedNodeID != "n_file_1" {
				t.Fatalf("unlink req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaOKResponse{OK: true})

		case "/v2/meta/rmdir":
			var req V2MetaRmdirRequest
			decodeStrictJSON(t, r, &req)
			if req.ParentID != "root" || req.Name != "sub" || req.ExpectedNodeID != "n_sub" {
				t.Fatalf("rmdir req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaOKResponse{OK: true})

		case "/v2/meta/rename-file":
			var req V2MetaRenameFileRequest
			decodeStrictJSON(t, r, &req)
			if req.SrcParentID != "root" || req.SrcName != "a" || req.DstParentID != "root" || req.DstName != "b" ||
				req.ExpectedSrcNodeID != "n_a" || req.ExpectedDstNodeID != "n_b" || req.ExpectedDstRevision != 4 {
				t.Fatalf("rename-file req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaOKResponse{OK: true})

		case "/v2/meta/rename-dir":
			var req V2MetaRenameDirRequest
			decodeStrictJSON(t, r, &req)
			if req.SrcParentID != "root" || req.SrcName != "d1" || req.DstParentID != "root" || req.DstName != "d2" ||
				req.ExpectedSrcNodeID != "n_d1" || !req.ReplaceEmptyDest {
				t.Fatalf("rename-dir req = %+v", req)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaOKResponse{OK: true})

		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "v2-secret-key")
	c.SetActor("mount-actor-42")

	caps, err := c.V2MetaCapabilities(ctx, V2MetaView{Kind: V2MetaViewMain})
	if err != nil || caps.DriveID != "t_01" || caps.Capabilities.MaxBatchCreateItems != 64 || caps.EventSeq != 99 || !caps.Capabilities.CopyRange {
		t.Fatalf("V2MetaCapabilities = (%+v, %v)", caps, err)
	}

	lkp, err := c.V2MetaLookup(ctx, V2MetaLookupRequest{ParentID: "root", RelPath: "dir/a.txt"})
	if err != nil || lkp.Attr.NodeID != "n_file_1" || len(lkp.Chain) != 2 {
		t.Fatalf("V2MetaLookup = (%+v, %v)", lkp, err)
	}

	ga, err := c.V2MetaGetAttr(ctx, V2MetaGetAttrRequest{NodeID: "n_file_1", IncludeTags: true})
	if err != nil || ga.Attr.Tags["env"] != "test" {
		t.Fatalf("V2MetaGetAttr = (%+v, %v)", ga, err)
	}

	rd, err := c.V2MetaReadDir(ctx, V2MetaReadDirRequest{DirID: "n_dir", Cursor: "cur1", Limit: 50, IncludeAttrs: true})
	if err != nil || len(rd.Entries) != 2 || rd.NextCursor != "cur2" || !rd.Entries[1].Virtual {
		t.Fatalf("V2MetaReadDir = (%+v, %v)", rd, err)
	}

	rl, err := c.V2MetaReadLink(ctx, V2MetaReadLinkRequest{NodeID: "n_sym"})
	if err != nil || rl.Target != "../target" {
		t.Fatalf("V2MetaReadLink = (%+v, %v)", rl, err)
	}

	rp, err := c.V2MetaReadPlan(ctx, V2MetaReadPlanRequest{NodeID: "n_ext", Offset: 4096, Length: 8192, ExpectedRevision: 5})
	if err != nil || len(rp.Extents) != 2 || !rp.Extents[0].IsHole || rp.Extents[1].BlockKey != "x/abc" || rp.NextOffset != 12288 {
		t.Fatalf("V2MetaReadPlan = (%+v, %v)", rp, err)
	}

	br, err := c.V2MetaBatchRead(ctx, V2MetaBatchReadRequest{NodeIDs: []string{"n_file_1", "n_missing"}})
	if err != nil || len(br.Items) != 2 || br.Items[0].Status != V2MetaBatchStatusOK || br.Items[1].Status != V2MetaBatchStatusNotFound {
		t.Fatalf("V2MetaBatchRead = (%+v, %v)", br, err)
	}

	mode640 := uint32(0o640)
	cr, err := c.V2MetaCreate(ctx, V2MetaCreateRequest{
		ParentID: "root", Name: "new.txt", Mode: &mode640, Layout: "single", Exclusive: true,
		InitialInlineDataBase64: base64.StdEncoding.EncodeToString([]byte("hello")), ContentType: "text/plain",
	})
	if err != nil || cr.Attr.NodeID != "n_file_1" {
		t.Fatalf("V2MetaCreate = (%+v, %v)", cr, err)
	}

	bc, err := c.V2MetaBatchCreate(ctx, V2MetaBatchCreateRequest{
		Items: []V2MetaBatchCreateItem{
			{ParentID: "root", Name: "f1", Kind: V2MetaKindFile, Layout: "single", Exclusive: true},
			{ParentID: "root", Name: "s1", Kind: V2MetaKindSymlink, Target: "./f1"},
		},
	})
	if err != nil || len(bc.Items) != 2 || bc.Items[0].Attr == nil || bc.Items[1].Error == nil {
		t.Fatalf("V2MetaBatchCreate = (%+v, %v)", bc, err)
	}
	if !IsV2MetaAlreadyExists(bc.Items[1].Error.ToError(http.StatusConflict)) {
		t.Fatalf("batch item error did not classify as ALREADY_EXISTS: %+v", bc.Items[1].Error)
	}

	mode755 := uint32(0o755)
	mk, err := c.V2MetaMkdir(ctx, V2MetaMkdirRequest{ParentID: "root", Name: "sub", Mode: &mode755})
	if err != nil || mk.Attr.NodeID != "n_sub" {
		t.Fatalf("V2MetaMkdir = (%+v, %v)", mk, err)
	}

	sym, err := c.V2MetaSymlink(ctx, V2MetaSymlinkRequest{ParentID: "root", Name: "ln", Target: "./a"})
	if err != nil || sym.Attr.NodeID != "n_sym" {
		t.Fatalf("V2MetaSymlink = (%+v, %v)", sym, err)
	}

	lnk, err := c.V2MetaLink(ctx, V2MetaLinkRequest{SrcNodeID: "n_file_1", DstParentID: "root", DstName: "alias"})
	if err != nil || lnk.Attr.Nlink != 2 {
		t.Fatalf("V2MetaLink = (%+v, %v)", lnk, err)
	}

	mode600 := uint32(0o600)
	size8 := int64(8)
	mtime := int64(1700000000123)
	sa, err := c.V2MetaSetAttr(ctx, V2MetaSetAttrRequest{
		NodeID: "n_file_1", ExpectedRevision: 3, Mode: &mode600, Size: &size8, MtimeMs: &mtime, Tags: map[string]string{},
	})
	if err != nil || sa.Attr.NodeID != "n_file_1" {
		t.Fatalf("V2MetaSetAttr = (%+v, %v)", sa, err)
	}

	sha := strings.Repeat("a", 64)
	aw, err := c.V2MetaAllocWrite(ctx, V2MetaAllocWriteRequest{
		NodeID: "n_ext", ExpectedRevision: 5, NewSize: 16384, IdempotencyKey: "idem-1",
		Blocks: []V2MetaDirtyBlock{{Chunk: 0, Off: 0, Size: 4096, SHA256: sha}},
	})
	if err != nil || aw.UploadID != "up_1" || len(aw.Blocks) != 1 || aw.Blocks[0].BlockKey != "x/"+sha {
		t.Fatalf("V2MetaAllocWrite = (%+v, %v)", aw, err)
	}

	awr, err := c.V2MetaAllocWriteRefresh(ctx, V2MetaAllocWriteRefreshRequest{
		NodeID: "n_ext", UploadID: "up_1", Blocks: []V2MetaRefreshBlock{{SHA256: sha}},
	})
	if err != nil || awr.UploadID != "up_1" || !strings.Contains(awr.Blocks[0].URL, "refreshed=1") {
		t.Fatalf("V2MetaAllocWriteRefresh = (%+v, %v)", awr, err)
	}

	cw, err := c.V2MetaCommitWrite(ctx, V2MetaCommitWriteRequest{
		NodeID: "n_ext", Mode: V2MetaCommitPatchExtent, ExpectedRevision: 5, UploadID: "up_1", NewSize: 16384,
		Slices: []V2MetaSlice{{Chunk: 0, Off: 0, Len: 4096, BOff: 0, BlockKey: "x/" + sha, BlockSize: 4096}},
	})
	if err != nil || cw.CommittedRevision != 6 || cw.FileID != "n_ext" {
		t.Fatalf("V2MetaCommitWrite = (%+v, %v)", cw, err)
	}

	ap, err := c.V2MetaAppend(ctx, V2MetaAppendRequest{
		NodeID: "n_log", ExpectedRevision: 1, ExpectedSize: 0, ExpectedResource: "n_log",
		DataBase64: base64.StdEncoding.EncodeToString([]byte("abc")),
	})
	if err != nil || ap.CommittedRevision != 2 || ap.Size != 3 || ap.ResourceID != "n_log" {
		t.Fatalf("V2MetaAppend = (%+v, %v)", ap, err)
	}

	if ok, err := c.V2MetaUnlink(ctx, V2MetaUnlinkRequest{ParentID: "root", Name: "a.txt", ExpectedNodeID: "n_file_1"}); err != nil || !ok.OK {
		t.Fatalf("V2MetaUnlink = (%+v, %v)", ok, err)
	}
	if ok, err := c.V2MetaRmdir(ctx, V2MetaRmdirRequest{ParentID: "root", Name: "sub", ExpectedNodeID: "n_sub"}); err != nil || !ok.OK {
		t.Fatalf("V2MetaRmdir = (%+v, %v)", ok, err)
	}
	if ok, err := c.V2MetaRenameFile(ctx, V2MetaRenameFileRequest{
		SrcParentID: "root", SrcName: "a", DstParentID: "root", DstName: "b",
		ExpectedSrcNodeID: "n_a", ExpectedDstNodeID: "n_b", ExpectedDstRevision: 4,
	}); err != nil || !ok.OK {
		t.Fatalf("V2MetaRenameFile = (%+v, %v)", ok, err)
	}
	if ok, err := c.V2MetaRenameDir(ctx, V2MetaRenameDirRequest{
		SrcParentID: "root", SrcName: "d1", DstParentID: "root", DstName: "d2",
		ExpectedSrcNodeID: "n_d1", ReplaceEmptyDest: true,
	}); err != nil || !ok.OK {
		t.Fatalf("V2MetaRenameDir = (%+v, %v)", ok, err)
	}

	if len(seenPaths) != 21 {
		t.Fatalf("exercised %d distinct endpoints, want 21: %v", len(seenPaths), seenPaths)
	}
}

func TestV2MetaErrorParsingAndClassifiers(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name           string
		status         int
		body           string
		headers        map[string]string
		wantCode       string
		wantErrno      int
		wantRemedy     string
		wantSyscall    syscall.Errno
		wantConflict   bool
		wantNotFound   bool
		wantLayout     bool
		wantRev        bool
		wantCompact    bool
		wantUnsup      bool
		wantPrecond    bool
		wantExists     bool
		wantExpired    bool
		wantReadOnly   bool
		wantUnauth     bool
		wantDenied     bool
		wantRetryAfter time.Duration
	}{
		{
			name:         "not_found",
			status:       http.StatusNotFound,
			body:         `{"code":"NOT_FOUND","errno":2,"message":"node or upload not found"}`,
			wantCode:     V2MetaErrCodeNotFound,
			wantErrno:    2,
			wantSyscall:  syscall.ENOENT,
			wantNotFound: true,
			wantUnsup:    true,
		},
		{
			name:         "layout_conflict",
			status:       http.StatusConflict,
			body:         `{"code":"LAYOUT_CONFLICT","errno":22,"message":"incompatible layout","remedy":"use_compatible_write_mode"}`,
			wantCode:     V2MetaErrCodeLayoutConflict,
			wantErrno:    22,
			wantRemedy:   "use_compatible_write_mode",
			wantSyscall:  syscall.EINVAL,
			wantConflict: true,
			wantLayout:   true,
		},
		{
			name:         "revision_conflict",
			status:       http.StatusConflict,
			body:         `{"code":"REVISION_CONFLICT","errno":11,"message":"revision changed"}`,
			wantCode:     V2MetaErrCodeRevisionConflict,
			wantErrno:    11,
			wantSyscall:  syscall.EAGAIN,
			wantConflict: true,
			wantRev:      true,
		},
		{
			name:         "compact_required",
			status:       http.StatusConflict,
			body:         `{"code":"EXTENT_COMPACT_REQUIRED","errno":11,"message":"retry after extent maintenance"}`,
			wantCode:     V2MetaErrCodeCompactRequired,
			wantErrno:    11,
			wantSyscall:  syscall.EAGAIN,
			wantConflict: true,
			wantCompact:  true,
		},
		{
			name:         "precondition_failed",
			status:       http.StatusConflict,
			body:         `{"code":"PRECONDITION_FAILED","errno":11,"message":"dentry precondition failed"}`,
			wantCode:     V2MetaErrCodePreconditionFailed,
			wantErrno:    11,
			wantSyscall:  syscall.EAGAIN,
			wantConflict: true,
			wantPrecond:  true,
		},
		{
			name:         "already_exists",
			status:       http.StatusConflict,
			body:         `{"code":"ALREADY_EXISTS","errno":17,"message":"entry already exists"}`,
			wantCode:     V2MetaErrCodeAlreadyExists,
			wantErrno:    17,
			wantSyscall:  syscall.EEXIST,
			wantConflict: true,
			wantExists:   true,
		},
		{
			name:        "upload_expired",
			status:      http.StatusGone,
			body:        `{"code":"UPLOAD_EXPIRED","errno":116,"message":"upload expired"}`,
			wantCode:    V2MetaErrCodeUploadExpired,
			wantErrno:   116,
			wantSyscall: syscall.ESTALE,
			wantExpired: true,
		},
		{
			name:         "read_only",
			status:       http.StatusForbidden,
			body:         `{"code":"READ_ONLY","errno":30,"message":"tenant is read-only"}`,
			wantCode:     V2MetaErrCodeReadOnly,
			wantErrno:    30,
			wantSyscall:  syscall.EROFS,
			wantReadOnly: true,
		},
		{
			name:        "access_denied",
			status:      http.StatusForbidden,
			body:        `{"code":"ACCESS_DENIED","errno":13,"message":"access denied"}`,
			wantCode:    V2MetaErrCodeAccessDenied,
			wantErrno:   13,
			wantSyscall: syscall.EACCES,
			wantDenied:  true,
		},
		{
			name:        "unauthorized",
			status:      http.StatusUnauthorized,
			body:        `{"code":"UNAUTHORIZED","errno":13,"message":"missing or invalid API key"}`,
			wantCode:    V2MetaErrCodeUnauthorized,
			wantErrno:   13,
			wantSyscall: syscall.EACCES,
			wantUnauth:  true,
		},
		{
			name:        "view_not_implemented",
			status:      http.StatusNotImplemented,
			body:        `{"code":"VIEW_NOT_IMPLEMENTED","errno":38,"message":"only main view is implemented"}`,
			wantCode:    V2MetaErrCodeViewNotImplemented,
			wantErrno:   38,
			wantSyscall: syscall.ENOSYS,
			wantUnsup:   true,
		},
		{
			name:         "legacy_plain_404",
			status:       http.StatusNotFound,
			body:         "404 page not found\n",
			wantSyscall:  syscall.ENOENT,
			wantNotFound: true,
			wantUnsup:    true,
		},
		{
			name:           "service_unavailable_long_retry_after",
			status:         http.StatusServiceUnavailable,
			body:           `{"code":"extent_block_deleting","errno":11,"message":"extent block deleting"}`,
			headers:        map[string]string{"Retry-After": "12", "RateLimit-Limit": "100", "RateLimit-Remaining": "0"},
			wantCode:       V2MetaErrCodeExtentBlockDeleting,
			wantErrno:      11,
			wantSyscall:    syscall.EAGAIN,
			wantRetryAfter: 12 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.headers {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			c := New(srv.URL, "k")
			_, err := c.V2MetaCreate(ctx, V2MetaCreateRequest{ParentID: "root", Name: "x"})
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			var me *V2MetaError
			if !errors.As(err, &me) {
				t.Fatalf("error type %T, want *V2MetaError", err)
			}
			if me.StatusCode != tc.status || me.Code != tc.wantCode || me.Errno != tc.wantErrno || me.Remedy != tc.wantRemedy {
				t.Fatalf("V2MetaError = %+v, want status=%d code=%q errno=%d remedy=%q", me, tc.status, tc.wantCode, tc.wantErrno, tc.wantRemedy)
			}
			if tc.wantRetryAfter > 0 {
				if me.RetryAfter != tc.wantRetryAfter {
					t.Fatalf("RetryAfter = %v, want %v", me.RetryAfter, tc.wantRetryAfter)
				}
				if me.RateLimit == nil || me.RateLimit.Limit == nil || *me.RateLimit.Limit != 100 {
					t.Fatalf("RateLimit = %+v", me.RateLimit)
				}
			}
			if !errors.Is(err, tc.wantSyscall) {
				t.Errorf("errors.Is(err, %v) = false (unwrapped=%v)", tc.wantSyscall, me.Unwrap())
			}
			if tc.wantConflict && !errors.Is(err, ErrConflict) {
				t.Error("errors.Is(err, ErrConflict) = false, want true")
			}
			if tc.wantNotFound && !errors.Is(err, fs.ErrNotExist) {
				t.Error("errors.Is(err, fs.ErrNotExist) = false, want true")
			}
			if tc.wantExists && !errors.Is(err, fs.ErrExist) {
				t.Error("errors.Is(err, fs.ErrExist) = false, want true")
			}
			if tc.wantDenied && !errors.Is(err, fs.ErrPermission) {
				t.Error("errors.Is(err, fs.ErrPermission) = false, want true")
			}
			if IsV2MetaNotFound(err) != tc.wantNotFound {
				t.Errorf("IsV2MetaNotFound = %v, want %v", IsV2MetaNotFound(err), tc.wantNotFound)
			}
			if IsV2MetaConflict(err) != tc.wantConflict {
				t.Errorf("IsV2MetaConflict = %v, want %v", IsV2MetaConflict(err), tc.wantConflict)
			}
			if IsV2MetaLayoutConflict(err) != tc.wantLayout {
				t.Errorf("IsV2MetaLayoutConflict = %v, want %v", IsV2MetaLayoutConflict(err), tc.wantLayout)
			}
			if IsV2MetaRevisionConflict(err) != tc.wantRev {
				t.Errorf("IsV2MetaRevisionConflict = %v, want %v", IsV2MetaRevisionConflict(err), tc.wantRev)
			}
			if IsV2MetaCompactRequired(err) != tc.wantCompact {
				t.Errorf("IsV2MetaCompactRequired = %v, want %v", IsV2MetaCompactRequired(err), tc.wantCompact)
			}
			if IsV2MetaUnsupported(err) != tc.wantUnsup {
				t.Errorf("IsV2MetaUnsupported = %v, want %v", IsV2MetaUnsupported(err), tc.wantUnsup)
			}
			if IsV2MetaPreconditionFailed(err) != tc.wantPrecond {
				t.Errorf("IsV2MetaPreconditionFailed = %v, want %v", IsV2MetaPreconditionFailed(err), tc.wantPrecond)
			}
			if IsV2MetaAlreadyExists(err) != tc.wantExists {
				t.Errorf("IsV2MetaAlreadyExists = %v, want %v", IsV2MetaAlreadyExists(err), tc.wantExists)
			}
			if IsV2MetaUploadExpired(err) != tc.wantExpired {
				t.Errorf("IsV2MetaUploadExpired = %v, want %v", IsV2MetaUploadExpired(err), tc.wantExpired)
			}
			if IsV2MetaReadOnly(err) != tc.wantReadOnly {
				t.Errorf("IsV2MetaReadOnly = %v, want %v", IsV2MetaReadOnly(err), tc.wantReadOnly)
			}
			if IsV2MetaUnauthorized(err) != tc.wantUnauth {
				t.Errorf("IsV2MetaUnauthorized = %v, want %v", IsV2MetaUnauthorized(err), tc.wantUnauth)
			}
			if IsV2MetaAccessDenied(err) != tc.wantDenied {
				t.Errorf("IsV2MetaAccessDenied = %v, want %v", IsV2MetaAccessDenied(err), tc.wantDenied)
			}
		})
	}
}

func TestV2MetaCapabilityDetection(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		wantUnsup bool
	}{
		{"old_server_404", http.StatusNotFound, "404 page not found", true},
		{"working_view_501", http.StatusNotImplemented, `{"code":"VIEW_NOT_IMPLEMENTED","errno":38,"message":"main only"}`, true},
		{"server_error_500", http.StatusInternalServerError, `{"code":"INTERNAL","errno":5,"message":"boom"}`, false},
		{"unauthorized_401", http.StatusUnauthorized, `{"code":"UNAUTHORIZED","errno":13,"message":"bad key"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			c := New(srv.URL, "api-key")
			_, err := c.V2MetaCapabilities(ctx, V2MetaView{Kind: V2MetaViewMain})
			if err == nil {
				t.Fatal("expected error")
			}
			if got := IsV2MetaUnsupported(err); got != tc.wantUnsup {
				t.Fatalf("IsV2MetaUnsupported(%v) = %v, want %v", err, got, tc.wantUnsup)
			}
		})
	}
}

func TestV2MetaTransient503RetryPolicy(t *testing.T) {
	ctx := context.Background()

	t.Run("idempotent_read_retries_503", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) < 3 {
				w.Header().Set("Retry-After", "0")
				writeTestJSON(t, w, http.StatusServiceUnavailable, V2MetaErrorResponse{
					Code: V2MetaErrCodeSchemaConverging, Errno: 11, Message: "converging",
				})
				return
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaGetAttrResponse{
				Attr: V2MetaAttr{NodeID: "n1", Kind: V2MetaKindFile, Revision: 1},
			})
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		resp, err := c.V2MetaGetAttr(ctx, V2MetaGetAttrRequest{NodeID: "n1"})
		if err != nil {
			t.Fatalf("V2MetaGetAttr failed after retries: %v", err)
		}
		if resp.Attr.NodeID != "n1" || attempts.Load() != 3 {
			t.Fatalf("resp=%+v attempts=%d, want 3", resp, attempts.Load())
		}
	})

	t.Run("idempotent_patch_extent_commit_retries_503", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				writeTestJSON(t, w, http.StatusServiceUnavailable, V2MetaErrorResponse{
					Code: V2MetaErrCodeExtentBlockDeleting, Errno: 11, Message: "deleting",
				})
				return
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaCommitWriteResponse{CommittedRevision: 2, FileID: "n_ext"})
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		resp, err := c.V2MetaCommitWrite(ctx, V2MetaCommitWriteRequest{
			NodeID: "n_ext", Mode: V2MetaCommitPatchExtent, ExpectedRevision: 1, UploadID: "up_1",
		})
		if err != nil || resp.CommittedRevision != 2 || attempts.Load() != 2 {
			t.Fatalf("resp=%+v err=%v attempts=%d, want 2", resp, err, attempts.Load())
		}
	})

	t.Run("non_idempotent_write_does_not_retry_503", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.Header().Set("Retry-After", "0")
			writeTestJSON(t, w, http.StatusServiceUnavailable, V2MetaErrorResponse{
				Code: V2MetaErrCodeSchemaConverging, Errno: 11, Message: "converging",
			})
		}))
		defer srv.Close()

		c := New(srv.URL, "k")
		_, err := c.V2MetaCreate(ctx, V2MetaCreateRequest{ParentID: "root", Name: "f"})
		if err == nil || attempts.Load() != 1 {
			t.Fatalf("err=%v attempts=%d, want 1 attempt", err, attempts.Load())
		}
	})
}

func TestV2MetaPresignedHelpersNoAuthLeak(t *testing.T) {
	ctx := context.Background()
	payload := []byte("0123456789abcdef")

	var gotPutBody []byte
	var putHeaders http.Header
	var getHeaders http.Header
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if auth := r.Header.Get("Authorization"); auth != "" {
			t.Errorf("S3 %s leaked Authorization header: %q", r.Method, auth)
		}
		if actor := r.Header.Get("X-Dat9-Actor"); actor != "" {
			t.Errorf("S3 %s leaked X-Dat9-Actor header: %q", r.Method, actor)
		}
		switch r.URL.Path {
		case "/put-ok":
			putHeaders = r.Header.Clone()
			var err error
			gotPutBody, err = io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read PUT body: %v", err)
			}
			w.WriteHeader(http.StatusOK)
		case "/put-403":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("SignatureDoesNotMatch"))
		case "/get-206":
			getHeaders = r.Header.Clone()
			if r.Header.Get("Range") != "bytes=4-9" {
				t.Errorf("GET Range = %q, want bytes=4-9", r.Header.Get("Range"))
			}
			w.Header().Set("Content-Range", "bytes 4-9/16")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[4:10])
		case "/get-200":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		case "/get-403":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("Request has expired"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer s3Srv.Close()

	c := New("https://api.drive9.invalid", "super-secret-bearer-token")
	c.SetActor("fuse-actor-secret")

	// PUT with ONLY server-returned headers; forbidden auth headers in map must be stripped.
	err := c.V2MetaPutPresignedBlock(ctx, s3Srv.URL+"/put-ok?X-Amz-Signature=secret", map[string]string{
		"x-amz-checksum-sha256": "deadbeef==",
		"Authorization":         "Bearer should-not-be-sent",
		"X-Dat9-Actor":          "should-not-be-sent",
		"Content-Length":        "999999",
	}, payload)
	if err != nil {
		t.Fatalf("V2MetaPutPresignedBlock: %v", err)
	}
	if string(gotPutBody) != string(payload) {
		t.Fatalf("PUT body = %q, want %q", gotPutBody, payload)
	}
	if putHeaders.Get("x-amz-checksum-sha256") != "deadbeef==" {
		t.Fatalf("PUT missing signed checksum header: %v", putHeaders)
	}

	// PUT with empty headers must NOT inject unsigned x-amz-checksum-sha256.
	putHeaders = nil
	if err := c.V2MetaPutPresignedBlock(ctx, s3Srv.URL+"/put-ok?sig=2", nil, []byte("abc")); err != nil {
		t.Fatalf("V2MetaPutPresignedBlock empty headers: %v", err)
	}
	if putHeaders.Get("x-amz-checksum-sha256") != "" {
		t.Fatalf("PUT injected unexpected unsigned checksum header: %v", putHeaders)
	}

	// PUT 403 -> IsPresignExpired.
	err = c.V2MetaPutPresignedBlock(ctx, s3Srv.URL+"/put-403?sig=expired", nil, payload)
	if !IsPresignExpired(err) {
		t.Fatalf("PUT 403 IsPresignExpired = false, err=%v", err)
	}

	// GET 206 Partial Content.
	got, err := c.V2MetaFetchPresignedRange(ctx, s3Srv.URL+"/get-206?X-Amz-Signature=secret", map[string]string{
		"x-custom-signed": "v1",
		"Authorization":   "Bearer should-not-be-sent",
		"Range":           "bytes=0-1",
	}, 4, 6)
	if err != nil {
		t.Fatalf("V2MetaFetchPresignedRange 206: %v", err)
	}
	if string(got) != "456789" {
		t.Fatalf("GET 206 body = %q, want 456789", got)
	}
	if getHeaders.Get("x-custom-signed") != "v1" {
		t.Fatalf("GET missing returned header: %v", getHeaders)
	}

	// GET 200 OK full object sliced cleanly.
	got, err = c.V2MetaFetchPresignedRange(ctx, s3Srv.URL+"/get-200?sig=ok", nil, 10, 4)
	if err != nil || string(got) != "abcd" {
		t.Fatalf("V2MetaFetchPresignedRange 200 = (%q, %v), want abcd", got, err)
	}

	// GET length == 0 short-circuits without HTTP call.
	got, err = c.V2MetaFetchPresignedRange(ctx, s3Srv.URL+"/does-not-exist", nil, 0, 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("V2MetaFetchPresignedRange len=0 = (%q, %v)", got, err)
	}

	// GET 403 -> IsPresignExpired.
	_, err = c.V2MetaFetchPresignedRange(ctx, s3Srv.URL+"/get-403?sig=expired", nil, 0, 4)
	if !IsPresignExpired(err) {
		t.Fatalf("GET 403 IsPresignExpired = false, err=%v", err)
	}

	// Transport error must redact presigned query string.
	s3Srv.Close()
	_, err = c.V2MetaFetchPresignedRange(ctx, s3Srv.URL+"/get-206?X-Amz-Signature=TOPSECRET", nil, 0, 4)
	if err == nil || strings.Contains(err.Error(), "TOPSECRET") {
		t.Fatalf("expected redacted transport error, got %v", err)
	}
}

func TestV2MetaOmitZeroRequestEncoding(t *testing.T) {
	ctx := context.Background()
	var rawBodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rawBodies = append(rawBodies, string(b))
		writeTestJSON(t, w, http.StatusOK, V2MetaAttrResponse{Attr: V2MetaAttr{NodeID: "n1"}})
	}))
	defer srv.Close()

	c := New(srv.URL, "")
	mode := uint32(0o644)
	if _, err := c.V2MetaSetAttr(ctx, V2MetaSetAttrRequest{NodeID: "n1", Mode: &mode}); err != nil {
		t.Fatalf("V2MetaSetAttr nil tags: %v", err)
	}
	if _, err := c.V2MetaSetAttr(ctx, V2MetaSetAttrRequest{NodeID: "n1", Tags: map[string]string{}}); err != nil {
		t.Fatalf("V2MetaSetAttr empty tags: %v", err)
	}
	if len(rawBodies) != 2 {
		t.Fatalf("got %d bodies, want 2", len(rawBodies))
	}
	if strings.Contains(rawBodies[0], `"view"`) || strings.Contains(rawBodies[0], `"tags"`) {
		t.Fatalf("zero View and nil Tags should be omitted, got %s", rawBodies[0])
	}
	if !strings.Contains(rawBodies[1], `"tags":{}`) {
		t.Fatalf("non-nil empty Tags should serialize as {}, got %s", rawBodies[1])
	}
}

func TestV2MetaCopyRangeAndFallback(t *testing.T) {
	ctx := context.Background()
	var (
		gotRawBody string
		attempts   atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v2/meta/copy-range" {
			t.Fatalf("unexpected %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer cr-key" {
			t.Errorf("Authorization = %q, want Bearer cr-key", got)
		}
		if got := r.Header.Get("X-Dat9-Actor"); got != "cr-actor" {
			t.Errorf("X-Dat9-Actor = %q, want cr-actor", got)
		}
		attempts.Add(1)
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		gotRawBody = string(raw)
		var req V2MetaCopyRangeRequest
		dec := json.NewDecoder(strings.NewReader(gotRawBody))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			t.Fatalf("strict decode copy-range: %v", err)
		}
		if req.SrcNodeID != "n_src" || req.DstNodeID != "n_dst" ||
			req.SrcOffset != 4096 || req.DstOffset != 8192 || req.Length != 16384 ||
			req.ExpectedDstRevision != 7 {
			t.Fatalf("unexpected copy-range req: %+v", req)
		}
		writeTestJSON(t, w, http.StatusOK, V2MetaCopyRangeResponse{
			CopiedBytes: 16384,
			DstAttr: V2MetaAttr{
				NodeID:        "n_dst",
				Kind:          V2MetaKindFile,
				Size:          24576,
				Revision:      8,
				StorageType:   "extent",
				ContentLayout: "extent",
			},
			EventSeq: 42,
		})
	}))
	defer srv.Close()

	c := New(srv.URL, "cr-key")
	c.SetActor("cr-actor")
	resp, err := c.V2MetaCopyRange(ctx, V2MetaCopyRangeRequest{
		SrcNodeID:           "n_src",
		DstNodeID:           "n_dst",
		SrcOffset:           4096,
		DstOffset:           8192,
		Length:              16384,
		ExpectedDstRevision: 7,
	})
	if err != nil {
		t.Fatalf("V2MetaCopyRange: %v", err)
	}
	if strings.Contains(gotRawBody, `"view"`) {
		t.Fatalf("zero View should be omitted, got %s", gotRawBody)
	}
	if resp.CopiedBytes != 16384 || resp.DstAttr.NodeID != "n_dst" || resp.DstAttr.Revision != 8 || resp.EventSeq != 42 {
		t.Fatalf("unexpected V2MetaCopyRange response: %+v", resp)
	}

	// Non-idempotent 503 must not silently retry.
	var retry503 atomic.Int32
	srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		retry503.Add(1)
		w.Header().Set("Retry-After", "0")
		writeTestJSON(t, w, http.StatusServiceUnavailable, V2MetaErrorResponse{
			Code: V2MetaErrCodeSchemaConverging, Errno: 11, Message: "converging",
		})
	}))
	defer srv503.Close()
	c503 := New(srv503.URL, "k")
	if _, err := c503.V2MetaCopyRange(ctx, V2MetaCopyRangeRequest{SrcNodeID: "s", DstNodeID: "d", Length: 4}); err == nil || retry503.Load() != 1 {
		t.Fatalf("expected 1 attempt on 503, got attempts=%d err=%v", retry503.Load(), err)
	}

	// Classifier coverage for IsV2MetaCopyRangeFallback.
	fallbackCases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"non_v2_err", errors.New("boom"), false},
		{"plain_404", &V2MetaError{StatusCode: http.StatusNotFound, Message: "404 page not found"}, true},
		{"json_404_not_found", &V2MetaError{StatusCode: http.StatusNotFound, Code: V2MetaErrCodeNotFound, Errno: 2}, true},
		{"http_501", &V2MetaError{StatusCode: http.StatusNotImplemented, Code: V2MetaErrCodeViewNotImplemented, Errno: 38}, true},
		{"layout_conflict_use_client_copy", &V2MetaError{StatusCode: http.StatusConflict, Code: V2MetaErrCodeLayoutConflict, Remedy: "use_client_copy"}, true},
		{"layout_conflict_empty_remedy", &V2MetaError{StatusCode: http.StatusConflict, Code: V2MetaErrCodeLayoutConflict, Remedy: ""}, true},
		{"layout_conflict_other_remedy", &V2MetaError{StatusCode: http.StatusConflict, Code: V2MetaErrCodeLayoutConflict, Remedy: "use_compatible_write_mode"}, false},
		{"revision_conflict", &V2MetaError{StatusCode: http.StatusConflict, Code: V2MetaErrCodeRevisionConflict}, false},
		{"forbidden_403", &V2MetaError{StatusCode: http.StatusForbidden, Code: V2MetaErrCodeAccessDenied}, false},
		{"read_only_403", &V2MetaError{StatusCode: http.StatusForbidden, Code: V2MetaErrCodeReadOnly}, false},
		{"quota_507", &V2MetaError{StatusCode: http.StatusInsufficientStorage, Code: V2MetaErrCodeQuotaExceeded}, false},
		{"internal_500", &V2MetaError{StatusCode: http.StatusInternalServerError, Code: V2MetaErrCodeInternal}, false},
	}
	for _, tc := range fallbackCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsV2MetaCopyRangeFallback(tc.err); got != tc.want {
				t.Fatalf("IsV2MetaCopyRangeFallback(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestV2MetaRejectedOnLayerBoundClientsAndWriteGuard(t *testing.T) {
	const layerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	ctx := context.Background()

	var httpCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls.Add(1)
		t.Errorf("unexpected HTTP request on isolated client: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	base := New(srv.URL, "secret-token")

	workingClient, err := base.WithView(ViewBinding{LayerID: layerID, Fence: 3})
	if err != nil {
		t.Fatalf("WithView: %v", err)
	}
	workingGuardedClient, err := base.WithView(ViewBinding{
		LayerID: layerID,
		Fence:   1,
		WriteGuard: func() error {
			return errors.New("write guard should be preempted by VIEW_NOT_IMPLEMENTED")
		},
	})
	if err != nil {
		t.Fatalf("WithView guarded: %v", err)
	}
	publishedClient, err := base.WithPublishedLayer(layerID)
	if err != nil {
		t.Fatalf("WithPublishedLayer: %v", err)
	}

	assertLayerRejected := func(t *testing.T, op string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected VIEW_NOT_IMPLEMENTED error, got nil", op)
		}
		var me *V2MetaError
		if !errors.As(err, &me) {
			t.Fatalf("%s: expected *V2MetaError, got %T (%v)", op, err, err)
		}
		if me.StatusCode != http.StatusNotImplemented || me.Code != V2MetaErrCodeViewNotImplemented || me.Errno != 38 {
			t.Fatalf("%s: got %+v, want status=501 code=VIEW_NOT_IMPLEMENTED errno=38", op, me)
		}
		if !IsV2MetaUnsupported(err) || !errors.Is(err, syscall.ENOSYS) {
			t.Fatalf("%s: expected IsV2MetaUnsupported and ENOSYS for %v", op, err)
		}
	}

	allV2Ops := func(c *Client, presignedBase string) []struct {
		name string
		read bool
		call func() error
	} {
		mode := uint32(0o644)
		return []struct {
			name string
			read bool
			call func() error
		}{
			{"V2MetaCapabilities", true, func() error { _, e := c.V2MetaCapabilities(ctx, V2MetaView{Kind: V2MetaViewMain}); return e }},
			{"V2MetaLookup", true, func() error { _, e := c.V2MetaLookup(ctx, V2MetaLookupRequest{ParentID: "root", Name: "a"}); return e }},
			{"V2MetaGetAttr", true, func() error { _, e := c.V2MetaGetAttr(ctx, V2MetaGetAttrRequest{NodeID: "root"}); return e }},
			{"V2MetaReadDir", true, func() error { _, e := c.V2MetaReadDir(ctx, V2MetaReadDirRequest{DirID: "root"}); return e }},
			{"V2MetaReadLink", true, func() error { _, e := c.V2MetaReadLink(ctx, V2MetaReadLinkRequest{NodeID: "n1"}); return e }},
			{"V2MetaReadPlan", true, func() error { _, e := c.V2MetaReadPlan(ctx, V2MetaReadPlanRequest{NodeID: "n1"}); return e }},
			{"V2MetaBatchRead", true, func() error {
				_, e := c.V2MetaBatchRead(ctx, V2MetaBatchReadRequest{NodeIDs: []string{"n1"}})
				return e
			}},
			{"V2MetaFetchPresignedRange", true, func() error { _, e := c.V2MetaFetchPresignedRange(ctx, presignedBase+"/obj", nil, 0, 4); return e }},
			{"V2MetaCreate", false, func() error { _, e := c.V2MetaCreate(ctx, V2MetaCreateRequest{ParentID: "root", Name: "a"}); return e }},
			{"V2MetaBatchCreate", false, func() error { _, e := c.V2MetaBatchCreate(ctx, V2MetaBatchCreateRequest{}); return e }},
			{"V2MetaMkdir", false, func() error { _, e := c.V2MetaMkdir(ctx, V2MetaMkdirRequest{ParentID: "root", Name: "d"}); return e }},
			{"V2MetaSymlink", false, func() error {
				_, e := c.V2MetaSymlink(ctx, V2MetaSymlinkRequest{ParentID: "root", Name: "s", Target: "a"})
				return e
			}},
			{"V2MetaLink", false, func() error {
				_, e := c.V2MetaLink(ctx, V2MetaLinkRequest{SrcNodeID: "n1", DstParentID: "root", DstName: "l"})
				return e
			}},
			{"V2MetaSetAttr", false, func() error { _, e := c.V2MetaSetAttr(ctx, V2MetaSetAttrRequest{NodeID: "n1", Mode: &mode}); return e }},
			{"V2MetaAllocWrite", false, func() error { _, e := c.V2MetaAllocWrite(ctx, V2MetaAllocWriteRequest{NodeID: "n1"}); return e }},
			{"V2MetaAllocWriteRefresh", false, func() error {
				_, e := c.V2MetaAllocWriteRefresh(ctx, V2MetaAllocWriteRefreshRequest{NodeID: "n1", UploadID: "u1"})
				return e
			}},
			{"V2MetaCommitWrite", false, func() error {
				_, e := c.V2MetaCommitWrite(ctx, V2MetaCommitWriteRequest{NodeID: "n1", Mode: V2MetaCommitReplaceInline})
				return e
			}},
			{"V2MetaAppend", false, func() error { _, e := c.V2MetaAppend(ctx, V2MetaAppendRequest{NodeID: "n1"}); return e }},
			{"V2MetaUnlink", false, func() error { _, e := c.V2MetaUnlink(ctx, V2MetaUnlinkRequest{ParentID: "root", Name: "a"}); return e }},
			{"V2MetaRmdir", false, func() error { _, e := c.V2MetaRmdir(ctx, V2MetaRmdirRequest{ParentID: "root", Name: "d"}); return e }},
			{"V2MetaRenameFile", false, func() error {
				_, e := c.V2MetaRenameFile(ctx, V2MetaRenameFileRequest{SrcParentID: "root", SrcName: "a", DstParentID: "root", DstName: "b"})
				return e
			}},
			{"V2MetaRenameDir", false, func() error {
				_, e := c.V2MetaRenameDir(ctx, V2MetaRenameDirRequest{SrcParentID: "root", SrcName: "d1", DstParentID: "root", DstName: "d2"})
				return e
			}},
			{"V2MetaCopyRange", false, func() error {
				_, e := c.V2MetaCopyRange(ctx, V2MetaCopyRangeRequest{SrcNodeID: "n1", DstNodeID: "n2", Length: 4})
				return e
			}},
			{"V2MetaPutPresignedBlock", false, func() error { return c.V2MetaPutPresignedBlock(ctx, presignedBase+"/put", nil, []byte("x")) }},
		}
	}

	for _, tc := range []struct {
		name string
		cli  *Client
	}{
		{"working_layer", workingClient},
		{"working_layer_with_guard", workingGuardedClient},
		{"published_layer", publishedClient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, op := range allV2Ops(tc.cli, srv.URL) {
				assertLayerRejected(t, op.name, op.call())
			}
		})
	}
	if got := httpCalls.Load(); got != 0 {
		t.Fatalf("layer-bound clients sent %d HTTP requests, want 0", got)
	}

	// Main client with WriteGuard blocks all mutating v2/meta endpoints before HTTP,
	// while permitting read endpoints and presigned GET.
	var readHits atomic.Int32
	readSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		readHits.Add(1)
		if r.URL.Path == "/obj" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abcd"))
			return
		}
		writeTestJSON(t, w, http.StatusOK, map[string]any{})
	}))
	defer readSrv.Close()

	guardErr := errors.New("main write guard blocked")
	mainGuarded := New(readSrv.URL, "secret-token")
	mainGuarded.view.WriteGuard = func() error { return guardErr }

	var wantReads int32
	for _, op := range allV2Ops(mainGuarded, readSrv.URL) {
		if op.read {
			wantReads++
			if err := op.call(); err != nil {
				t.Fatalf("main guarded read %s failed: %v", op.name, err)
			}
			continue
		}
		if err := op.call(); !errors.Is(err, guardErr) {
			t.Fatalf("main guarded write %s: got %v, want %v", op.name, err, guardErr)
		}
	}
	if got := readHits.Load(); got != wantReads {
		t.Fatalf("main guarded client issued %d HTTP requests, want %d (reads only)", got, wantReads)
	}
}

func TestV2MetaPublishedWireAndResponseMeta(t *testing.T) {
	const driveID = "drive_a"
	seen := map[string]bool{}
	sampleAttr := V2MetaAttr{NodeID: "n_file", Kind: V2MetaKindFile, Size: 4, Revision: 3, Mode: 0o644, Nlink: 1}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen[r.URL.Path] = true
		if got := r.Header.Get("Authorization"); got != "Bearer key" {
			t.Errorf("%s Authorization = %q, want Bearer key", r.URL.Path, got)
		}
		w.Header().Set(V2MetaPublishedFSIDHeader, driveID)
		switch r.URL.Path {
		case "/v2/meta/capabilities":
			if r.URL.Query().Get("view") != string(V2MetaViewPublished) || r.URL.Query().Get("drive_id") != driveID {
				t.Errorf("capabilities query = %q, want view=published&drive_id=%s", r.URL.RawQuery, driveID)
			}
			writeTestJSON(t, w, http.StatusOK, V2MetaCapabilitiesResponse{
				DriveID: driveID, View: V2MetaView{Kind: V2MetaViewPublished, DriveID: driveID},
				BaseRootPath: "/", SupportedViews: []string{string(V2MetaViewPublished)}, RootID: "root",
				ReadOnly: true, PseudoRoots: []string{}, EventSeq: 7,
			})
		case "/v2/meta/lookup":
			var req V2MetaLookupRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode lookup: %v", err)
			}
			assertPublishedView(t, req.View, driveID)
			writeTestJSON(t, w, http.StatusOK, V2MetaLookupResponse{Attr: sampleAttr})
		case "/v2/meta/getattr":
			var req V2MetaGetAttrRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode getattr: %v", err)
			}
			assertPublishedView(t, req.View, driveID)
			writeTestJSON(t, w, http.StatusOK, V2MetaGetAttrResponse{Attr: sampleAttr})
		case "/v2/meta/readdir":
			var req V2MetaReadDirRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode readdir: %v", err)
			}
			assertPublishedView(t, req.View, driveID)
			writeTestJSON(t, w, http.StatusOK, V2MetaReadDirResponse{Entries: []V2MetaDirEntry{{Name: "f", NodeID: "n_file", Kind: V2MetaKindFile}}})
		case "/v2/meta/readlink":
			var req V2MetaReadLinkRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode readlink: %v", err)
			}
			assertPublishedView(t, req.View, driveID)
			writeTestJSON(t, w, http.StatusOK, V2MetaReadLinkResponse{Target: "../target"})
		case "/v2/meta/read-plan":
			var req V2MetaReadPlanRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode read-plan: %v", err)
			}
			assertPublishedView(t, req.View, driveID)
			writeTestJSON(t, w, http.StatusOK, V2MetaReadPlanResponse{Attr: sampleAttr, InlineDataBase64: "YWJjZA=="})
		case "/v2/meta/batch-read":
			var req V2MetaBatchReadRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode batch-read: %v", err)
			}
			assertPublishedView(t, req.View, driveID)
			writeTestJSON(t, w, http.StatusOK, V2MetaBatchReadResponse{Items: []V2MetaBatchItem{{
				NodeID: "n_file", Status: V2MetaBatchStatusOK, InlineDataBase64: "YWJjZA==", Revision: 3, Attr: &sampleAttr,
			}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "key")
	view := V2MetaView{Kind: V2MetaViewPublished, DriveID: driveID}
	caps, err := c.V2MetaCapabilities(context.Background(), view)
	if err != nil || !reflect.DeepEqual(caps.PublishedFSID, []string{driveID}) {
		t.Fatalf("capabilities = (%+v, %v), want PublishedFSID [%s]", caps, err, driveID)
	}
	if _, err := c.V2MetaLookup(context.Background(), V2MetaLookupRequest{View: view, ParentID: "root", Name: "f"}); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	getattr, err := c.V2MetaGetAttr(context.Background(), V2MetaGetAttrRequest{View: view, NodeID: "n_file"})
	if err != nil || !reflect.DeepEqual(getattr.PublishedFSID, []string{driveID}) {
		t.Fatalf("getattr = (%+v, %v)", getattr, err)
	}
	readdir, err := c.V2MetaReadDir(context.Background(), V2MetaReadDirRequest{View: view, DirID: "root"})
	if err != nil || !reflect.DeepEqual(readdir.PublishedFSID, []string{driveID}) {
		t.Fatalf("readdir = (%+v, %v)", readdir, err)
	}
	readlink, err := c.V2MetaReadLink(context.Background(), V2MetaReadLinkRequest{View: view, NodeID: "n_link"})
	if err != nil || !reflect.DeepEqual(readlink.PublishedFSID, []string{driveID}) {
		t.Fatalf("readlink = (%+v, %v)", readlink, err)
	}
	plan, err := c.V2MetaReadPlan(context.Background(), V2MetaReadPlanRequest{View: view, NodeID: "n_file", Length: 4})
	if err != nil || !reflect.DeepEqual(plan.PublishedFSID, []string{driveID}) {
		t.Fatalf("read-plan = (%+v, %v)", plan, err)
	}
	batch, err := c.V2MetaBatchRead(context.Background(), V2MetaBatchReadRequest{View: view, NodeIDs: []string{"n_file"}})
	if err != nil || !reflect.DeepEqual(batch.PublishedFSID, []string{driveID}) {
		t.Fatalf("batch-read = (%+v, %v)", batch, err)
	}
	if len(batch.Items) != 1 || batch.Items[0].Attr == nil || batch.Items[0].Attr.NodeID != "n_file" {
		t.Fatalf("batch attrs = %+v", batch.Items)
	}
	for _, path := range []string{"/v2/meta/capabilities", "/v2/meta/lookup", "/v2/meta/getattr", "/v2/meta/readdir", "/v2/meta/readlink", "/v2/meta/read-plan", "/v2/meta/batch-read"} {
		if !seen[path] {
			t.Errorf("published wire did not call %s", path)
		}
	}

	raw, err := json.Marshal(V2MetaLookupResponse{
		V2MetaResponseMeta: V2MetaResponseMeta{PublishedFSID: []string{driveID}},
		Attr:               V2MetaAttr{NodeID: "n_file"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "PublishedFSID") || strings.Contains(string(raw), "drive_a") {
		t.Fatalf("response meta leaked into JSON: %s", raw)
	}
}

func assertPublishedView(t *testing.T, view V2MetaView, wantDriveID string) {
	t.Helper()
	if view.Kind != V2MetaViewPublished || view.DriveID != wantDriveID {
		t.Errorf("view = %+v, want published/%s", view, wantDriveID)
	}
}

func validPublishedCapabilities(driveID string) *V2MetaCapabilitiesResponse {
	return &V2MetaCapabilitiesResponse{
		V2MetaResponseMeta: V2MetaResponseMeta{PublishedFSID: []string{driveID}},
		DriveID:            driveID,
		View:               V2MetaView{Kind: V2MetaViewPublished, DriveID: driveID},
		BaseRootPath:       "/",
		SupportedViews:     []string{string(V2MetaViewPublished)},
		RootID:             "root",
		ReadOnly:           true,
		PseudoRoots:        []string{},
		EventSeq:           1,
	}
}

func TestV2MetaPublishedCapabilitiesAndRootValidation(t *testing.T) {
	const driveID = "drive_a"
	for _, tc := range []struct {
		name   string
		mutate func(*V2MetaCapabilitiesResponse)
	}{
		{"valid", func(*V2MetaCapabilitiesResponse) {}},
		{"wrong drive_id", func(c *V2MetaCapabilitiesResponse) { c.DriveID = "other" }},
		{"wrong view kind", func(c *V2MetaCapabilitiesResponse) { c.View.Kind = V2MetaViewMain }},
		{"wrong view drive_id", func(c *V2MetaCapabilitiesResponse) { c.View.DriveID = "other" }},
		{"wrong base root", func(c *V2MetaCapabilitiesResponse) { c.BaseRootPath = "/sub" }},
		{"wrong root id", func(c *V2MetaCapabilitiesResponse) { c.RootID = "other" }},
		{"not read only", func(c *V2MetaCapabilitiesResponse) { c.ReadOnly = false }},
		{"missing supported view", func(c *V2MetaCapabilitiesResponse) { c.SupportedViews = []string{"main"} }},
		{"non-empty pseudo roots", func(c *V2MetaCapabilitiesResponse) { c.PseudoRoots = []string{"/p"} }},
		{"missing header", func(c *V2MetaCapabilitiesResponse) { c.PublishedFSID = nil }},
		{"duplicate header", func(c *V2MetaCapabilitiesResponse) { c.PublishedFSID = []string{driveID, driveID} }},
		{"wrong header", func(c *V2MetaCapabilitiesResponse) { c.PublishedFSID = []string{"other"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caps := validPublishedCapabilities(driveID)
			tc.mutate(caps)
			err := ValidateV2MetaPublishedCapabilities(caps, driveID)
			if tc.name == "valid" {
				if err != nil {
					t.Fatalf("valid capabilities rejected: %v", err)
				}
				return
			}
			assertPublishedProtocolError(t, err)
		})
	}

	validRoot := func() *V2MetaGetAttrResponse {
		return &V2MetaGetAttrResponse{
			V2MetaResponseMeta: V2MetaResponseMeta{PublishedFSID: []string{driveID}},
			Attr:               V2MetaAttr{NodeID: "root", Kind: V2MetaKindDir},
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*V2MetaGetAttrResponse)
	}{
		{"valid", func(*V2MetaGetAttrResponse) {}},
		{"not a dir", func(r *V2MetaGetAttrResponse) { r.Attr.Kind = V2MetaKindFile }},
		{"wrong node id", func(r *V2MetaGetAttrResponse) { r.Attr.NodeID = "n1" }},
		{"missing header", func(r *V2MetaGetAttrResponse) { r.PublishedFSID = nil }},
		{"duplicate header", func(r *V2MetaGetAttrResponse) { r.PublishedFSID = []string{driveID, driveID} }},
		{"wrong header", func(r *V2MetaGetAttrResponse) { r.PublishedFSID = []string{"other"} }},
	} {
		t.Run("root/"+tc.name, func(t *testing.T) {
			resp := validRoot()
			tc.mutate(resp)
			err := ValidateV2MetaPublishedRoot(resp, driveID)
			if tc.name == "valid" {
				if err != nil {
					t.Fatalf("valid root rejected: %v", err)
				}
				return
			}
			assertPublishedProtocolError(t, err)
		})
	}
	if err := ValidateV2MetaPublishedHeader([]string{driveID}, driveID); err != nil {
		t.Fatalf("valid header rejected: %v", err)
	}
	for _, values := range [][]string{nil, {}, {"other"}, {driveID, driveID}} {
		assertPublishedProtocolError(t, ValidateV2MetaPublishedHeader(values, driveID))
	}
}

func assertPublishedProtocolError(t *testing.T, err error) {
	t.Helper()
	var pe *PublishedError
	if !errors.As(err, &pe) {
		t.Fatalf("error = %T (%v), want *PublishedError", err, err)
	}
	if pe.Kind != PublishedErrorProtocol || pe.Errno != syscall.EIO {
		t.Fatalf("PublishedError = %+v, want kind=protocol errno=EIO", pe)
	}
	if errors.Is(err, syscall.ENOENT) {
		t.Fatalf("protocol error must not match ENOENT: %v", err)
	}
}

func publishedMetaErr(status int, code string, errno int, headers ...string) *V2MetaError {
	return &V2MetaError{
		StatusCode:    status,
		Code:          code,
		Errno:         errno,
		Message:       "test error",
		PublishedFSID: headers,
	}
}

func TestV2MetaPublishedErrorClassification(t *testing.T) {
	const driveID = "drive_a"
	for _, tc := range []struct {
		name       string
		verified   bool
		err        error
		wantKind   PublishedErrorKind
		wantErrno  syscall.Errno
		wantENOENT bool
	}{
		{"unverified bare 404", false, publishedMetaErr(404, "", 0), PublishedErrorUnsupported, syscall.EIO, false},
		{"unverified bare 400", false, publishedMetaErr(400, "", 0), PublishedErrorUnsupported, syscall.EIO, false},
		{"unverified bare 501", false, publishedMetaErr(501, "", 0), PublishedErrorUnsupported, syscall.EIO, false},
		{"unverified fs not found", false, publishedMetaErr(404, V2MetaErrCodePublishedFSNotFound, 2), PublishedErrorPermanent, syscall.EIO, false},
		{"unverified path not found", false, publishedMetaErr(404, V2MetaErrCodePublishedPathNotFound, 2, driveID), PublishedErrorProtocol, syscall.EIO, false},
		{"unverified unavailable", false, publishedMetaErr(503, V2MetaErrCodePublishedFSUnavailable, 11), PublishedErrorTransient, syscall.EAGAIN, false},
		{"unverified rate limited", false, publishedMetaErr(429, "", 0), PublishedErrorTransient, syscall.EAGAIN, false},
		{"unverified access denied", false, publishedMetaErr(403, V2MetaErrCodeAccessDenied, 13), PublishedErrorPermanent, syscall.EACCES, false},
		{"unverified timeout", false, publishedMetaErr(504, V2MetaErrCodeTimeout, 110), PublishedErrorTransient, syscall.ETIMEDOUT, false},
		{"verified path miss", true, publishedMetaErr(404, V2MetaErrCodePublishedPathNotFound, 2, driveID), PublishedErrorPermanent, syscall.ENOENT, true},
		{"verified path miss missing header", true, publishedMetaErr(404, V2MetaErrCodePublishedPathNotFound, 2), PublishedErrorProtocol, syscall.EIO, false},
		{"verified path miss duplicate header", true, publishedMetaErr(404, V2MetaErrCodePublishedPathNotFound, 2, driveID, driveID), PublishedErrorProtocol, syscall.EIO, false},
		{"verified path miss wrong header", true, publishedMetaErr(404, V2MetaErrCodePublishedPathNotFound, 2, "other"), PublishedErrorProtocol, syscall.EIO, false},
		{"verified fs not found", true, publishedMetaErr(404, V2MetaErrCodePublishedFSNotFound, 2), PublishedErrorPermanent, syscall.EIO, false},
		{"verified invalid argument", true, publishedMetaErr(400, V2MetaErrCodeInvalidArgument, 22), PublishedErrorPermanent, syscall.EINVAL, false},
		{"verified name too long", true, publishedMetaErr(400, V2MetaErrCodeNameTooLong, 36), PublishedErrorPermanent, syscall.ENAMETOOLONG, false},
		{"verified not a directory", true, publishedMetaErr(409, V2MetaErrCodeNotADirectory, 20), PublishedErrorPermanent, syscall.ENOTDIR, false},
		{"verified is a directory", true, publishedMetaErr(409, V2MetaErrCodeIsADirectory, 21), PublishedErrorPermanent, syscall.EISDIR, false},
		{"verified revision conflict", true, publishedMetaErr(409, V2MetaErrCodeRevisionConflict, 11), PublishedErrorPermanent, syscall.EAGAIN, false},
		{"verified range", true, publishedMetaErr(416, V2MetaErrCodeRangeNotSatisfiable, 22, driveID), PublishedErrorPermanent, syscall.ERANGE, false},
		{"verified range missing header", true, publishedMetaErr(416, V2MetaErrCodeRangeNotSatisfiable, 22), PublishedErrorProtocol, syscall.EIO, false},
		{"verified invalid argument wrong errno", true, publishedMetaErr(400, V2MetaErrCodeInvalidArgument, 99), PublishedErrorProtocol, syscall.EIO, false},
		{"verified unlisted conflict", true, publishedMetaErr(409, V2MetaErrCodeLayoutConflict, 22), PublishedErrorProtocol, syscall.EIO, false},
		{"verified read only", true, publishedMetaErr(403, V2MetaErrCodeReadOnly, 30), PublishedErrorPermanent, syscall.EROFS, false},
		{"verified access denied", true, publishedMetaErr(403, V2MetaErrCodeAccessDenied, 13), PublishedErrorPermanent, syscall.EACCES, false},
		{"verified unauthorized", true, publishedMetaErr(401, V2MetaErrCodeUnauthorized, 13), PublishedErrorPermanent, syscall.EACCES, false},
		{"verified unavailable", true, publishedMetaErr(503, V2MetaErrCodePublishedFSUnavailable, 11), PublishedErrorTransient, syscall.EAGAIN, false},
		{"verified internal", true, publishedMetaErr(500, V2MetaErrCodeInternal, 5), PublishedErrorTransient, syscall.EAGAIN, false},
		{"verified canceled", true, publishedMetaErr(499, V2MetaErrCodeCanceled, 125), PublishedErrorTransient, syscall.ECANCELED, false},
		{"verified timeout", true, publishedMetaErr(504, V2MetaErrCodeTimeout, 110), PublishedErrorTransient, syscall.ETIMEDOUT, false},
		{"verified unexpected 404", true, publishedMetaErr(404, "OTHER", 2), PublishedErrorProtocol, syscall.EIO, false},
		{"context canceled", true, context.Canceled, PublishedErrorTransient, syscall.ECANCELED, false},
		{"context deadline", true, context.DeadlineExceeded, PublishedErrorTransient, syscall.ETIMEDOUT, false},
		{"network timeout", true, &net.DNSError{Err: "timeout", IsTimeout: true}, PublishedErrorTransient, syscall.ETIMEDOUT, false},
		{"network failure", true, &net.DNSError{Err: "dns"}, PublishedErrorTransient, syscall.EAGAIN, false},
		{"protocol decode", true, &V2MetaProtocolError{Endpoint: "/v2/meta/getattr", Err: io.ErrUnexpectedEOF}, PublishedErrorProtocol, syscall.EIO, false},
		{"unknown error", true, errors.New("boom"), PublishedErrorProtocol, syscall.EIO, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyV2MetaPublishedError(tc.err, driveID, tc.verified)
			var pe *PublishedError
			if !errors.As(got, &pe) {
				t.Fatalf("error = %T (%v), want *PublishedError", got, got)
			}
			if pe.Kind != tc.wantKind || pe.Errno != tc.wantErrno {
				t.Fatalf("PublishedError = %+v, want kind=%s errno=%v", pe, tc.wantKind, tc.wantErrno)
			}
			if errors.Is(got, syscall.ENOENT) != tc.wantENOENT {
				t.Fatalf("errors.Is(%v, ENOENT) = %v, want %v", got, errors.Is(got, syscall.ENOENT), tc.wantENOENT)
			}
		})
	}

	for _, raw := range []*V2MetaError{
		publishedMetaErr(404, V2MetaErrCodePublishedFSNotFound, 2),
		publishedMetaErr(404, V2MetaErrCodePublishedPathNotFound, 2, driveID),
	} {
		if errors.Is(raw, syscall.ENOENT) || IsV2MetaNotFound(raw) || IsV2MetaUnsupported(raw) {
			t.Fatalf("raw published 404 leaked generic classification: %+v", raw)
		}
	}
	if !IsV2MetaNotFound(&V2MetaError{StatusCode: 404, Message: "main miss"}) {
		t.Fatal("generic main 404 IsV2MetaNotFound regressed")
	}
}

func TestV2MetaPublishedHeaderCaptureOnError(t *testing.T) {
	const driveID = "drive_a"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add(V2MetaPublishedFSIDHeader, driveID)
		w.Header().Add(V2MetaPublishedFSIDHeader, "drive_b")
		writeTestJSON(t, w, http.StatusNotFound, V2MetaErrorResponse{Code: V2MetaErrCodePublishedPathNotFound, Errno: 2, Message: "missing"})
	}))
	defer srv.Close()

	c := New(srv.URL, "key")
	_, err := c.V2MetaGetAttr(context.Background(), V2MetaGetAttrRequest{
		View: V2MetaView{Kind: V2MetaViewPublished, DriveID: driveID}, NodeID: "n1",
	})
	var me *V2MetaError
	if !errors.As(err, &me) {
		t.Fatalf("error = %T (%v), want *V2MetaError", err, err)
	}
	if !reflect.DeepEqual(me.PublishedFSID, []string{driveID, "drive_b"}) {
		t.Fatalf("error PublishedFSID = %v, want raw duplicate header values", me.PublishedFSID)
	}
	classified := ClassifyV2MetaPublishedError(me, driveID, true)
	assertPublishedProtocolError(t, classified)
}

func TestV2MetaCommitWriteMtimeMsSerialization(t *testing.T) {
	ctx := context.Background()
	var captured []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var raw map[string]any
		if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
			t.Fatalf("decode raw JSON: %v", err)
		}
		captured = append(captured, raw)
		writeTestJSON(t, w, http.StatusOK, V2MetaCommitWriteResponse{
			CommittedRevision: int64(len(captured) + 1),
			FileID:            "n1",
		})
	}))
	defer srv.Close()

	c := New(srv.URL, "key")

	// 1. Nil MtimeMs omits mtime_ms on the wire.
	if _, err := c.V2MetaCommitWrite(ctx, V2MetaCommitWriteRequest{
		NodeID:           "n1",
		Mode:             V2MetaCommitReplaceInline,
		ExpectedRevision: 1,
		InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("a")),
	}); err != nil {
		t.Fatalf("V2MetaCommitWrite nil mtime: %v", err)
	}
	if _, exists := captured[0]["mtime_ms"]; exists {
		t.Fatalf("nil MtimeMs should be omitted, got %v", captured[0])
	}

	// 2. Non-nil positive MtimeMs serializes exact millisecond timestamp.
	wantMs := int64(1700000123456)
	if _, err := c.V2MetaCommitWrite(ctx, V2MetaCommitWriteRequest{
		NodeID:           "n1",
		Mode:             V2MetaCommitPatchInline,
		ExpectedRevision: 2,
		InlineOffset:     1,
		InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("b")),
		MtimeMs:          &wantMs,
	}); err != nil {
		t.Fatalf("V2MetaCommitWrite positive mtime: %v", err)
	}
	if got, ok := captured[1]["mtime_ms"].(float64); !ok || int64(got) != wantMs {
		t.Fatalf("mtime_ms = %v (%T), want %d", captured[1]["mtime_ms"], captured[1]["mtime_ms"], wantMs)
	}

	// 3. Explicit zero MtimeMs serializes 0 rather than being omitted.
	zeroMs := int64(0)
	if _, err := c.V2MetaCommitWrite(ctx, V2MetaCommitWriteRequest{
		NodeID:           "n1",
		Mode:             V2MetaCommitPatchExtent,
		ExpectedRevision: 3,
		UploadID:         "up_1",
		NewSize:          4,
		MtimeMs:          &zeroMs,
	}); err != nil {
		t.Fatalf("V2MetaCommitWrite zero mtime: %v", err)
	}
	if got, ok := captured[2]["mtime_ms"].(float64); !ok || int64(got) != 0 {
		t.Fatalf("zero mtime_ms = %v (%T), want 0", captured[2]["mtime_ms"], captured[2]["mtime_ms"])
	}
}

func TestV2MetaPutPresignedRetryAfterAndTransportRetry(t *testing.T) {
	ctx := context.Background()

	// 1. Presigned PUT 503 preserves Retry-After duration via RetryAfter() method.
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/put-503":
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("<Error><Code>SlowDown</Code></Error>"))
		case "/put-403":
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("expired"))
		}
	}))
	defer s3Srv.Close()

	c := New("https://api.drive9.invalid", "k")
	err := c.V2MetaPutPresignedBlock(ctx, s3Srv.URL+"/put-503", nil, []byte("abc"))
	if err == nil || !strings.Contains(err.Error(), "presigned PUT: HTTP 503:") {
		t.Fatalf("PUT 503 err = %v", err)
	}
	var ra interface{ RetryAfter() time.Duration }
	if !errors.As(err, &ra) || ra.RetryAfter() != 2*time.Second {
		t.Fatalf("PUT 503 RetryAfter = %v, want 2s", err)
	}
	err403 := c.V2MetaPutPresignedBlock(ctx, s3Srv.URL+"/put-403", nil, []byte("abc"))
	if !IsPresignExpired(err403) {
		t.Fatalf("PUT 403 IsPresignExpired = false, err=%v", err403)
	}

	// 2. isV2MetaRetryableTransportError allows per-request DeadlineExceeded when caller ctx is live.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if !isV2MetaRetryableTransportError(ctx, context.DeadlineExceeded) {
		t.Fatal("expected per-request DeadlineExceeded retryable while caller ctx is live")
	}
	if isV2MetaRetryableTransportError(canceledCtx, context.DeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded non-retryable when caller ctx is canceled")
	}
	if isV2MetaRetryableTransportError(ctx, context.Canceled) {
		t.Fatal("expected context.Canceled non-retryable")
	}
	for _, te := range []error{
		syscall.ECONNABORTED,
		syscall.ECONNREFUSED,
		errors.New("stream error: stream ID 3; INTERNAL_ERROR"),
		errors.New("http2: server sent GOAWAY"),
		errors.New("ENHANCE_YOUR_CALM"),
	} {
		if !isV2MetaRetryableTransportError(ctx, te) {
			t.Fatalf("expected transport error %v retryable", te)
		}
	}

	// 3. Idempotent alloc-write retries after per-request http.Client.Timeout while caller ctx is live.
	var attempts atomic.Int32
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			time.Sleep(120 * time.Millisecond)
		}
		writeTestJSON(t, w, http.StatusOK, V2MetaAllocWriteResponse{UploadID: "up_timeout_ok"})
	}))
	defer slowSrv.Close()

	timeoutClient := New(slowSrv.URL, "k")
	timeoutClient.httpClient.Timeout = 40 * time.Millisecond
	resp, err := timeoutClient.V2MetaAllocWrite(ctx, V2MetaAllocWriteRequest{
		NodeID:           "n1",
		ExpectedRevision: 1,
		NewSize:          4,
		IdempotencyKey:   "idem-timeout",
	})
	if err != nil || resp.UploadID != "up_timeout_ok" {
		t.Fatalf("V2MetaAllocWrite timeout retry = (%+v, %v), attempts=%d", resp, err, attempts.Load())
	}
	if attempts.Load() < 2 {
		t.Fatalf("attempts = %d, want >= 2", attempts.Load())
	}
}

func TestV2MetaPublishedBatchResponseLimits(t *testing.T) {
	const limit = 4 << 20
	const valid = `{"items":[{"node_id":"a","status":"OK","revision":2,"inline_data_base64":""}]}`
	large := strings.Replace(valid, `"inline_data_base64":""`, `"inline_data_base64":"`+base64.StdEncoding.EncodeToString(make([]byte, limit))+`"`, 1)
	padded := valid + strings.Repeat(" ", limit-len(valid))
	for _, tc := range []struct {
		name, body     string
		compress, fail bool
	}{
		{"exact", padded, false, false}, {"exact-gzip", padded, true, false},
		{"over", padded + " ", false, true}, {"over-gzip", padded + " ", true, true},
		{"trailing", valid + " {}", false, true}, {"null", strings.Replace(valid, `"revision":2`, `"revision":null`, 1), false, true},
		{"missing-data", strings.Replace(valid, `,"inline_data_base64":""`, "", 1), false, true},
		{"missing-attr-size", strings.Replace(valid, `"status"`, `"attr":{"node_id":"a","kind":"file","revision":2,"mode":0,"nlink":1,"mtime_ms":0,"ctime_ms":0},"status"`, 1), false, true},
		{"active", large, false, false}, {"explicit", large, false, false}, {"main", large, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v2/meta/batch-read" {
					t.Error("wrong HTTP endpoint")
				}
				w.Header().Set(V2MetaPublishedFSIDHeader, "drive_a")
				if tc.compress {
					w.Header().Set("Content-Encoding", "gzip")
				}
				w.(http.Flusher).Flush()
				if tc.compress {
					g := gzip.NewWriter(w)
					_, _ = io.WriteString(g, tc.body)
					_ = g.Close()
				} else {
					_, _ = io.WriteString(w, tc.body)
				}
			}))
			defer srv.Close()
			c := New(srv.URL, "k")
			req := V2MetaBatchReadRequest{View: V2MetaView{Kind: V2MetaViewPublished, DriveID: "drive_a"}, NodeIDs: []string{"a"}}
			var resp *V2MetaBatchReadResponse
			var err error
			if tc.name == "main" || tc.name == "explicit" {
				if tc.name == "main" {
					req.View = V2MetaView{}
				}
				resp, err = c.V2MetaBatchRead(t.Context(), req)
			} else {
				resp, err = c.V2MetaPublishedBatchRead(t.Context(), req, tc.name != "active")
			}
			if tc.fail {
				var pe *PublishedError
				if !errors.As(err, &pe) {
					err = ClassifyV2MetaPublishedError(err, "drive_a", true)
				}
				if resp != nil || !errors.As(err, &pe) || pe.Kind != PublishedErrorProtocol || pe.Errno != syscall.EIO {
					t.Fatalf("expected protocol error, got %v", err)
				}
				return
			}
			if err != nil || resp == nil || len(resp.Items) != 1 || resp.Items[0].NodeID != "a" || ValidateV2MetaPublishedHeader(resp.PublishedFSID, "drive_a") != nil {
				t.Fatal("missing response or proof", err)
			}
			if tc.body == large && len(resp.Items[0].InlineDataBase64) != base64.StdEncoding.EncodedLen(limit) {
				t.Fatal("truncated large response")
			}
		})
	}
}

func TestV2MetaPublishedBatchAttempts(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		first, attempts, want int
	}{
		{"503-retry", 503, 2, 200}, {"503-exhausted", 503, 3, 503}, {"transport", 0, 2, 200}, {"deadline", 503, 1, 503}, {"server-cancel", 499, 1, 499}, {"server-timeout", 504, 1, 504},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req V2MetaBatchReadRequest
				decodeStrictJSON(t, r, &req)
				if req.View.DriveID != "drive_a" || req.View.Kind != V2MetaViewPublished || !reflect.DeepEqual(req.NodeIDs, []string{"a"}) {
					t.Errorf("wire %+v", req)
				}
				attempt := int(calls.Add(1))
				if tc.name == "transport" && attempt == 1 {
					panic(http.ErrAbortHandler)
				}
				if tc.name == "deadline" {
					w.Header().Set("Retry-After", "4")
				}
				if attempt == 1 || tc.want != 200 {
					w.WriteHeader(tc.first)
					return
				}
				w.Header().Set(V2MetaPublishedFSIDHeader, "drive_a")
				writeTestJSON(t, w, 200, V2MetaBatchReadResponse{Items: []V2MetaBatchItem{{NodeID: "a", Revision: 2, Status: V2MetaBatchStatusOK}}})
			}))
			defer srv.Close()
			timeout := 5 * time.Second
			if tc.name == "deadline" {
				timeout = time.Second
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			resp, err := New(srv.URL, "k").V2MetaPublishedBatchRead(ctx, V2MetaBatchReadRequest{View: V2MetaView{Kind: V2MetaViewPublished, DriveID: "drive_a"}, NodeIDs: []string{"a"}}, true)
			cancel()
			if int(calls.Load()) != tc.attempts {
				t.Fatalf("attempts %d, want %d, err=%v", calls.Load(), tc.attempts, err)
			}
			if tc.want == 200 {
				if err != nil || resp == nil || len(resp.Items) != 1 {
					t.Fatal(err)
				}
			} else {
				var pe *PublishedError
				if !errors.As(ClassifyV2MetaPublishedError(err, "drive_a", true), &pe) || pe.StatusCode != tc.want || pe.Kind != PublishedErrorTransient {
					t.Fatalf("status %d: %v", tc.want, err)
				}
			}
		})
	}
}

type batchReadBody struct {
	*strings.Reader
	end          error
	read, closed bool
}

func (b *batchReadBody) Read(dst []byte) (int, error) {
	b.read = true
	if b.Len() == 0 {
		return 0, b.end
	}
	return b.Reader.Read(dst)
}
func (b *batchReadBody) Close() error { b.closed = true; return nil }

func TestV2MetaPublishedBatchProofBeforeBody(t *testing.T) {
	for _, demand := range []bool{true, false} {
		for _, tc := range []struct {
			header []string
			end    error
			valid  bool
		}{
			{nil, context.DeadlineExceeded, false}, {[]string{"drive_b"}, context.Canceled, false},
			{[]string{"drive_a", "drive_a"}, context.DeadlineExceeded, false},
			{[]string{"drive_a"}, context.Canceled, true}, {[]string{"drive_a"}, context.DeadlineExceeded, true},
		} {
			b := &batchReadBody{Reader: strings.NewReader(`{"items":[]}`), end: tc.end}
			c := New("http://127.0.0.1", "k")
			c.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				h := make(http.Header)
				for _, id := range tc.header {
					h.Add(V2MetaPublishedFSIDHeader, id)
				}
				return &http.Response{StatusCode: 200, Header: h, Body: b}, nil
			})}
			got, err := c.V2MetaPublishedBatchRead(t.Context(), V2MetaBatchReadRequest{View: V2MetaView{Kind: V2MetaViewPublished, DriveID: "drive_a"}, NodeIDs: []string{"a"}}, demand)
			if got != nil || !b.closed || b.read != tc.valid {
				t.Errorf("demand=%v header=%v read=%v closed=%v err=%v", demand, tc.header, b.read, b.closed, err)
			}
			if tc.valid {
				if !errors.Is(err, tc.end) {
					t.Errorf("demand=%v lost %v: %v", demand, tc.end, err)
				}
			} else if !errors.Is(err, syscall.EIO) || errors.Is(err, tc.end) {
				t.Errorf("wrong proof classification: %v", err)
			}
		}
	}
}
