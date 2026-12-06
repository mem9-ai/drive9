package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/c4pt0r/agfs/agfs-server/pkg/filesystem"
	"github.com/go-sql-driver/mysql"

	"github.com/mem9-ai/drive9/internal/testtidb"
	"github.com/mem9-ai/drive9/pkg/backend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/datastore"
	"github.com/mem9-ai/drive9/pkg/encrypt"
	"github.com/mem9-ai/drive9/pkg/mcp"
	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/s3client"
	"github.com/mem9-ai/drive9/pkg/tenant"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

func setMetaRequest(t *testing.T, ts *httptest.Server, path, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs"+path+"?setmeta=1", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

type setMetaStatResponse struct {
	Revision    int64             `json:"revision"`
	Description string            `json:"description"`
	Tags        map[string]string `json:"tags"`
}

func statMetadata(t *testing.T, ts *httptest.Server, path string) setMetaStatResponse {
	t.Helper()
	resp, err := http.Get(ts.URL + "/v1/fs" + path + "?stat=1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stat metadata: %d", resp.StatusCode)
	}
	var out setMetaStatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode metadata: %v", err)
	}
	return out
}

func TestSetMetaUpdateTagsAndDescription(t *testing.T) {
	s := newTestServer(t)
	ts := httptest.NewServer(s)
	defer ts.Close()

	writeReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/fs/meta.txt", strings.NewReader("hello metadata"))
	writeReq.Header.Add("X-Dat9-Tag", "owner=alice")
	writeReq.Header.Add("X-Dat9-Description", "initial description")
	writeResp, err := http.DefaultClient.Do(writeReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = writeResp.Body.Close()
	if writeResp.StatusCode != http.StatusOK {
		t.Fatalf("write: %d", writeResp.StatusCode)
	}

	before := statMetadata(t, ts, "/meta.txt")
	if before.Tags["owner"] != "alice" || before.Description != "initial description" {
		t.Fatalf("unexpected initial metadata: %+v", before)
	}

	// Replace tags only; description must stay unchanged.
	resp := setMetaRequest(t, ts, "/meta.txt", `{"tags":{"owner":"bob","env":"prod"}}`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("setmeta tags: %d", resp.StatusCode)
	}
	after := statMetadata(t, ts, "/meta.txt")
	if len(after.Tags) != 2 || after.Tags["owner"] != "bob" || after.Tags["env"] != "prod" {
		t.Fatalf("tags after setmeta: %+v", after.Tags)
	}
	if after.Description != "initial description" {
		t.Fatalf("description changed unexpectedly: %q", after.Description)
	}
	if after.Revision != before.Revision {
		t.Fatalf("revision bumped by setmeta: %d -> %d", before.Revision, after.Revision)
	}

	// Update description only; tags must stay unchanged.
	resp = setMetaRequest(t, ts, "/meta.txt", `{"description":"updated description"}`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("setmeta description: %d", resp.StatusCode)
	}
	after = statMetadata(t, ts, "/meta.txt")
	if after.Description != "updated description" {
		t.Fatalf("description after setmeta: %q", after.Description)
	}
	if len(after.Tags) != 2 || after.Tags["owner"] != "bob" {
		t.Fatalf("tags changed unexpectedly: %+v", after.Tags)
	}

	// Clear both.
	resp = setMetaRequest(t, ts, "/meta.txt", `{"tags":{},"description":""}`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("setmeta clear: %d", resp.StatusCode)
	}
	after = statMetadata(t, ts, "/meta.txt")
	if len(after.Tags) != 0 {
		t.Fatalf("tags after clear: %+v", after.Tags)
	}
	if after.Description != "" {
		t.Fatalf("description after clear: %q", after.Description)
	}
}

func TestSetMetaErrors(t *testing.T) {
	s := newTestServer(t)
	ts := httptest.NewServer(s)
	defer ts.Close()

	writeReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/fs/exists.txt", strings.NewReader("data"))
	writeResp, err := http.DefaultClient.Do(writeReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = writeResp.Body.Close()
	if writeResp.StatusCode != http.StatusOK {
		t.Fatalf("write: %d", writeResp.StatusCode)
	}

	mkdirReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs/dir?mkdir=1", nil)
	mkdirResp, err := http.DefaultClient.Do(mkdirReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = mkdirResp.Body.Close()
	if mkdirResp.StatusCode != http.StatusOK {
		t.Fatalf("mkdir: %d", mkdirResp.StatusCode)
	}

	cases := []struct {
		name string
		path string
		body string
		want int
	}{
		{"not found", "/missing.txt", `{"tags":{"a":"b"}}`, http.StatusNotFound},
		{"empty update", "/exists.txt", `{}`, http.StatusBadRequest},
		{"invalid tag", "/exists.txt", `{"tags":{"a=b":"v"}}`, http.StatusBadRequest},
		{"invalid body", "/exists.txt", `not-json`, http.StatusBadRequest},
		{"directory", "/dir", `{"tags":{"a":"b"}}`, http.StatusBadRequest},
		{"description too long", "/exists.txt", `{"description":"` + strings.Repeat("x", backend.MaxDescriptionLen+1) + `"}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := setMetaRequest(t, ts, tc.path, tc.body)
			_ = resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("setmeta %s: status = %d, want %d", tc.name, resp.StatusCode, tc.want)
			}
		})
	}

	t.Run("body too large", func(t *testing.T) {
		resp := setMetaRequest(t, ts, "/exists.txt", `{"description":"`+strings.Repeat("x", maxSetMetaBodyBytes)+`"}`)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("setmeta oversized body: status = %d, want 413", resp.StatusCode)
		}
	})

	t.Run("explicit blank or duplicate conditional headers fail closed", func(t *testing.T) {
		for _, hdrFn := range []func(*http.Request){
			func(r *http.Request) { r.Header.Set("X-Dat9-Expected-Revision", "") },
			func(r *http.Request) { r.Header.Set("X-Dat9-Expected-Revision", "   ") },
			func(r *http.Request) { r.Header.Set("X-Dat9-Expected-Revision", "0") },
			func(r *http.Request) { r.Header.Set("X-Dat9-Expected-Revision", "-1") },
			func(r *http.Request) {
				r.Header.Add("X-Dat9-Expected-Revision", "1")
				r.Header.Add("X-Dat9-Expected-Revision", "2")
			},
			func(r *http.Request) { r.Header.Set("X-Dat9-Expected-Resource", "") },
			func(r *http.Request) { r.Header.Set("X-Dat9-Expected-Resource", "   ") },
			func(r *http.Request) {
				r.Header.Add("X-Dat9-Expected-Resource", "res-1")
				r.Header.Add("X-Dat9-Expected-Resource", "res-2")
			},
		} {
			req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs/exists.txt?setmeta=1", strings.NewReader(`{"description":"x"}`))
			if err != nil {
				t.Fatal(err)
			}
			hdrFn(req)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("headers %v: status = %d, want 400", req.Header, resp.StatusCode)
			}
		}
	})
}

// Scoped tokens may setmeta only within their write-scoped zones.
func TestSetMetaScopedTokenZones(t *testing.T) {
	s3Dir, err := os.MkdirTemp("", "dat9-srv-s3-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(s3Dir) })
	initServerTenantSchema(t, testDSN)
	store, err := datastore.Open(testDSN)
	if err != nil {
		t.Fatal(err)
	}
	testtidb.ResetDB(t, store.DB())
	t.Cleanup(func() { _ = store.Close() })
	s3c, err := s3client.NewLocal(s3Dir, "/s3")
	if err != nil {
		t.Fatal(err)
	}
	b, err := backend.NewWithS3(store, s3c)
	if err != nil {
		t.Fatal(err)
	}
	s := NewWithConfig(Config{Backend: b})
	t.Cleanup(func() { s.Close() })

	if _, _, err := b.WriteCtxIfRevisionWithTagsResult(context.Background(), "/allowed/f.txt", []byte("data"), 0,
		filesystem.WriteFlagCreate|filesystem.WriteFlagTruncate, -1, nil, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.WriteCtxIfRevisionWithTagsResult(context.Background(), "/denied/f.txt", []byte("data"), 0,
		filesystem.WriteFlagCreate|filesystem.WriteFlagTruncate, -1, nil, ""); err != nil {
		t.Fatal(err)
	}

	scope := &TenantScope{
		IsScoped: true,
		Backend:  b,
		FSScopes: []FSScope{{Prefix: "/allowed", Ops: map[FSOp]bool{FSOpRead: true, FSOpWrite: true}}},
	}
	doSetMeta := func(path string) int {
		r := httptest.NewRequest(http.MethodPost, "/v1/fs"+path+"?setmeta=1", strings.NewReader(`{"tags":{"a":"b"}}`))
		r = r.WithContext(withScope(r.Context(), scope))
		w := httptest.NewRecorder()
		s.handleSetMeta(w, r, path)
		return w.Result().StatusCode
	}
	if got := doSetMeta("/allowed/f.txt"); got != http.StatusOK {
		t.Fatalf("in-zone setmeta status = %d, want 200", got)
	}
	if got := doSetMeta("/denied/f.txt"); got != http.StatusForbidden {
		t.Fatalf("out-of-zone setmeta status = %d, want 403", got)
	}
}

func TestStatMetadataIncludesStorageTypeAndContentLayout(t *testing.T) {
	s := newTestServer(t)
	ts := httptest.NewServer(s)
	defer ts.Close()

	writeReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/fs/layout.txt", strings.NewReader("hello layout"))
	writeResp, err := http.DefaultClient.Do(writeReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = writeResp.Body.Close()
	if writeResp.StatusCode != http.StatusOK {
		t.Fatalf("write: %d", writeResp.StatusCode)
	}

	fileResp, err := http.Get(ts.URL + "/v1/fs/layout.txt?stat=1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fileResp.Body.Close() }()
	if fileResp.StatusCode != http.StatusOK {
		t.Fatalf("file stat=1 status = %d", fileResp.StatusCode)
	}
	if got := fileResp.Header.Get("X-Dat9-Storage-Type"); got != string(datastore.StorageDB9) {
		t.Fatalf("X-Dat9-Storage-Type = %q, want %q", got, datastore.StorageDB9)
	}
	if got := fileResp.Header.Get("X-Dat9-Content-Layout"); got != string(datastore.ContentLayoutSingle) {
		t.Fatalf("X-Dat9-Content-Layout = %q, want %q", got, datastore.ContentLayoutSingle)
	}
	var fileBody map[string]any
	if err := json.NewDecoder(fileResp.Body).Decode(&fileBody); err != nil {
		t.Fatalf("decode file stat=1: %v", err)
	}
	if fileBody["storage_type"] != string(datastore.StorageDB9) || fileBody["content_layout"] != string(datastore.ContentLayoutSingle) {
		t.Fatalf("file stat=1 body = %+v, want storage_type=db9 content_layout=single", fileBody)
	}

	mkdirReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs/meta-dir?mkdir=1", nil)
	mkdirResp, err := http.DefaultClient.Do(mkdirReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = mkdirResp.Body.Close()
	if mkdirResp.StatusCode != http.StatusOK {
		t.Fatalf("mkdir: %d", mkdirResp.StatusCode)
	}

	dirResp, err := http.Get(ts.URL + "/v1/fs/meta-dir?stat=1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dirResp.Body.Close() }()
	if dirResp.StatusCode != http.StatusOK {
		t.Fatalf("dir stat=1 status = %d", dirResp.StatusCode)
	}
	if got := dirResp.Header.Get("X-Dat9-Storage-Type"); got != "" {
		t.Fatalf("dir X-Dat9-Storage-Type = %q, want empty", got)
	}
	if got := dirResp.Header.Get("X-Dat9-Content-Layout"); got != "" {
		t.Fatalf("dir X-Dat9-Content-Layout = %q, want empty", got)
	}
	var dirBody map[string]any
	if err := json.NewDecoder(dirResp.Body).Decode(&dirBody); err != nil {
		t.Fatalf("decode dir stat=1: %v", err)
	}
	if _, has := dirBody["storage_type"]; has {
		t.Fatalf("dir stat=1 unexpectedly included storage_type: %+v", dirBody)
	}
	if _, has := dirBody["content_layout"]; has {
		t.Fatalf("dir stat=1 unexpectedly included content_layout: %+v", dirBody)
	}
}

func TestSetMetaExpectedRevisionAndResourcePrecondition(t *testing.T) {
	s := newTestServer(t)
	ts := httptest.NewServer(s)
	defer ts.Close()

	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/fs/fenced.txt", strings.NewReader("v1"))
	putReq.Header.Set("X-Dat9-Description", "v1-desc")
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	var putBody struct {
		Revision   int64  `json:"revision"`
		ResourceID string `json:"resource_id"`
	}
	if err := json.NewDecoder(putResp.Body).Decode(&putBody); err != nil {
		t.Fatalf("decode put body: %v", err)
	}
	_ = putResp.Body.Close()
	if putBody.Revision != 1 || putBody.ResourceID == "" {
		t.Fatalf("unexpected put body: %+v", putBody)
	}

	// Delete and recreate at revision 1 with a new resource_id and description.
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/v1/fs/fenced.txt", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()

	put2Req, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/fs/fenced.txt", strings.NewReader("replacement"))
	put2Req.Header.Set("X-Dat9-Description", "replacement-desc")
	put2Resp, err := http.DefaultClient.Do(put2Req)
	if err != nil {
		t.Fatal(err)
	}
	var put2Body struct {
		Revision   int64  `json:"revision"`
		ResourceID string `json:"resource_id"`
	}
	_ = json.NewDecoder(put2Resp.Body).Decode(&put2Body)
	_ = put2Resp.Body.Close()

	// Stale resource_id (even though revision is also 1!) must 409 and preserve replacement-desc.
	staleResReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs/fenced.txt?setmeta=1", strings.NewReader(`{"description":""}`))
	staleResReq.Header.Set("Content-Type", "application/json")
	staleResReq.Header.Set("X-Dat9-Expected-Revision", "1")
	staleResReq.Header.Set("X-Dat9-Expected-Resource", putBody.ResourceID)
	staleResResp, err := http.DefaultClient.Do(staleResReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = staleResResp.Body.Close()
	if staleResResp.StatusCode != http.StatusConflict {
		t.Fatalf("stale resource setmeta status = %d, want 409", staleResResp.StatusCode)
	}
	if got := statMetadata(t, ts, "/fenced.txt").Description; got != "replacement-desc" {
		t.Fatalf("replacement description wiped by stale resource setmeta: got %q", got)
	}

	// Explicit non-positive or malformed X-Dat9-Expected-Revision headers must 400 and never silently bypass CAS.
	for _, badHeader := range []string{"0", "-1", "not-a-number"} {
		badReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs/fenced.txt?setmeta=1", strings.NewReader(`{"description":""}`))
		badReq.Header.Set("Content-Type", "application/json")
		badReq.Header.Set("X-Dat9-Expected-Revision", badHeader)
		badResp, err := http.DefaultClient.Do(badReq)
		if err != nil {
			t.Fatal(err)
		}
		_ = badResp.Body.Close()
		if badResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("X-Dat9-Expected-Revision=%q status = %d, want 400", badHeader, badResp.StatusCode)
		}
		if got := statMetadata(t, ts, "/fenced.txt").Description; got != "replacement-desc" {
			t.Fatalf("description mutated on rejected Expected-Revision=%q: got %q", badHeader, got)
		}
	}

	// Stale revision on matching resource_id must also 409.
	staleRevReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs/fenced.txt?setmeta=1", strings.NewReader(`{"description":""}`))
	staleRevReq.Header.Set("Content-Type", "application/json")
	staleRevReq.Header.Set("X-Dat9-Expected-Revision", "99")
	staleRevReq.Header.Set("X-Dat9-Expected-Resource", put2Body.ResourceID)
	staleRevResp, err := http.DefaultClient.Do(staleRevReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = staleRevResp.Body.Close()
	if staleRevResp.StatusCode != http.StatusConflict {
		t.Fatalf("stale revision setmeta status = %d, want 409", staleRevResp.StatusCode)
	}

	// Matching revision and resource_id clears description cleanly.
	okReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fs/fenced.txt?setmeta=1", strings.NewReader(`{"description":""}`))
	okReq.Header.Set("Content-Type", "application/json")
	okReq.Header.Set("X-Dat9-Expected-Revision", "1")
	okReq.Header.Set("X-Dat9-Expected-Resource", put2Body.ResourceID)
	okResp, err := http.DefaultClient.Do(okReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("matching precondition setmeta status = %d, want 200", okResp.StatusCode)
	}
	if got := statMetadata(t, ts, "/fenced.txt").Description; got != "" {
		t.Fatalf("description after matching clear = %q, want empty", got)
	}
}

func TestRealServerMultipartCompleteReceiptsAndScopedMCPWriteAndPagedList(t *testing.T) {
	if testDSN == "" {
		t.Skip("no test database available")
	}

	// 1. Verify V1 /v1/uploads/{id}/complete returns positive revision and resource_id.
	sV1, s3V1 := newTestServerWithS3(t)
	tsV1 := httptest.NewServer(sV1)
	t.Cleanup(tsV1.Close)

	v1Body := bytes.Repeat([]byte("v"), 1<<20)
	v1InitReq, _ := http.NewRequest(http.MethodPut, tsV1.URL+"/v1/fs/v1-complete-receipt.bin", bytes.NewReader(v1Body))
	v1InitReq.ContentLength = int64(len(v1Body))
	v1InitReq.Header.Set("X-Dat9-Part-Checksums", partChecksumHeader(v1Body))
	v1InitResp, err := http.DefaultClient.Do(v1InitReq)
	if err != nil {
		t.Fatal(err)
	}
	var v1Plan backend.UploadPlan
	if err := json.NewDecoder(v1InitResp.Body).Decode(&v1Plan); err != nil {
		t.Fatalf("decode v1 plan: %v", err)
	}
	_ = v1InitResp.Body.Close()
	v1Upload, err := sV1.fallback.GetUpload(context.Background(), v1Plan.UploadID)
	if err != nil {
		t.Fatalf("GetUpload: %v", err)
	}
	for _, p := range v1Plan.Parts {
		start := int64(p.Number-1) * v1Plan.PartSize
		end := start + p.Size
		if _, err := s3V1.UploadPart(context.Background(), v1Upload.S3UploadID, p.Number, bytes.NewReader(v1Body[start:end])); err != nil {
			t.Fatalf("UploadPart %d: %v", p.Number, err)
		}
	}
	v1CompReq, _ := http.NewRequest(http.MethodPost, tsV1.URL+"/v1/uploads/"+v1Plan.UploadID+"/complete", nil)
	v1CompResp, err := http.DefaultClient.Do(v1CompReq)
	if err != nil {
		t.Fatal(err)
	}
	var v1CompBody struct {
		Status     string `json:"status"`
		Revision   int64  `json:"revision"`
		ResourceID string `json:"resource_id"`
	}
	if err := json.NewDecoder(v1CompResp.Body).Decode(&v1CompBody); err != nil {
		t.Fatalf("decode v1 complete body: %v", err)
	}
	_ = v1CompResp.Body.Close()
	v1Stat, err := client.New(tsV1.URL, "").StatCtx(context.Background(), "/v1-complete-receipt.bin")
	if err != nil {
		t.Fatalf("StatCtx v1-multi.bin: %v", err)
	}
	if v1CompResp.StatusCode != http.StatusOK || v1CompBody.Status != "ok" || v1CompBody.Revision != 1 || v1CompBody.ResourceID == "" || v1CompBody.ResourceID != v1Stat.ResourceID {
		t.Fatalf("unexpected v1 complete receipt: status=%d body=%+v statRes=%q", v1CompResp.StatusCode, v1CompBody, v1Stat.ResourceID)
	}

	// 2. Real multi-tenant Server + LocalS3 (/s3/) + issued fs_scoped token + MCP Server:
	//    Verify V2 multipart write (> InlineThreshold, AND fs_scoped default multipart path)
	//    with description="" clears existing description cleanly AND paged ?list=1&limit=&after= works.
	metaStore, err := meta.Open(testDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = metaStore.Close() })
	_, _ = metaStore.DB().Exec("DELETE FROM tenant_api_key_fs_scopes")
	_, _ = metaStore.DB().Exec("DELETE FROM tenant_api_keys")
	_, _ = metaStore.DB().Exec("DELETE FROM tenants")

	ts := httptest.NewUnstartedServer(nil)
	ts.Start()
	t.Cleanup(ts.Close)

	master := make([]byte, 32)
	_, _ = rand.Read(master)
	enc, err := encrypt.NewLocalAESEncryptor(master)
	if err != nil {
		t.Fatal(err)
	}
	s3Dir := mustTempDir(t)
	pool := tenant.NewPool(tenant.PoolConfig{S3Dir: s3Dir, PublicURL: ts.URL}, enc)
	t.Cleanup(pool.Close)

	tokenSecret := make([]byte, 32)
	_, _ = rand.Read(tokenSecret)

	parsed, err := mysql.ParseDSN(testDSN)
	if err != nil {
		t.Fatal(err)
	}
	host, port := "127.0.0.1", 3306
	if parsed.Addr != "" {
		h, p, splitErr := net.SplitHostPort(parsed.Addr)
		if splitErr != nil {
			t.Fatalf("SplitHostPort(%q): %v", parsed.Addr, splitErr)
		}
		pNum, convErr := strconv.Atoi(p)
		if convErr != nil {
			t.Fatalf("Atoi port %q: %v", p, convErr)
		}
		if h != "" {
			host = h
		}
		port = pNum
	}
	tenantID := token.NewID()
	tenantDSN := fmt.Sprintf("%s:%s@tcp(%s)/%s?parseTime=true", parsed.User, parsed.Passwd, net.JoinHostPort(host, strconv.Itoa(port)), parsed.DBName)
	initServerTenantSchema(t, tenantDSN)
	tStore, err := datastore.Open(tenantDSN)
	if err != nil {
		t.Fatal(err)
	}
	testtidb.ResetDB(t, tStore.DB())
	_ = tStore.Close()

	passCipher, err := pool.Encrypt(context.Background(), []byte(parsed.Passwd))
	if err != nil {
		t.Fatal(err)
	}
	ownerTok, err := token.IssueToken(tokenSecret, tenantID, 1)
	if err != nil {
		t.Fatal(err)
	}
	tokCipher, err := pool.Encrypt(context.Background(), []byte(ownerTok))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := metaStore.InsertTenant(context.Background(), &meta.Tenant{
		ID:               tenantID,
		Status:           meta.TenantActive,
		DBHost:           host,
		DBPort:           port,
		DBUser:           parsed.User,
		DBPasswordCipher: passCipher,
		DBName:           parsed.DBName,
		DBTLS:            false,
		Provider:         tenant.ProviderDB9,
		SchemaVersion:    1,
		CreatedAt:        now,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("InsertTenant: %v", err)
	}
	if err := metaStore.InsertAPIKey(context.Background(), &meta.APIKey{
		ID:            token.NewID(),
		TenantID:      tenantID,
		KeyName:       "default",
		JWTHash:       token.HashToken(ownerTok),
		JWTCiphertext: tokCipher,
		TokenVersion:  1,
		Status:        meta.APIKeyActive,
		IssuedAt:      now,
		CreatedAt:     now,
		UpdatedAt:     now,
	}); err != nil {
		t.Fatalf("InsertAPIKey: %v", err)
	}

	srv := NewWithConfig(Config{
		Meta:            metaStore,
		Pool:            pool,
		S3Dir:           s3Dir,
		TokenSecret:     tokenSecret,
		InlineThreshold: 64,
	})
	t.Cleanup(srv.Close)
	ts.Config.Handler = srv

	// Mint a real fs_scoped token restricted to :/workspace/.
	mintReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/tokens",
		strings.NewReader(`{"ttl_seconds":3600,"scopes":[{"prefix":":/workspace/","ops":["read","list","write","delete"]}]}`))
	mintReq.Header.Set("Authorization", "Bearer "+ownerTok)
	mintReq.Header.Set("Content-Type", "application/json")
	mintResp, err := http.DefaultClient.Do(mintReq)
	if err != nil {
		t.Fatal(err)
	}
	var minted scopedTokenResponse
	if err := json.NewDecoder(mintResp.Body).Decode(&minted); err != nil {
		t.Fatalf("decode minted scoped token: %v", err)
	}
	_ = mintResp.Body.Close()
	if mintResp.StatusCode != http.StatusCreated || minted.Token == "" {
		t.Fatalf("mint scoped token status=%d body=%+v", mintResp.StatusCode, minted)
	}

	scopedCli := client.New(ts.URL, minted.Token)
	mcpBe, err := mcp.NewClientBackend(scopedCli)
	if err != nil {
		t.Fatalf("mcp.NewClientBackend: %v", err)
	}
	mcpSrv, err := mcp.NewWithConfig(mcp.Config{
		Backend:    mcpBe,
		RootPrefix: "/workspace",
	})
	if err != nil {
		t.Fatalf("mcp.NewWithConfig: %v", err)
	}

	callMCPTool := func(id int, name string, args map[string]any) mcp.CallToolResult {
		t.Helper()
		reqBytes, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      name,
				"arguments": args,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := mcpSrv.Serve(context.Background(), bytes.NewReader(append(reqBytes, '\n')), &out); err != nil {
			t.Fatalf("mcp Serve(%s): %v", name, err)
		}
		var rpcResp mcp.Response
		if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &rpcResp); err != nil {
			t.Fatalf("decode rpc response %q: %v", out.String(), err)
		}
		if rpcResp.Error != nil {
			t.Fatalf("unexpected rpc error for %s: %+v", name, rpcResp.Error)
		}
		rawRes, _ := json.Marshal(rpcResp.Result)
		var toolRes mcp.CallToolResult
		if err := json.Unmarshal(rawRes, &toolRes); err != nil {
			t.Fatalf("decode CallToolResult: %v", err)
		}
		return toolRes
	}

	// Write > InlineThreshold (512 bytes) via V2 multipart under fs_scoped token with non-empty description.
	initialContent := strings.Repeat("A", 512)
	res1 := callMCPTool(1, "drive9_write", map[string]any{
		"path":        "/report.md",
		"content":     initialContent,
		"description": "multipart initial description",
		"tags":        map[string]string{"stage": "v1"},
	})
	if res1.IsError {
		t.Fatalf("initial multipart drive9_write failed: %s", res1.Content[0].Text)
	}
	st1, err := scopedCli.StatMetadataCtx(context.Background(), "/workspace/report.md")
	if err != nil {
		t.Fatalf("StatMetadataCtx after initial multipart write: %v", err)
	}
	if st1.StorageType != client.StorageTypeS3 || st1.Description != "multipart initial description" || st1.Revision != 1 {
		t.Fatalf("unexpected stat after initial multipart write: %+v", st1)
	}

	// Overwrite (> InlineThreshold, 640 bytes) via V2 multipart with description="" to clear description!
	updatedContent := strings.Repeat("B", 640)
	res2 := callMCPTool(2, "drive9_write", map[string]any{
		"path":        "/report.md",
		"content":     updatedContent,
		"description": "",
	})
	if res2.IsError {
		t.Fatalf("multipart overwrite clearing description failed: %s", res2.Content[0].Text)
	}
	st2, err := scopedCli.StatMetadataCtx(context.Background(), "/workspace/report.md")
	if err != nil {
		t.Fatalf("StatMetadataCtx after multipart clear description: %v", err)
	}
	if st2.Description != "" || st2.Revision != 2 || st2.Size != int64(len(updatedContent)) {
		t.Fatalf("description was not cleared on multipart overwrite: %+v", st2)
	}

	// Verify native handleList pagination (?list=1&limit=2&after=...) works end-to-end under fs_scoped token.
	for _, name := range []string{"/a.txt", "/b.txt", "/c.txt"} {
		r := callMCPTool(10, "drive9_write", map[string]any{"path": name, "content": "item"})
		if r.IsError {
			t.Fatalf("seed %s failed: %s", name, r.Content[0].Text)
		}
	}
	lsRes := callMCPTool(11, "drive9_ls", map[string]any{"path": "/", "limit": 2})
	if lsRes.IsError || !strings.Contains(lsRes.Content[0].Text, `"truncated": true`) {
		t.Fatalf("scoped drive9_ls with limit=2 failed: %+v", lsRes)
	}

	// Direct HTTP verification of ?list=1&limit=2 and ?list=1&limit=2&after=b.txt under fs_scoped token.
	page1Req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/fs/workspace/?list=1&limit=2", nil)
	page1Req.Header.Set("Authorization", "Bearer "+minted.Token)
	page1Resp, err := http.DefaultClient.Do(page1Req)
	if err != nil {
		t.Fatal(err)
	}
	var page1 struct {
		Entries []client.FileInfo `json:"entries"`
		Next    string            `json:"next"`
	}
	if err := json.NewDecoder(page1Resp.Body).Decode(&page1); err != nil {
		t.Fatalf("decode page1: %v", err)
	}
	_ = page1Resp.Body.Close()
	if page1Resp.StatusCode != http.StatusOK || len(page1.Entries) != 2 || page1.Entries[0].Name != "a.txt" || page1.Entries[1].Name != "b.txt" || page1.Next != "b.txt" {
		t.Fatalf("unexpected scoped paged list page1: status=%d body=%+v", page1Resp.StatusCode, page1)
	}

	page2Req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/fs/workspace/?list=1&limit=2&after="+page1.Next, nil)
	page2Req.Header.Set("Authorization", "Bearer "+minted.Token)
	page2Resp, err := http.DefaultClient.Do(page2Req)
	if err != nil {
		t.Fatal(err)
	}
	var page2 struct {
		Entries []client.FileInfo `json:"entries"`
		Next    string            `json:"next"`
	}
	if err := json.NewDecoder(page2Resp.Body).Decode(&page2); err != nil {
		t.Fatalf("decode page2: %v", err)
	}
	_ = page2Resp.Body.Close()
	if page2Resp.StatusCode != http.StatusOK || len(page2.Entries) != 2 || page2.Entries[0].Name != "c.txt" || page2.Entries[1].Name != "report.md" || page2.Next != "" {
		t.Fatalf("unexpected scoped paged list page2: status=%d body=%+v", page2Resp.StatusCode, page2)
	}
}
