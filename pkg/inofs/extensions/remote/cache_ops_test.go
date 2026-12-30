package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
)

/* Mock Extent Overlay Helpers */

func clipExtentSpans(spans []mockExtentSpan, maxSize int64) []mockExtentSpan {
	if maxSize <= 0 || len(spans) == 0 {
		return nil
	}
	var out []mockExtentSpan
	for _, sp := range spans {
		if sp.fileOff >= maxSize || sp.length <= 0 {
			continue
		}
		end := min(sp.fileOff+sp.length, maxSize)
		sp.length = end - sp.fileOff
		out = append(out, sp)
	}
	return out
}

func overlayExtentSpan(spans []mockExtentSpan, ins mockExtentSpan) []mockExtentSpan {
	if ins.length <= 0 {
		return spans
	}
	insStart := ins.fileOff
	insEnd := ins.fileOff + ins.length
	out := make([]mockExtentSpan, 0, len(spans)+2)
	for _, sp := range spans {
		spStart := sp.fileOff
		spEnd := sp.fileOff + sp.length
		if spEnd <= insStart || spStart >= insEnd {
			out = append(out, sp)
			continue
		}
		if spStart < insStart {
			out = append(out, mockExtentSpan{
				fileOff:  spStart,
				length:   insStart - spStart,
				blockKey: sp.blockKey,
				objOff:   sp.objOff,
			})
		}
		if spEnd > insEnd {
			out = append(out, mockExtentSpan{
				fileOff:  insEnd,
				length:   spEnd - insEnd,
				blockKey: sp.blockKey,
				objOff:   sp.objOff + (insEnd - spStart),
			})
		}
	}
	out = append(out, ins)
	sort.Slice(out, func(i, j int) bool {
		return out[i].fileOff < out[j].fileOff
	})
	return out
}

func (m *mockV2Server) seedVirtualExtent(parentID, name string, virtualSize int64, patches map[int64][]byte) (string, map[int64]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	nowMs := time.Now().UnixMilli()
	id := m.nextNodeIDLocked("vext")
	offsets := make([]int64, 0, len(patches))
	for off := range patches {
		offsets = append(offsets, off)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })

	var spans []mockExtentSpan
	keysByOff := make(map[int64]string, len(offsets))
	for _, off := range offsets {
		p := patches[off]
		sum := sha256.Sum256(p)
		bk := "x/" + hex.EncodeToString(sum[:])
		m.objects[bk] = append([]byte(nil), p...)
		keysByOff[off] = bk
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
		virtualSize:   virtualSize,
		extents:       spans,
	}
	m.nodes[id] = n
	m.nodes[parentID].children[name] = id
	return id, keysByOff
}

func countBlkFiles(t *testing.T, dir string) int {
	t.Helper()
	var count int
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".blk") {
			count++
		}
		return nil
	})
	return count
}

/* Read-Plan Cache Tests */

func TestReadPlanCache64MiBSingleRPCAndSingleflight(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.ChunkWindowSize = 64 << 20
	srv.caps.MaxBlockSize = 4 << 20
	srv.caps.MaxReadPlanBlocks = 512
	srv.readPlanLimit = 512
	srv.mu.Unlock()

	const numBlocks = 16
	const blockStride = int64(4 << 20)
	const blockLen = 4096
	patches := make(map[int64][]byte, numBlocks)
	for i := 0; i < numBlocks; i++ {
		off := int64(i) * blockStride
		patches[off] = bytes.Repeat([]byte{byte('A' + i)}, blockLen)
	}
	srv.seedVirtualExtent("root", "big64m.bin", 64<<20, patches)

	// Hold the first read-plan RPC briefly so all 16 concurrent readers join singleflight.
	var entered atomic.Int32
	release := make(chan struct{})
	srv.hookMu.Lock()
	srv.onReadPlan = func(_ client.V2MetaReadPlanRequest) {
		if entered.Add(1) == 1 {
			<-release
		}
	}
	srv.hookMu.Unlock()

	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})
	attr, err := rfs.Lookup(ctx, inofs.RootIno, "big64m.bin")
	if err != nil {
		t.Fatalf("Lookup big64m.bin: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numBlocks)
	for i := 0; i < numBlocks; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			off := int64(idx) * blockStride
			buf := make([]byte, blockLen)
			n, rerr := rfs.ReadAt(ctx, attr.Ino, off, buf)
			if rerr != nil {
				errCh <- fmt.Errorf("block %d read err: %w", idx, rerr)
				return
			}
			if n != blockLen || !bytes.Equal(buf, patches[off]) {
				errCh <- fmt.Errorf("block %d payload mismatch: n=%d", idx, n)
			}
		}(i)
	}

	// Wait briefly until the single leader enters handleReadPlan, then release.
	deadline := time.Now().Add(2 * time.Second)
	for entered.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errCh)
	for rerr := range errCh {
		t.Fatal(rerr)
	}

	if got := srv.readPlanCalls.Load(); got != 1 {
		t.Fatalf("concurrent 64 MiB chunk reads issued %d read-plan RPCs, want 1", got)
	}

	// Subsequent sequential reads across all 16 offsets must make 0 additional read-plan RPCs.
	for i := 0; i < numBlocks; i++ {
		off := int64(i) * blockStride
		buf := make([]byte, blockLen)
		n, rerr := rfs.ReadAt(ctx, attr.Ino, off, buf)
		if rerr != nil || n != blockLen || !bytes.Equal(buf, patches[off]) {
			t.Fatalf("cached sequential read block %d: n=%d err=%v", i, n, rerr)
		}
	}
	if got := srv.readPlanCalls.Load(); got != 1 {
		t.Fatalf("after 16 warm reads, read-plan RPCs = %d, want 1", got)
	}

	// Inline file chunk-0 caching: multiple offset reads issue only 1 read-plan RPC.
	srv.readPlanCalls.Store(0)
	inlAttr, fh, err := rfs.Create(ctx, inofs.RootIno, "small-inline.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create small-inline.txt: %v", err)
	}
	_ = fh.Release(ctx)
	if _, err := rfs.WriteAt(ctx, inlAttr.Ino, 0, []byte("abcdefghij")); err != nil {
		t.Fatalf("WriteAt inline: %v", err)
	}
	for _, tc := range []struct {
		off  int64
		want string
	}{
		{0, "abcd"},
		{4, "efgh"},
		{8, "ij"},
	} {
		buf := make([]byte, 4)
		n, rerr := rfs.ReadAt(ctx, inlAttr.Ino, tc.off, buf)
		if rerr != nil || string(buf[:n]) != tc.want {
			t.Fatalf("ReadAt inline off=%d got %q err=%v, want %q", tc.off, string(buf[:n]), rerr, tc.want)
		}
	}
	if got := srv.readPlanCalls.Load(); got != 1 {
		t.Fatalf("inline cached reads issued %d read-plan RPCs, want 1", got)
	}
}

func TestReadPlanCacheExpiryBoundsLRUAndDisable(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	// Fallback 4 minutes when ExpiresAtMs == 0.
	if got := computeReadPlanExpiry(now, 0); !got.Equal(now.Add(4 * time.Minute)) {
		t.Fatalf("ExpiresAtMs=0 -> %v, want %v", got, now.Add(4*time.Minute))
	}
	// Normal TTL (>30s): subtract 30s safety margin.
	raw5m := now.Add(5 * time.Minute).UnixMilli()
	if got := computeReadPlanExpiry(now, raw5m); !got.Equal(now.Add(4*time.Minute + 30*time.Second)) {
		t.Fatalf("ExpiresAtMs=+5m -> %v, want +4m30s", got.Sub(now))
	}
	// Short TTL (<=30s): half remaining duration.
	raw10s := now.Add(10 * time.Second).UnixMilli()
	if got := computeReadPlanExpiry(now, raw10s); !got.Equal(now.Add(5 * time.Second)) {
		t.Fatalf("ExpiresAtMs=+10s -> %v, want +5s", got.Sub(now))
	}
	// Already expired: zero time (not cached).
	if got := computeReadPlanExpiry(now, now.Add(-time.Second).UnixMilli()); !got.IsZero() {
		t.Fatalf("expired ExpiresAtMs -> %v, want zero", got)
	}

	// Bounded LRU eviction (ReadPlanCacheEntries = 2 across 3 chunks) & disabled (< 0).
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.ChunkWindowSize = 64
	srv.readPlanLimit = 16
	srv.mu.Unlock()
	srv.seedVirtualExtent("root", "three-chunks.bin", 192, map[int64][]byte{
		0:   bytes.Repeat([]byte("0"), 16),
		64:  bytes.Repeat([]byte("1"), 16),
		128: bytes.Repeat([]byte("2"), 16),
	})

	lruFS := newTestRemoteFS(t, srv, Config{Exclusive: true, ReadPlanCacheEntries: 2})
	attr, err := lruFS.Lookup(ctx, inofs.RootIno, "three-chunks.bin")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	buf := make([]byte, 16)
	for _, off := range []int64{0, 64, 128} {
		if _, err := lruFS.ReadAt(ctx, attr.Ino, off, buf); err != nil {
			t.Fatalf("ReadAt off=%d: %v", off, err)
		}
	}
	if got := lruFS.readPlans.len(); got != 2 {
		t.Fatalf("LRU len = %d, want 2", got)
	}
	// Chunk 1 and Chunk 2 are hot (0 RPCs); Chunk 0 was evicted (1 RPC).
	before := srv.readPlanCalls.Load()
	_, _ = lruFS.ReadAt(ctx, attr.Ino, 64, buf)
	_, _ = lruFS.ReadAt(ctx, attr.Ino, 128, buf)
	if srv.readPlanCalls.Load() != before {
		t.Fatalf("expected chunks 1 and 2 to stay cached")
	}
	_, _ = lruFS.ReadAt(ctx, attr.Ino, 0, buf)
	if srv.readPlanCalls.Load() != before+1 {
		t.Fatalf("expected evicted chunk 0 to trigger 1 read-plan RPC")
	}

	// Negative ReadPlanCacheEntries disables caching completely.
	disabledFS := newTestRemoteFS(t, srv, Config{Exclusive: true, ReadPlanCacheEntries: -1})
	if disabledFS.readPlans != nil {
		t.Fatal("expected nil readPlans when ReadPlanCacheEntries < 0")
	}
	attr2, err := disabledFS.Lookup(ctx, inofs.RootIno, "three-chunks.bin")
	if err != nil {
		t.Fatalf("Lookup disabled: %v", err)
	}
	srv.readPlanCalls.Store(0)
	_, _ = disabledFS.ReadAt(ctx, attr2.Ino, 0, buf)
	_, _ = disabledFS.ReadAt(ctx, attr2.Ino, 0, buf)
	if got := srv.readPlanCalls.Load(); got != 2 {
		t.Fatalf("disabled cache read-plan RPCs = %d, want 2", got)
	}
}

func TestReadPlanCacheInvalidation(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.readPlanLimit = 16
	srv.mu.Unlock()

	rfs := newTestRemoteFS(t, srv, Config{Exclusive: false, Actor: "self"})
	srv.waitForSSEClient(t)

	evCh := make(chan inofs.CacheEvent, 64)
	unsub := rfs.Subscribe(func(ev inofs.CacheEvent) { evCh <- ev })
	defer unsub()

	waitEvent := func(wantKind inofs.EventKind, wantIno uint64) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case ev := <-evCh:
				if ev.Kind == wantKind && (wantIno == 0 || ev.Ino == wantIno) {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for SSE event kind=%s ino=%d", wantKind, wantIno)
			}
		}
	}

	// Create two files and warm read-plan cache on both.
	f1, fh1, err := rfs.Create(ctx, inofs.RootIno, "f1.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create f1: %v", err)
	}
	_ = fh1.Release(ctx)
	f2, fh2, err := rfs.Create(ctx, inofs.RootIno, "f2.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create f2: %v", err)
	}
	_ = fh2.Release(ctx)

	if _, err := rfs.WriteAt(ctx, f1.Ino, 0, bytes.Repeat([]byte("a"), 80)); err != nil {
		t.Fatalf("WriteAt f1: %v", err)
	}
	if _, err := rfs.WriteAt(ctx, f2.Ino, 0, bytes.Repeat([]byte("b"), 80)); err != nil {
		t.Fatalf("WriteAt f2: %v", err)
	}

	buf := make([]byte, 80)
	if _, err := rfs.ReadAt(ctx, f1.Ino, 0, buf); err != nil {
		t.Fatalf("warm ReadAt f1: %v", err)
	}
	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf); err != nil {
		t.Fatalf("warm ReadAt f2: %v", err)
	}

	// 1. Local WriteAt invalidates f1 immediately.
	if _, err := rfs.WriteAt(ctx, f1.Ino, 0, []byte("ZZZZ")); err != nil {
		t.Fatalf("WriteAt f1 update: %v", err)
	}
	got := make([]byte, 4)
	if n, err := rfs.ReadAt(ctx, f1.Ino, 0, got); err != nil || n != 4 || string(got) != "ZZZZ" {
		t.Fatalf("after local write ReadAt f1 = %q err=%v, want ZZZZ", string(got[:n]), err)
	}

	// 2. Local SetAttr (truncate) invalidates f1 immediately.
	newSz := int64(2)
	if _, err := rfs.SetAttr(ctx, f1.Ino, inofs.SetAttrRequest{Size: &newSz}); err != nil {
		t.Fatalf("SetAttr truncate f1: %v", err)
	}
	n, err := rfs.ReadAt(ctx, f1.Ino, 0, buf)
	if err != nil || n != 2 || string(buf[:n]) != "ZZ" {
		t.Fatalf("after truncate ReadAt f1 = %q n=%d err=%v, want ZZ", string(buf[:n]), n, err)
	}

	// 3. SSE EventDataChanged for f1 invalidates f1 without evicting f2.
	f1ID, _ := rfs.ResolveNodeID(f1.Ino)
	f2ID, _ := rfs.ResolveNodeID(f2.Ino)
	overwriteNode := func(nodeID string, payload []byte) {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		n := srv.nodes[nodeID]
		n.data = append([]byte(nil), payload...)
		sum := sha256.Sum256(payload)
		bk := "x/" + hex.EncodeToString(sum[:])
		srv.objects[bk] = append([]byte(nil), payload...)
		n.extents = []mockExtentSpan{{fileOff: 0, length: int64(len(payload)), blockKey: bk}}
		n.revision++
	}
	overwriteNode(f1ID, []byte("remote-sse-v1"))
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          1,
		Op:           "write",
		Actor:        "other",
		NodeID:       f1ID,
		ParentNodeID: "root",
	})
	waitEvent(inofs.EventDataChanged, f1.Ino)

	callsBefore := srv.readPlanCalls.Load()
	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf[:16]); err != nil {
		t.Fatalf("ReadAt f2: %v", err)
	}
	if srv.readPlanCalls.Load() != callsBefore {
		t.Fatalf("expected f2 to remain cached after f1 SSE write")
	}
	n, err = rfs.ReadAt(ctx, f1.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "remote-sse-v1" {
		t.Fatalf("after SSE write ReadAt f1 = %q err=%v", string(buf[:n]), err)
	}

	// 4. SSE setattr & setmeta emit EventDataChanged (covers truncate) and invalidate f2;
	// chmod emits EventAttrChanged and also invalidates f2's read-plan.
	callsBefore = srv.readPlanCalls.Load()
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          2,
		Op:           "setattr",
		Actor:        "other",
		NodeID:       f2ID,
		ParentNodeID: "root",
	})
	waitEvent(inofs.EventDataChanged, f2.Ino)
	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf[:16]); err != nil {
		t.Fatalf("ReadAt f2 after SSE setattr: %v", err)
	}
	if srv.readPlanCalls.Load() != callsBefore+1 {
		t.Fatalf("expected f2 read-plan re-fetch after SSE setattr")
	}

	callsBefore = srv.readPlanCalls.Load()
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          3,
		Op:           "setmeta",
		Actor:        "other",
		NodeID:       f2ID,
		ParentNodeID: "root",
	})
	waitEvent(inofs.EventDataChanged, f2.Ino)
	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf[:16]); err != nil {
		t.Fatalf("ReadAt f2 after SSE setmeta: %v", err)
	}
	if srv.readPlanCalls.Load() != callsBefore+1 {
		t.Fatalf("expected f2 read-plan re-fetch after SSE setmeta")
	}

	callsBefore = srv.readPlanCalls.Load()
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          4,
		Op:           "chmod",
		Actor:        "other",
		NodeID:       f2ID,
		ParentNodeID: "root",
	})
	waitEvent(inofs.EventAttrChanged, f2.Ino)
	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf[:16]); err != nil {
		t.Fatalf("ReadAt f2 after SSE chmod: %v", err)
	}
	if srv.readPlanCalls.Load() != callsBefore+1 {
		t.Fatalf("expected f2 read-plan re-fetch after SSE chmod")
	}

	// 5. SSE EventInodeRemoved (unlink) invalidates f1.
	callsBefore = srv.readPlanCalls.Load()
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          5,
		Op:           "unlink",
		Actor:        "other",
		NodeID:       f1ID,
		ParentNodeID: "root",
	})
	waitEvent(inofs.EventInodeRemoved, f1.Ino)
	if _, err := rfs.ReadAt(ctx, f1.Ino, 0, buf[:4]); err != nil {
		t.Fatalf("ReadAt f1 after SSE unlink: %v", err)
	}
	if srv.readPlanCalls.Load() != callsBefore+1 {
		t.Fatalf("expected f1 read-plan re-fetch after SSE unlink")
	}

	// 6. SSE EventResetAll clears entire read-plan cache (retention_gap and seq_too_old).
	if rfs.readPlans.len() == 0 {
		t.Fatal("expected non-empty readPlanCache before reset")
	}
	srv.pushSSE("reset", client.ResetEvent{Seq: 6, Reason: "retention_gap"})
	waitEvent(inofs.EventResetAll, 0)
	if got := rfs.readPlans.len(); got != 0 {
		t.Fatalf("after SSE reset, readPlanCache len = %d, want 0", got)
	}

	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf[:16]); err != nil {
		t.Fatalf("rewarm f2 before seq_too_old reset: %v", err)
	}
	if rfs.readPlans.len() == 0 {
		t.Fatal("expected non-empty readPlanCache before seq_too_old reset")
	}
	srv.pushSSE("reset", client.ResetEvent{Seq: 7, Reason: "seq_too_old", NodeID: f2ID})
	waitEvent(inofs.EventResetAll, 0)
	if got := rfs.readPlans.len(); got != 0 {
		t.Fatalf("after seq_too_old SSE reset, readPlanCache len = %d, want 0", got)
	}

	// 7. GetAttr observing newer revision invalidates stale cached read-plan.
	if _, err := rfs.ReadAt(ctx, f1.Ino, 0, buf); err != nil {
		t.Fatalf("rewarm f1: %v", err)
	}
	overwriteNode(f1ID, []byte("via-getattr-rev"))
	if _, err := rfs.GetAttr(ctx, f1.Ino); err != nil {
		t.Fatalf("GetAttr f1: %v", err)
	}
	n, err = rfs.ReadAt(ctx, f1.Ino, 0, buf)
	if err != nil || string(buf[:n]) != "via-getattr-rev" {
		t.Fatalf("after GetAttr rev bump ReadAt f1 = %q err=%v", string(buf[:n]), err)
	}

	// 8. Presign 403 expiry evicts cached read-plan and retries cleanly.
	srv.seedSparseExtent("root", "presign.bin", 32, map[int64][]byte{0: bytes.Repeat([]byte("P"), 32)})
	pAttr, err := rfs.Lookup(ctx, inofs.RootIno, "presign.bin")
	if err != nil {
		t.Fatalf("Lookup presign.bin: %v", err)
	}
	srv.expireReadGetOnce.Store(1)
	srv.readPlanCalls.Store(0)
	pBuf := make([]byte, 32)
	n, err = rfs.ReadAt(ctx, pAttr.Ino, 0, pBuf)
	if err != nil || n != 32 || !bytes.Equal(pBuf, bytes.Repeat([]byte("P"), 32)) {
		t.Fatalf("ReadAt after presign 403 retry: n=%d err=%v", n, err)
	}
	if got := srv.readPlanCalls.Load(); got != 2 {
		t.Fatalf("presign 403 recovery read-plan RPCs = %d, want 2 (initial stale + refreshed)", got)
	}

	// 9. Local Rename & Unlink invalidate cached plans for renamed/replaced/unlinked inodes.
	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf[:16]); err != nil {
		t.Fatalf("rewarm f2: %v", err)
	}
	if _, err := rfs.ReadAt(ctx, f1.Ino, 0, buf[:4]); err != nil {
		t.Fatalf("rewarm f1 before rename: %v", err)
	}
	if err := rfs.Rename(ctx, inofs.RootIno, "f1.bin", inofs.RootIno, "f2.bin", 0); err != nil {
		t.Fatalf("Rename f1->f2: %v", err)
	}
	if _, ok := rfs.readPlans.get(f1.Ino, 0); ok {
		t.Fatal("expected f1 read-plan to be invalidated after local Rename")
	}
	if _, ok := rfs.readPlans.get(f2.Ino, 0); ok {
		t.Fatal("expected replaced f2 read-plan to be invalidated after local Rename")
	}
	if _, err := rfs.ReadAt(ctx, f1.Ino, 0, buf[:4]); err != nil {
		t.Fatalf("rewarm f1 before unlink: %v", err)
	}
	if err := rfs.Unlink(ctx, inofs.RootIno, "f2.bin"); err != nil {
		t.Fatalf("Unlink f2.bin: %v", err)
	}
	if _, ok := rfs.readPlans.get(f1.Ino, 0); ok {
		t.Fatal("expected unlinked file read-plan to be invalidated after local Unlink")
	}

	// 10. Cross-chunk revision mismatch evicts stale cached chunk and retries cleanly.
	exFS := newTestRemoteFS(t, srv, Config{Exclusive: true})
	v1 := bytes.Repeat([]byte("1"), 100)
	revNodeID := srv.seedSparseExtent("root", "rev-conflict.bin", 100, map[int64][]byte{0: v1})
	revAttr, err := exFS.Lookup(ctx, inofs.RootIno, "rev-conflict.bin")
	if err != nil {
		t.Fatalf("Lookup rev-conflict.bin: %v", err)
	}
	// Warm ONLY chunk 0 ([0, 64)) at rev 1.
	head := make([]byte, 32)
	if n, err := exFS.ReadAt(ctx, revAttr.Ino, 0, head); err != nil || n != 32 || !bytes.Equal(head, v1[:32]) {
		t.Fatalf("warm chunk 0: n=%d err=%v", n, err)
	}
	// Advance server to rev 2 across both chunks without SSE.
	v2 := bytes.Repeat([]byte("2"), 100)
	overwriteNode(revNodeID, v2)
	// Multi-chunk read [0, 100) hits chunk 0 (rev 1), fetches chunk 1 (rev 2),
	// detects revision mismatch, evicts stale chunk 0, and returns consistent rev 2 data.
	full := make([]byte, 100)
	if n, err := exFS.ReadAt(ctx, revAttr.Ino, 0, full); err != nil || n != 100 || !bytes.Equal(full, v2) {
		t.Fatalf("cross-chunk rev conflict recovery: n=%d err=%v got=%q", n, err, string(full[:min(n, 16)]))
	}
}

/* BlockKey L2 Disk Cache Tests */

func TestBlockCacheSingleflightLayoutLRUAndFallback(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.ChunkWindowSize = 64 << 20
	srv.caps.MaxBlockSize = 4 << 20
	srv.caps.MaxReadPlanBlocks = 512
	srv.readPlanLimit = 512
	srv.mu.Unlock()

	const blockSize = 4 << 20
	blockPayload := make([]byte, blockSize)
	for i := range blockPayload {
		blockPayload[i] = byte((i*31 + 7) & 0xff)
	}
	_, keys := srv.seedVirtualExtent("root", "block4m.bin", blockSize, map[int64][]byte{0: blockPayload})
	blockKey := keys[0]

	cacheDir := t.TempDir()
	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
	})
	attr, err := rfs.Lookup(ctx, inofs.RootIno, "block4m.bin")
	if err != nil {
		t.Fatalf("Lookup block4m.bin: %v", err)
	}

	// Gate S3 GET so 8 concurrent readers hit BlockKey singleflight together.
	var entered atomic.Int32
	release := make(chan struct{})
	srv.hookMu.Lock()
	srv.onS3Get = func(_ string, _ *http.Request) {
		if entered.Add(1) == 1 {
			<-release
		}
	}
	srv.hookMu.Unlock()

	const readers = 8
	const sliceLen = 64 << 10
	var wg sync.WaitGroup
	errCh := make(chan error, readers)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			off := int64(idx) * (512 << 10)
			dst := make([]byte, sliceLen)
			n, rerr := rfs.ReadAt(ctx, attr.Ino, off, dst)
			if rerr != nil {
				errCh <- fmt.Errorf("reader %d: %w", idx, rerr)
				return
			}
			if n != sliceLen || !bytes.Equal(dst, blockPayload[off:off+sliceLen]) {
				errCh <- fmt.Errorf("reader %d payload mismatch: n=%d", idx, n)
			}
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for entered.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errCh)
	for rerr := range errCh {
		t.Fatal(rerr)
	}

	if gotFull, gotRange := srv.fullBlockGetCalls.Load(), srv.rangeGetCalls.Load(); gotFull != 1 || gotRange != 0 {
		t.Fatalf("4 MiB singleflight S3 GETs = (full=%d, range=%d), want (1, 0)", gotFull, gotRange)
	}

	// Verify exact two-level disk layout: <BlockCacheDir>/<xx>/<yy>/<sha256(blockKey)>.blk.
	hash := blockCacheHash(blockKey)
	expectedPath := filepath.Join(cacheDir, hash[:2], hash[2:4], hash+".blk")
	info, err := os.Stat(expectedPath)
	if err != nil || info.Size() != blockSize {
		t.Fatalf("expected cached block at %s size=%d: info=%v err=%v", expectedPath, blockSize, info, err)
	}

	// Subsequent reads across different offsets must hit L2 disk pread with 0 S3 GETs.
	for i := 0; i < readers; i++ {
		off := int64(i)*(512<<10) + 12345
		dst := make([]byte, 4096)
		n, rerr := rfs.ReadAt(ctx, attr.Ino, off, dst)
		if rerr != nil || n != 4096 || !bytes.Equal(dst, blockPayload[off:off+4096]) {
			t.Fatalf("warm L2 pread %d: n=%d err=%v", i, n, rerr)
		}
	}
	if srv.fullBlockGetCalls.Load() != 1 || srv.rangeGetCalls.Load() != 0 {
		t.Fatalf("warm L2 reads triggered extra S3 GETs: full=%d range=%d",
			srv.fullBlockGetCalls.Load(), srv.rangeGetCalls.Load())
	}

	// Legacy s3/single (BlockKey == "") bypasses L2 disk cache and uses exact Range GET.
	srv.hookMu.Lock()
	srv.onS3Get = nil
	srv.hookMu.Unlock()
	s3Data := bytes.Repeat([]byte("S3SINGLE"), 128)
	srv.seedS3Single("root", "legacy.bin", s3Data)
	s3Attr, err := rfs.Lookup(ctx, inofs.RootIno, "legacy.bin")
	if err != nil {
		t.Fatalf("Lookup legacy.bin: %v", err)
	}
	s3Buf := make([]byte, 32)
	if n, err := rfs.ReadAt(ctx, s3Attr.Ino, 16, s3Buf); err != nil || n != 32 || !bytes.Equal(s3Buf, s3Data[16:48]) {
		t.Fatalf("ReadAt legacy.bin: n=%d err=%v", n, err)
	}
	if srv.rangeGetCalls.Load() != 1 {
		t.Fatalf("expected s3/single to use exact Range GET, got range=%d", srv.rangeGetCalls.Load())
	}
	if countBlkFiles(t, cacheDir) != 1 {
		t.Fatalf("expected s3/single not to add disk cache files, got %d", countBlkFiles(t, cacheDir))
	}

	// Graceful Range GET fallback when full-block GET fails.
	srv.failFullBlockGet.Store(true)
	fallbackPayload := bytes.Repeat([]byte("FALLBACK"), 256)
	srv.seedVirtualExtent("root", "fallback.bin", int64(len(fallbackPayload)), map[int64][]byte{0: fallbackPayload})
	fbAttr, err := rfs.Lookup(ctx, inofs.RootIno, "fallback.bin")
	if err != nil {
		t.Fatalf("Lookup fallback.bin: %v", err)
	}
	fbBuf := make([]byte, 64)
	if n, err := rfs.ReadAt(ctx, fbAttr.Ino, 128, fbBuf); err != nil || n != 64 || !bytes.Equal(fbBuf, fallbackPayload[128:192]) {
		t.Fatalf("ReadAt fallback.bin: n=%d err=%v", n, err)
	}
	if srv.rangeGetCalls.Load() < 2 {
		t.Fatalf("expected Range GET fallback when full-block GET failed, got range=%d", srv.rangeGetCalls.Load())
	}
	srv.failFullBlockGet.Store(false)

	// BlockCacheMaxBytes LRU eviction.
	lruDir := t.TempDir()
	bc, err := openBlockCache(lruDir, 100, -1)
	if err != nil {
		t.Fatalf("openBlockCache: %v", err)
	}
	t.Cleanup(bc.Close)
	bc.Put("x/blk1", bytes.Repeat([]byte("1"), 50))
	bc.Put("x/blk2", bytes.Repeat([]byte("2"), 50))
	bc.Put("x/blk3", bytes.Repeat([]byte("3"), 50))
	cnt, total := bc.stats()
	if cnt != 2 || total != 100 {
		t.Fatalf("LRU stats = (cnt=%d, total=%d), want (2, 100)", cnt, total)
	}
	if bc.Has("x/blk1") || !bc.Has("x/blk2") || !bc.Has("x/blk3") {
		t.Fatalf("expected blk1 evicted and blk2/blk3 retained")
	}
}

func TestBlockCacheRestartPersistence(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.ChunkWindowSize = 64 << 20
	srv.caps.MaxBlockSize = 4 << 20
	srv.readPlanLimit = 512
	srv.mu.Unlock()

	p1 := bytes.Repeat([]byte("PERSIST-A"), 1024)
	p2 := bytes.Repeat([]byte("PERSIST-B"), 1024)
	srv.seedVirtualExtent("root", "persist.bin", int64(len(p1)+len(p2)), map[int64][]byte{
		0:              p1,
		int64(len(p1)): p2,
	})

	cacheDir := t.TempDir()

	// Mount #1 populates L2 disk cache.
	cl1 := client.New(srv.srv.URL, "test-key")
	fs1, err := New(Config{
		Client:              cl1,
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("New fs1: %v", err)
	}
	if err := fs1.Start(ctx); err != nil {
		t.Fatalf("Start fs1: %v", err)
	}
	attr1, err := fs1.Lookup(ctx, inofs.RootIno, "persist.bin")
	if err != nil {
		t.Fatalf("Lookup fs1: %v", err)
	}
	want := append(append([]byte{}, p1...), p2...)
	got := make([]byte, len(want))
	if n, err := fs1.ReadAt(ctx, attr1.Ino, 0, got); err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("fs1 ReadAt: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 2 {
		t.Fatalf("fs1 fullBlockGetCalls = %d, want 2", srv.fullBlockGetCalls.Load())
	}
	_ = fs1.Stop(ctx)

	// Plant a leftover .tmp. file to verify startup scan cleans it up.
	staleTmp := filepath.Join(cacheDir, "aa", "bb", "stale.blk.tmp.99")
	if err := os.MkdirAll(filepath.Dir(staleTmp), 0o755); err != nil {
		t.Fatalf("mkdir stale tmp: %v", err)
	}
	if err := os.WriteFile(staleTmp, []byte("junk"), 0o600); err != nil {
		t.Fatalf("write stale tmp: %v", err)
	}

	// Reset S3 GET counters and start fresh Mount #2 pointing to the same BlockCacheDir.
	srv.fullBlockGetCalls.Store(0)
	srv.rangeGetCalls.Store(0)
	srv.getRangeCalls.Store(0)

	fs2 := newTestRemoteFS(t, srv, Config{
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
	})
	if _, statErr := os.Stat(staleTmp); !os.IsNotExist(statErr) {
		t.Fatalf("expected leftover tmp file to be removed on startup, statErr=%v", statErr)
	}
	attr2, err := fs2.Lookup(ctx, inofs.RootIno, "persist.bin")
	if err != nil {
		t.Fatalf("Lookup fs2: %v", err)
	}
	got2 := make([]byte, len(want))
	if n, err := fs2.ReadAt(ctx, attr2.Ino, 0, got2); err != nil || n != len(want) || !bytes.Equal(got2, want) {
		t.Fatalf("fs2 ReadAt: n=%d err=%v", n, err)
	}
	if srv.getRangeCalls.Load() != 0 {
		t.Fatalf("restarted mount issued %d S3 GETs, want 0 (L2 disk cache hit)", srv.getRangeCalls.Load())
	}

	// Reopening with a smaller maxBytes evicts oldest blocks by mtime.
	smallBC, err := openBlockCache(cacheDir, int64(len(p1)), -1)
	if err != nil {
		t.Fatalf("openBlockCache smaller maxBytes: %v", err)
	}
	t.Cleanup(smallBC.Close)
	cnt, total := smallBC.stats()
	if cnt != 1 || total != int64(len(p1)) {
		t.Fatalf("reopen bounded stats = (%d, %d), want (1, %d)", cnt, total, len(p1))
	}
}

func TestBlockCacheWriteThroughOnUpload(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.InlineThreshold = 64
	srv.caps.MaxBlockSize = 64
	srv.caps.ChunkWindowSize = 256
	srv.readPlanLimit = 64
	srv.mu.Unlock()

	cacheDir := t.TempDir()
	cl1 := client.New(srv.srv.URL, "test-key")
	fs1, err := New(Config{
		Client:              cl1,
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("New fs1: %v", err)
	}
	if err := fs1.Start(ctx); err != nil {
		t.Fatalf("Start fs1: %v", err)
	}

	attr, fh, err := fs1.Create(ctx, inofs.RootIno, "wt.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create wt.bin: %v", err)
	}
	_ = fh.Release(ctx)

	payload := append(bytes.Repeat([]byte("X"), 64), bytes.Repeat([]byte("Y"), 64)...)
	payload = append(payload, bytes.Repeat([]byte("Z"), 64)...)
	sz := int64(len(payload))
	if _, err := fs1.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz); err != nil {
		t.Fatalf("WriteSegments wt.bin: %v", err)
	}
	if cnt, _ := fs1.blockCache.stats(); cnt != 3 {
		t.Fatalf("expected 3 uploaded blocks warmed in L2 cache, got %d", cnt)
	}

	// Read immediately on same mount -> 0 S3 GETs.
	srv.getRangeCalls.Store(0)
	got := make([]byte, len(payload))
	if n, err := fs1.ReadAt(ctx, attr.Ino, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("same-mount ReadAt after write-through: n=%d err=%v", n, err)
	}
	if srv.getRangeCalls.Load() != 0 {
		t.Fatalf("expected 0 S3 GETs on write-through warm read, got %d", srv.getRangeCalls.Load())
	}
	_ = fs1.Stop(ctx)

	// Read after restart on fresh mount -> still 0 S3 GETs.
	fs2 := newTestRemoteFS(t, srv, Config{
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
	})
	attr2, err := fs2.Lookup(ctx, inofs.RootIno, "wt.bin")
	if err != nil {
		t.Fatalf("Lookup fs2: %v", err)
	}
	got2 := make([]byte, len(payload))
	if n, err := fs2.ReadAt(ctx, attr2.Ino, 0, got2); err != nil || n != len(payload) || !bytes.Equal(got2, payload) {
		t.Fatalf("restarted ReadAt after write-through: n=%d err=%v", n, err)
	}
	if srv.getRangeCalls.Load() != 0 {
		t.Fatalf("expected 0 S3 GETs across restart after write-through, got %d", srv.getRangeCalls.Load())
	}
}

func TestBlockCacheLowFreeSpaceFallback(t *testing.T) {
	ctx := context.Background()
	origFn := blockCacheFreeRatioFn
	t.Cleanup(func() { blockCacheFreeRatioFn = origFn })
	blockCacheFreeRatioFn = func(string) (float64, bool) {
		return 0.05, true // below default 0.10 threshold
	}

	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.InlineThreshold = 64
	srv.caps.MaxBlockSize = 64
	srv.caps.ChunkWindowSize = 256
	srv.readPlanLimit = 64
	srv.mu.Unlock()

	payload := bytes.Repeat([]byte("LOWDISK!"), 16) // 128 bytes
	srv.seedVirtualExtent("root", "lowdisk.bin", int64(len(payload)), map[int64][]byte{0: payload})

	cacheDir := t.TempDir()
	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive:          true,
		BlockCacheDir:      cacheDir,
		BlockCacheMaxBytes: 64 << 20,
		// BlockCacheFreeRatio omitted -> defaults to 0.10
	})

	// 1. Read must succeed cleanly while skipping disk writes.
	attr, err := rfs.Lookup(ctx, inofs.RootIno, "lowdisk.bin")
	if err != nil {
		t.Fatalf("Lookup lowdisk.bin: %v", err)
	}
	got := make([]byte, len(payload))
	if n, err := rfs.ReadAt(ctx, attr.Ino, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("ReadAt under low disk space: n=%d err=%v", n, err)
	}
	if cnt := countBlkFiles(t, cacheDir); cnt != 0 {
		t.Fatalf("expected 0 .blk files written under low disk space, got %d", cnt)
	}

	// 2. Write-through upload must also succeed while skipping disk writes.
	wAttr, fh, err := rfs.Create(ctx, inofs.RootIno, "lowdisk-write.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create lowdisk-write.bin: %v", err)
	}
	_ = fh.Release(ctx)
	sz := int64(len(payload))
	if _, err := rfs.WriteSegments(ctx, wAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz); err != nil {
		t.Fatalf("WriteSegments under low disk space: %v", err)
	}
	if cnt := countBlkFiles(t, cacheDir); cnt != 0 {
		t.Fatalf("expected 0 .blk files after write-through under low disk space, got %d", cnt)
	}
}

/* Lseek, ReadDirPage, and CopyFileRange Tests */

func TestRemoteLseekSparseAndDense(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

	// Validation: negative offset, invalid whence, missing ino, directory.
	if _, err := rfs.Lseek(ctx, inofs.RootIno, -1, inofs.SeekData); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative offset: got %v, want ErrInvalid", err)
	}
	if _, err := rfs.Lseek(ctx, inofs.RootIno, 0, 99); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("invalid whence: got %v, want ErrInvalid", err)
	}
	if _, err := rfs.Lseek(ctx, 999999, 0, inofs.SeekData); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("missing ino: got %v, want ErrStale", err)
	}
	if _, err := rfs.Lseek(ctx, inofs.RootIno, 0, inofs.SeekData); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("dir lseek: got %v, want ErrIsDir", err)
	}

	// Dense inline file & empty file.
	emptyAttr, fhEmpty, err := rfs.Create(ctx, inofs.RootIno, "empty.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create empty.txt: %v", err)
	}
	_ = fhEmpty.Release(ctx)
	if _, err := rfs.Lseek(ctx, emptyAttr.Ino, 0, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("empty file SeekData(0) = %v, want ErrNXIO", err)
	}
	if _, err := rfs.Lseek(ctx, emptyAttr.Ino, 0, inofs.SeekHole); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("empty file SeekHole(0) = %v, want ErrNXIO", err)
	}

	denseAttr, fhDense, err := rfs.Create(ctx, inofs.RootIno, "dense.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create dense.txt: %v", err)
	}
	_ = fhDense.Release(ctx)
	if _, err := rfs.WriteAt(ctx, denseAttr.Ino, 0, []byte("hello world")); err != nil {
		t.Fatalf("WriteAt dense.txt: %v", err)
	}
	if pos, err := rfs.Lseek(ctx, denseAttr.Ino, 3, inofs.SeekData); err != nil || pos != 3 {
		t.Fatalf("dense SeekData(3) = (%d, %v), want (3, nil)", pos, err)
	}
	if pos, err := rfs.Lseek(ctx, denseAttr.Ino, 3, inofs.SeekHole); err != nil || pos != 11 {
		t.Fatalf("dense SeekHole(3) = (%d, %v), want (11, nil)", pos, err)
	}
	if _, err := rfs.Lseek(ctx, denseAttr.Ino, 11, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("dense SeekData(EOF) = %v, want ErrNXIO", err)
	}

	// Sparse extent file crossing chunk boundary (ChunkWindowSize=64) AND truncated read-plan (readPlanLimit=2).
	// Layout: [0,4) hole, [4,8) data, [8,24) hole, [24,28) data, [28,60) hole, [60,64) data, [64,90) hole, [90,94) data, [94,100) hole.
	srv.seedSparseExtent("root", "sparse-seek.bin", 100, map[int64][]byte{
		4:  []byte("AAAA"),
		24: []byte("BBBB"),
		60: []byte("CCCC"),
		90: []byte("DDDD"),
	})
	spAttr, err := rfs.Lookup(ctx, inofs.RootIno, "sparse-seek.bin")
	if err != nil {
		t.Fatalf("Lookup sparse-seek.bin: %v", err)
	}

	cases := []struct {
		off     int64
		whence  int
		want    int64
		wantErr error
	}{
		{0, inofs.SeekData, 4, nil},
		{4, inofs.SeekData, 4, nil},
		{6, inofs.SeekData, 6, nil},
		{0, inofs.SeekHole, 0, nil},
		{4, inofs.SeekHole, 8, nil},
		{6, inofs.SeekHole, 8, nil},
		{8, inofs.SeekData, 24, nil},
		{24, inofs.SeekHole, 28, nil},
		{28, inofs.SeekData, 60, nil},
		{60, inofs.SeekHole, 64, nil},
		{64, inofs.SeekData, 90, nil},
		{90, inofs.SeekHole, 94, nil},
		{94, inofs.SeekHole, 94, nil},
		{94, inofs.SeekData, 0, inofs.ErrNXIO},
		{100, inofs.SeekData, 0, inofs.ErrNXIO},
		{100, inofs.SeekHole, 0, inofs.ErrNXIO},
	}
	for _, tc := range cases {
		got, err := rfs.Lseek(ctx, spAttr.Ino, tc.off, tc.whence)
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Lseek(%d, %d) err=%v, want %v", tc.off, tc.whence, err, tc.wantErr)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("Lseek(%d, %d) = (%d, %v), want (%d, nil)", tc.off, tc.whence, got, err, tc.want)
		}
	}

	// Implicit gaps (server omits explicit IsHole entries) + dense extent + all-hole extent.
	srv.mu.Lock()
	srv.readPlanLimit = 64
	srv.mu.Unlock()
	srv.omitHoleExtents.Store(true)
	t.Cleanup(func() { srv.omitHoleExtents.Store(false) })

	srv.seedSparseExtent("root", "implicit-gap.bin", 64, map[int64][]byte{
		10: []byte("12345"),
		40: []byte("67890"),
	})
	gapAttr, err := rfs.Lookup(ctx, inofs.RootIno, "implicit-gap.bin")
	if err != nil {
		t.Fatalf("Lookup implicit-gap.bin: %v", err)
	}
	srv.readPlanCalls.Store(0)
	if pos, err := rfs.Lseek(ctx, gapAttr.Ino, 0, inofs.SeekData); err != nil || pos != 10 {
		t.Fatalf("implicit-gap SeekData(0) = (%d, %v), want 10", pos, err)
	}
	// Subsequent seeks in the same cached chunk must issue 0 additional read-plan RPCs.
	if pos, err := rfs.Lseek(ctx, gapAttr.Ino, 10, inofs.SeekHole); err != nil || pos != 15 {
		t.Fatalf("implicit-gap SeekHole(10) = (%d, %v), want 15", pos, err)
	}
	if pos, err := rfs.Lseek(ctx, gapAttr.Ino, 15, inofs.SeekData); err != nil || pos != 40 {
		t.Fatalf("implicit-gap SeekData(15) = (%d, %v), want 40", pos, err)
	}
	if pos, err := rfs.Lseek(ctx, gapAttr.Ino, 40, inofs.SeekHole); err != nil || pos != 45 {
		t.Fatalf("implicit-gap SeekHole(40) = (%d, %v), want 45", pos, err)
	}
	if _, err := rfs.Lseek(ctx, gapAttr.Ino, 45, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("implicit-gap SeekData(45) = %v, want ErrNXIO", err)
	}
	if got := srv.readPlanCalls.Load(); got != 1 {
		t.Fatalf("cached Lseek sequence issued %d read-plan RPCs, want 1", got)
	}

	// All-hole extent file and dense extent file.
	srv.seedSparseExtent("root", "all-hole.bin", 64, nil)
	holeAttr, err := rfs.Lookup(ctx, inofs.RootIno, "all-hole.bin")
	if err != nil {
		t.Fatalf("Lookup all-hole.bin: %v", err)
	}
	if pos, err := rfs.Lseek(ctx, holeAttr.Ino, 12, inofs.SeekHole); err != nil || pos != 12 {
		t.Fatalf("all-hole SeekHole(12) = (%d, %v), want 12", pos, err)
	}
	if _, err := rfs.Lseek(ctx, holeAttr.Ino, 0, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("all-hole SeekData(0) = %v, want ErrNXIO", err)
	}

	srv.seedSparseExtent("root", "dense-ext.bin", 64, map[int64][]byte{0: bytes.Repeat([]byte("D"), 64)})
	denseExtAttr, err := rfs.Lookup(ctx, inofs.RootIno, "dense-ext.bin")
	if err != nil {
		t.Fatalf("Lookup dense-ext.bin: %v", err)
	}
	if pos, err := rfs.Lseek(ctx, denseExtAttr.Ino, 0, inofs.SeekHole); err != nil || pos != 64 {
		t.Fatalf("dense-ext SeekHole(0) = (%d, %v), want 64", pos, err)
	}
}

func TestRemoteReadDirPagePagination(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.readDirLimit = 10
	srv.mu.Unlock()
	rfs := newTestRemoteFS(t, srv, Config{Exclusive: true})

	dirAttr, err := rfs.Mkdir(ctx, inofs.RootIno, "paged", 0o755)
	if err != nil {
		t.Fatalf("Mkdir paged: %v", err)
	}
	wantNames := []string{"e1", "e2", "e3", "e4", "e5", "e6", "e7"}
	for _, name := range wantNames {
		_, fh, cerr := rfs.Create(ctx, dirAttr.Ino, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if cerr != nil {
			t.Fatalf("Create %s: %v", name, cerr)
		}
		_ = fh.Release(ctx)
	}

	if _, err := rfs.ReadDirPage(ctx, dirAttr.Ino, "", -1); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative limit: got %v, want ErrInvalid", err)
	}
	if _, err := rfs.ReadDirPage(ctx, 999999, "", 2); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("missing dir: got %v, want ErrStale", err)
	}

	var (
		gotNames []string
		cursor   string
		pages    int
	)
	for {
		page, perr := rfs.ReadDirPage(ctx, dirAttr.Ino, cursor, 2)
		if perr != nil {
			t.Fatalf("ReadDirPage cursor=%q: %v", cursor, perr)
		}
		pages++
		for _, ent := range page.Entries {
			if ent.Ino <= inofs.RootIno || ent.Attr == nil {
				t.Fatalf("entry not properly interned: %+v", ent)
			}
			// Verify interned inode works directly with GetAttr.
			if _, gerr := rfs.GetAttr(ctx, ent.Ino); gerr != nil {
				t.Fatalf("GetAttr on interned entry %s: %v", ent.Name, gerr)
			}
			gotNames = append(gotNames, ent.Name)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if pages != 4 {
		t.Fatalf("ReadDirPage pages = %d, want 4 (2+2+2+1)", pages)
	}
	if strings.Join(gotNames, ",") != strings.Join(wantNames, ",") {
		t.Fatalf("ReadDirPage names = %v, want %v", gotNames, wantNames)
	}
}

func TestRemoteCopyFileRangeDedupAndEdgeCases(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.InlineThreshold = 64
	srv.caps.MaxBlockSize = 32
	srv.caps.ChunkWindowSize = 64
	srv.readPlanLimit = 64
	srv.mu.Unlock()

	cacheDir := t.TempDir()
	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
	})

	// Validation: ReadOnly, negative args, dirs, missing ino, length == 0.
	roFS := newTestRemoteFS(t, srv, Config{Exclusive: true, ReadOnly: true})
	if _, err := roFS.CopyFileRange(ctx, inofs.RootIno, 0, inofs.RootIno, 0, 10); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("ReadOnly CopyFileRange = %v, want ErrReadOnly", err)
	}
	if _, err := rfs.CopyFileRange(ctx, inofs.RootIno, -1, inofs.RootIno, 0, 10); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative srcOff = %v, want ErrInvalid", err)
	}
	if _, err := rfs.CopyFileRange(ctx, inofs.RootIno, 0, inofs.RootIno, 0, 10); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("dir CopyFileRange = %v, want ErrIsDir", err)
	}
	if _, err := rfs.CopyFileRange(ctx, 999999, 0, inofs.RootIno, 0, 10); !errors.Is(err, inofs.ErrStale) {
		t.Fatalf("missing src CopyFileRange = %v, want ErrStale", err)
	}

	srcAttr, fhSrc, err := rfs.Create(ctx, inofs.RootIno, "src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create src.bin: %v", err)
	}
	_ = fhSrc.Release(ctx)
	dstAttr, fhDst, err := rfs.Create(ctx, inofs.RootIno, "dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create dst.bin: %v", err)
	}
	_ = fhDst.Release(ctx)

	if n, err := rfs.CopyFileRange(ctx, srcAttr.Ino, 0, dstAttr.Ino, 0, 0); err != nil || n != 0 {
		t.Fatalf("length=0 CopyFileRange = (%d, %v), want (0, nil)", n, err)
	}

	// Write a 128-byte (4 x 32-byte blocks across 2 chunk windows) extent file.
	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = byte('a' + (i % 26))
	}
	sz := int64(len(payload))
	if _, err := rfs.WriteSegments(ctx, srcAttr.Ino, []inofs.WriteSegment{{Offset: 0, Data: payload}}, &sz); err != nil {
		t.Fatalf("WriteSegments src.bin: %v", err)
	}

	// Full aligned CopyFileRange src -> dst: must hit L2 block cache (0 S3 GETs) AND server SkipUpload dedup (0 new S3 PUTs)!
	putsBefore := srv.putBlockCalls.Load()
	getsBefore := srv.getRangeCalls.Load()
	copied, err := rfs.CopyFileRange(ctx, srcAttr.Ino, 0, dstAttr.Ino, 0, 200) // clamps to EOF=128
	if err != nil || copied != 128 {
		t.Fatalf("CopyFileRange full = (%d, %v), want (128, nil)", copied, err)
	}
	if srv.putBlockCalls.Load() != putsBefore {
		t.Fatalf("expected 0 new S3 PUTs via SkipUpload dedup, got +%d", srv.putBlockCalls.Load()-putsBefore)
	}
	if srv.getRangeCalls.Load() != getsBefore {
		t.Fatalf("expected 0 S3 GETs (warm L2 block cache), got +%d", srv.getRangeCalls.Load()-getsBefore)
	}
	gotDst := make([]byte, 128)
	if n, err := rfs.ReadAt(ctx, dstAttr.Ino, 0, gotDst); err != nil || n != 128 || !bytes.Equal(gotDst, payload) {
		t.Fatalf("dst.bin mismatch after CopyFileRange: n=%d err=%v", n, err)
	}

	// Copy past src EOF returns (0, nil).
	if n, err := rfs.CopyFileRange(ctx, srcAttr.Ino, 500, dstAttr.Ino, 0, 32); err != nil || n != 0 {
		t.Fatalf("past-EOF CopyFileRange = (%d, %v), want (0, nil)", n, err)
	}

	// Partial offset copy preserves surrounding bytes in dst.
	if n, err := rfs.CopyFileRange(ctx, srcAttr.Ino, 0, dstAttr.Ino, 16, 16); err != nil || n != 16 {
		t.Fatalf("partial CopyFileRange = (%d, %v), want (16, nil)", n, err)
	}
	wantPartial := append([]byte(nil), payload...)
	copy(wantPartial[16:32], payload[0:16])
	gotPartial := make([]byte, 128)
	if n, err := rfs.ReadAt(ctx, dstAttr.Ino, 0, gotPartial); err != nil || n != 128 || !bytes.Equal(gotPartial, wantPartial) {
		t.Fatalf("partial copy mismatch: n=%d err=%v", n, err)
	}

	// Overlapping forward-shifting self-copy (dstOff > srcOff && dstOff < srcOff+length).
	selfAttr, fhSelf, err := rfs.Create(ctx, inofs.RootIno, "self.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create self.bin: %v", err)
	}
	_ = fhSelf.Release(ctx)
	origSelf := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	if _, err := rfs.WriteAt(ctx, selfAttr.Ino, 0, origSelf); err != nil {
		t.Fatalf("WriteAt self.bin: %v", err)
	}
	if n, err := rfs.CopyFileRange(ctx, selfAttr.Ino, 0, selfAttr.Ino, 5, 20); err != nil || n != 20 {
		t.Fatalf("overlapping self CopyFileRange = (%d, %v), want (20, nil)", n, err)
	}
	wantSelf := append([]byte(nil), origSelf...)
	copy(wantSelf[5:25], origSelf[0:20])
	gotSelf := make([]byte, len(origSelf))
	if n, err := rfs.ReadAt(ctx, selfAttr.Ino, 0, gotSelf); err != nil || n != len(origSelf) || !bytes.Equal(gotSelf, wantSelf) {
		t.Fatalf("overlapping self copy got %q, want %q (err=%v)", string(gotSelf[:n]), string(wantSelf), err)
	}
}

func TestRemoteCopyFileRangeServerZeroCopyAndFallback(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.InlineThreshold = 64
	srv.caps.MaxBlockSize = 32
	srv.caps.ChunkWindowSize = 64
	srv.caps.CopyRange = true
	srv.readPlanLimit = 64
	srv.mu.Unlock()

	var (
		opMu         sync.Mutex
		copyRangeOps []struct {
			bytes uint64
			err   error
		}
	)
	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive: true,
		// Intentionally no L2 block cache so a client copy would HAVE to hit S3.
		OnRemoteOp: func(name string, err error, _ time.Duration, n uint64) {
			if name == "copy_range" {
				opMu.Lock()
				copyRangeOps = append(copyRangeOps, struct {
					bytes uint64
					err   error
				}{bytes: n, err: err})
				opMu.Unlock()
			}
		},
	})

	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = byte('A' + (i % 26))
	}
	srv.seedSparseExtent("root", "zsrc.bin", int64(len(payload)), map[int64][]byte{
		0:  payload[0:32],
		32: payload[32:64],
		64: payload[64:96],
		96: payload[96:128],
	})
	srcAttr, err := rfs.Lookup(ctx, inofs.RootIno, "zsrc.bin")
	if err != nil {
		t.Fatalf("Lookup zsrc.bin: %v", err)
	}
	dstAttr, fhDst, err := rfs.Create(ctx, inofs.RootIno, "zdst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("Create zdst.bin: %v", err)
	}
	_ = fhDst.Release(ctx)
	if _, err := rfs.WriteAt(ctx, dstAttr.Ino, 0, []byte("old-data")); err != nil {
		t.Fatalf("WriteAt zdst.bin: %v", err)
	}
	// Warm dst read-plan cache to verify zero-copy invalidates it.
	warmBuf := make([]byte, 8)
	if _, err := rfs.ReadAt(ctx, dstAttr.Ino, 0, warmBuf); err != nil {
		t.Fatalf("warm ReadAt zdst.bin: %v", err)
	}
	if _, cached := rfs.readPlans.get(dstAttr.Ino, 0); !cached {
		t.Fatal("expected zdst.bin chunk 0 to be cached before CopyFileRange")
	}

	// 1. Server-side zero-copy: 0 S3 GETs, 0 S3 PUTs, read-plan invalidated, telemetry recorded.
	srv.getRangeCalls.Store(0)
	srv.putBlockCalls.Store(0)
	srv.copyRangeCalls.Store(0)

	copied, err := rfs.CopyFileRange(ctx, srcAttr.Ino, 0, dstAttr.Ino, 0, 200)
	if err != nil || copied != 128 {
		t.Fatalf("zero-copy CopyFileRange = (%d, %v), want (128, nil)", copied, err)
	}
	if srv.copyRangeCalls.Load() != 1 {
		t.Fatalf("copyRangeCalls = %d, want 1", srv.copyRangeCalls.Load())
	}
	if srv.getRangeCalls.Load() != 0 || srv.putBlockCalls.Load() != 0 {
		t.Fatalf("zero-copy performed S3 ops: gets=%d puts=%d, want (0, 0)",
			srv.getRangeCalls.Load(), srv.putBlockCalls.Load())
	}
	if _, cached := rfs.readPlans.get(dstAttr.Ino, 0); cached {
		t.Fatal("expected zdst.bin read-plan to be invalidated after zero-copy")
	}
	opMu.Lock()
	if len(copyRangeOps) != 1 || copyRangeOps[0].err != nil || copyRangeOps[0].bytes != 128 {
		opMu.Unlock()
		t.Fatalf("copy_range telemetry = %+v, want 1 ok op with 128 bytes", copyRangeOps)
	}
	opMu.Unlock()

	gotDst := make([]byte, 128)
	if n, err := rfs.ReadAt(ctx, dstAttr.Ino, 0, gotDst); err != nil || n != 128 || !bytes.Equal(gotDst, payload) {
		t.Fatalf("ReadAt zdst.bin after zero-copy: n=%d err=%v", n, err)
	}

	// 2. REVISION_CONFLICT triggers dst refresh + retry cleanly with 0 S3 ops.
	dstID, _ := rfs.ResolveNodeID(dstAttr.Ino)
	srv.mu.Lock()
	srv.nodes[dstID].revision += 5
	srv.mu.Unlock()
	srv.getRangeCalls.Store(0)
	srv.putBlockCalls.Store(0)
	srv.copyRangeCalls.Store(0)

	if n, err := rfs.CopyFileRange(ctx, srcAttr.Ino, 16, dstAttr.Ino, 0, 32); err != nil || n != 32 {
		t.Fatalf("CopyFileRange after REVISION_CONFLICT = (%d, %v), want (32, nil)", n, err)
	}
	if srv.copyRangeCalls.Load() != 2 {
		t.Fatalf("REVISION_CONFLICT copyRangeCalls = %d, want 2 (initial conflict + retry)", srv.copyRangeCalls.Load())
	}
	if srv.getRangeCalls.Load() != 0 || srv.putBlockCalls.Load() != 0 {
		t.Fatalf("REVISION_CONFLICT retry performed S3 ops: gets=%d puts=%d",
			srv.getRangeCalls.Load(), srv.putBlockCalls.Load())
	}
	gotSlice := make([]byte, 32)
	if n, err := rfs.ReadAt(ctx, dstAttr.Ino, 0, gotSlice); err != nil || n != 32 || !bytes.Equal(gotSlice, payload[16:48]) {
		t.Fatalf("ReadAt after REVISION_CONFLICT copy: n=%d err=%v", n, err)
	}

	// 3. Graceful fallback on 404, 501, 409 LAYOUT_CONFLICT (use_client_copy and empty remedy).
	fallbackCases := []struct {
		name  string
		write func(w http.ResponseWriter)
	}{
		{
			name: "http_404_legacy",
			write: func(w http.ResponseWriter) {
				http.NotFound(w, nil)
			},
		},
		{
			name: "http_501_unimplemented",
			write: func(w http.ResponseWriter) {
				writeV2Err(w, http.StatusNotImplemented, client.V2MetaErrCodeViewNotImplemented, 38, "not implemented")
			},
		},
		{
			name: "http_409_use_client_copy",
			write: func(w http.ResponseWriter) {
				writeJSON(w, http.StatusConflict, client.V2MetaErrorResponse{
					Code:    client.V2MetaErrCodeLayoutConflict,
					Errno:   22,
					Message: "copy range requires client fallback",
					Remedy:  "use_client_copy",
				})
			},
		},
		{
			name: "http_409_empty_remedy",
			write: func(w http.ResponseWriter) {
				writeJSON(w, http.StatusConflict, client.V2MetaErrorResponse{
					Code:    client.V2MetaErrCodeLayoutConflict,
					Errno:   22,
					Message: "layout conflict",
				})
			},
		},
	}
	for _, tc := range fallbackCases {
		t.Run(tc.name, func(t *testing.T) {
			fbDst, fh, cerr := rfs.Create(ctx, inofs.RootIno, "fb-"+tc.name+".bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if cerr != nil {
				t.Fatalf("Create fb dst: %v", cerr)
			}
			_ = fh.Release(ctx)

			srv.hookMu.Lock()
			srv.onCopyRange = func(w http.ResponseWriter, _ client.V2MetaCopyRangeRequest) bool {
				tc.write(w)
				return true
			}
			srv.hookMu.Unlock()
			t.Cleanup(func() {
				srv.hookMu.Lock()
				srv.onCopyRange = nil
				srv.hookMu.Unlock()
			})

			srv.copyRangeCalls.Store(0)
			n, cerr := rfs.CopyFileRange(ctx, srcAttr.Ino, 0, fbDst.Ino, 0, 128)
			if cerr != nil || n != 128 {
				t.Fatalf("fallback CopyFileRange = (%d, %v), want (128, nil)", n, cerr)
			}
			if srv.copyRangeCalls.Load() != 1 {
				t.Fatalf("expected 1 copy-range probe before fallback, got %d", srv.copyRangeCalls.Load())
			}
			got := make([]byte, 128)
			if rn, rerr := rfs.ReadAt(ctx, fbDst.Ino, 0, got); rerr != nil || rn != 128 || !bytes.Equal(got, payload) {
				t.Fatalf("fallback dst data mismatch: n=%d err=%v", rn, rerr)
			}
		})
	}

	// 4. Non-fallback errors (403, ENOSPC, non-fallback layout conflict) return mapped errors directly without fallback.
	errCases := []struct {
		name    string
		write   func(w http.ResponseWriter)
		wantErr error
	}{
		{
			name: "forbidden_403",
			write: func(w http.ResponseWriter) {
				writeV2Err(w, http.StatusForbidden, client.V2MetaErrCodeAccessDenied, 13, "denied")
			},
			wantErr: inofs.ErrAccess,
		},
		{
			name: "quota_enospc",
			write: func(w http.ResponseWriter) {
				writeV2Err(w, http.StatusInsufficientStorage, client.V2MetaErrCodeBudgetExceeded, 28, "no space")
			},
			wantErr: inofs.ErrNoSpace,
		},
		{
			name: "layout_conflict_other_remedy",
			write: func(w http.ResponseWriter) {
				writeJSON(w, http.StatusConflict, client.V2MetaErrorResponse{
					Code:    client.V2MetaErrCodeLayoutConflict,
					Errno:   22,
					Message: "incompatible",
					Remedy:  "use_compatible_write_mode",
				})
			},
			wantErr: inofs.ErrLayoutConflict,
		},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			srv.hookMu.Lock()
			srv.onCopyRange = func(w http.ResponseWriter, _ client.V2MetaCopyRangeRequest) bool {
				tc.write(w)
				return true
			}
			srv.hookMu.Unlock()
			t.Cleanup(func() {
				srv.hookMu.Lock()
				srv.onCopyRange = nil
				srv.hookMu.Unlock()
			})

			srv.getRangeCalls.Store(0)
			srv.putBlockCalls.Store(0)
			n, cerr := rfs.CopyFileRange(ctx, srcAttr.Ino, 0, dstAttr.Ino, 0, 64)
			if n != 0 || !errors.Is(cerr, tc.wantErr) {
				t.Fatalf("CopyFileRange err = (%d, %v), want (0, %v)", n, cerr, tc.wantErr)
			}
			if srv.getRangeCalls.Load() != 0 || srv.putBlockCalls.Load() != 0 {
				t.Fatalf("non-fallback error should not trigger client copy S3 ops: gets=%d puts=%d",
					srv.getRangeCalls.Load(), srv.putBlockCalls.Load())
			}
		})
	}
}

/* Multi-Dir Striping, Refcounted FD Pool, CRC32C, and Parallel SHA256 Tests */

func TestBlockCacheMultiDirStripingRecoveryAndPerDirFreeSpace(t *testing.T) {
	dir0 := t.TempDir()
	dir1 := t.TempDir()
	dir2 := t.TempDir()

	// 1. Config list parsing (os.PathListSeparator, blank skipping, deduplication).
	sep := string(os.PathListSeparator)
	cfg := (Config{
		BlockCacheDir: dir0 + sep + "  " + sep + dir1 + sep + dir0 + sep,
	}).withDefaults()
	if len(cfg.BlockCacheDirs) != 2 || cfg.BlockCacheDirs[0] != filepath.Clean(dir0) || cfg.BlockCacheDirs[1] != filepath.Clean(dir1) {
		t.Fatalf("normalized BlockCacheDirs = %v, want [%s %s]", cfg.BlockCacheDirs, dir0, dir1)
	}
	if cfg.BlockCacheMaxOpenFDs != defaultBlockCacheMaxOpenFDs {
		t.Fatalf("default BlockCacheMaxOpenFDs = %d, want %d", cfg.BlockCacheMaxOpenFDs, defaultBlockCacheMaxOpenFDs)
	}
	cfgMulti := (Config{
		BlockCacheDir:  dir0,
		BlockCacheDirs: []string{dir1, " ", dir2, dir1},
	}).withDefaults()
	if len(cfgMulti.BlockCacheDirs) != 2 || cfgMulti.BlockCacheDirs[0] != filepath.Clean(dir1) || cfgMulti.BlockCacheDirs[1] != filepath.Clean(dir2) {
		t.Fatalf("explicit BlockCacheDirs = %v, want [%s %s]", cfgMulti.BlockCacheDirs, dir1, dir2)
	}

	// 2. Deterministic striping across 3 directories.
	bc, err := openBlockCacheWithOptions(blockCacheOptions{
		dirs:       []string{dir0, dir1, dir2},
		maxBytes:   1 << 20,
		freeRatio:  -1,
		maxOpenFDs: 16,
	})
	if err != nil {
		t.Fatalf("openBlockCacheWithOptions: %v", err)
	}
	const numKeys = 60
	payloads := make(map[string][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("x/stripe-block-%03d", i)
		data := bytes.Repeat([]byte{byte('a' + (i % 26))}, 128)
		payloads[key] = data
		if !bc.Put(key, data) {
			t.Fatalf("Put %s failed", key)
		}
		sum, hash := blockCacheDigest(key)
		wantDirIdx := int(binary.BigEndian.Uint32(sum[:4]) % 3)
		wantPath := filepath.Join([]string{dir0, dir1, dir2}[wantDirIdx], hash[:2], hash[2:4], hash+".blk")
		if _, serr := os.Stat(wantPath); serr != nil {
			t.Fatalf("key %s not placed in deterministic stripe %d (%s): %v", key, wantDirIdx, wantPath, serr)
		}
	}
	counts := bc.dirCounts()
	if len(counts) != 3 || counts[0] == 0 || counts[1] == 0 || counts[2] == 0 || counts[0]+counts[1]+counts[2] != numKeys {
		t.Fatalf("expected balanced stripe distribution across 3 dirs, got %v", counts)
	}
	for key, want := range payloads {
		got := make([]byte, len(want))
		if !bc.ReadRange(key, 0, int64(len(want)), got) || !bytes.Equal(got, want) {
			t.Fatalf("ReadRange %s mismatch", key)
		}
	}
	bc.Close()

	// 3. Startup recovery across all 3 dirs + leftover .tmp. cleanup in every dir.
	for i, d := range []string{dir0, dir1, dir2} {
		tmpFile := filepath.Join(d, "ff", "ee", fmt.Sprintf("orphan-%d.blk.tmp.1", i))
		if err := os.MkdirAll(filepath.Dir(tmpFile), 0o755); err != nil {
			t.Fatalf("mkdir tmp: %v", err)
		}
		if err := os.WriteFile(tmpFile, []byte("junk"), 0o600); err != nil {
			t.Fatalf("write tmp: %v", err)
		}
	}
	bc2, err := openBlockCacheWithOptions(blockCacheOptions{
		dirs:       []string{dir0, dir1, dir2},
		maxBytes:   1 << 20,
		freeRatio:  -1,
		maxOpenFDs: 16,
	})
	if err != nil {
		t.Fatalf("reopen multi-dir blockCache: %v", err)
	}
	t.Cleanup(bc2.Close)
	cnt, total := bc2.stats()
	if cnt != numKeys || total != numKeys*128 {
		t.Fatalf("recovered multi-dir stats = (%d, %d), want (%d, %d)", cnt, total, numKeys, numKeys*128)
	}
	for i, d := range []string{dir0, dir1, dir2} {
		tmpFile := filepath.Join(d, "ff", "ee", fmt.Sprintf("orphan-%d.blk.tmp.1", i))
		if _, serr := os.Stat(tmpFile); !os.IsNotExist(serr) {
			t.Fatalf("expected leftover tmp in dir %d removed, statErr=%v", i, serr)
		}
	}
	for key, want := range payloads {
		got := make([]byte, len(want))
		if !bc2.ReadRange(key, 0, int64(len(want)), got) || !bytes.Equal(got, want) {
			t.Fatalf("recovered ReadRange %s mismatch", key)
		}
	}
	bc2.Close()

	// 4. Aggregate LRU eviction across all stripe dirs.
	bcSmall, err := openBlockCacheWithOptions(blockCacheOptions{
		dirs:       []string{dir0, dir1, dir2},
		maxBytes:   10 * 128,
		freeRatio:  -1,
		maxOpenFDs: 8,
	})
	if err != nil {
		t.Fatalf("open bounded multi-dir blockCache: %v", err)
	}
	t.Cleanup(bcSmall.Close)
	scnt, stotal := bcSmall.stats()
	if scnt != 10 || stotal != 10*128 {
		t.Fatalf("aggregate bounded LRU stats = (%d, %d), want (10, %d)", scnt, stotal, 10*128)
	}
	if onDisk := countBlkFiles(t, dir0) + countBlkFiles(t, dir1) + countBlkFiles(t, dir2); onDisk != 10 {
		t.Fatalf("on-disk .blk count across 3 dirs = %d, want 10", onDisk)
	}

	// 5. Per-dir free-space guard isolates full NVMe #0 from healthy NVMe #1.
	nvme0 := filepath.Clean(t.TempDir())
	nvme1 := filepath.Clean(t.TempDir())
	var freeMu sync.Mutex
	ratios := map[string]float64{
		nvme0: 0.50,
		nvme1: 0.50,
	}
	freeFn := func(dir string) (float64, bool) {
		freeMu.Lock()
		defer freeMu.Unlock()
		r, ok := ratios[filepath.Clean(dir)]
		return r, ok
	}

	bcGuard, err := openBlockCacheWithOptions(blockCacheOptions{
		dirs:        []string{nvme0, nvme1},
		maxBytes:    1 << 20,
		freeRatio:   0.10,
		maxOpenFDs:  8,
		freeRatioFn: freeFn,
	})
	if err != nil {
		t.Fatalf("openBlockCacheWithOptions guard: %v", err)
	}
	t.Cleanup(bcGuard.Close)

	findKeysForDir := func(targetIdx, want int, prefix string) []string {
		var out []string
		for i := 0; len(out) < want; i++ {
			k := fmt.Sprintf("%s-%d", prefix, i)
			sum, _ := blockCacheDigest(k)
			if int(binary.BigEndian.Uint32(sum[:4])%2) == targetIdx {
				out = append(out, k)
			}
		}
		return out
	}
	dir0Keys := findKeysForDir(0, 4, "x/d0")
	dir1Keys := findKeysForDir(1, 4, "x/d1")
	for _, k := range dir0Keys[:3] {
		if !bcGuard.Put(k, bytes.Repeat([]byte("0"), 64)) {
			t.Fatalf("initial Put %s on healthy nvme0 failed", k)
		}
	}
	for _, k := range dir1Keys[:3] {
		if !bcGuard.Put(k, bytes.Repeat([]byte("1"), 64)) {
			t.Fatalf("initial Put %s on healthy nvme1 failed", k)
		}
	}

	// Simulate nvme0 dropping below 10% free while nvme1 remains at 50%.
	freeMu.Lock()
	ratios[nvme0] = 0.04
	freeMu.Unlock()

	if bcGuard.Put(dir0Keys[3], bytes.Repeat([]byte("0"), 64)) {
		t.Fatal("expected Put targeting full nvme0 to return false")
	}
	// nvme0 blocks evicted; nvme1 blocks preserved and new writes to nvme1 still succeed.
	if got := bcGuard.dirCounts(); got[0] != 0 || got[1] != 3 {
		t.Fatalf("after nvme0 low-space eviction, dirCounts = %v, want [0 3]", got)
	}
	if !bcGuard.Put(dir1Keys[3], bytes.Repeat([]byte("1"), 64)) {
		t.Fatal("expected Put targeting healthy nvme1 to succeed while nvme0 is full")
	}
	if got := bcGuard.dirCounts(); got[0] != 0 || got[1] != 4 {
		t.Fatalf("after healthy nvme1 Put, dirCounts = %v, want [0 4]", got)
	}
}

func TestBlockCacheFDPoolReuseEvictionCloseAndRace(t *testing.T) {
	// 1. Pool cap, FD reuse, eviction cleanup, Close() cleanup.
	dir := t.TempDir()
	bc, err := openBlockCacheWithOptions(blockCacheOptions{
		dirs:       []string{dir},
		maxBytes:   1 << 20,
		freeRatio:  -1,
		maxOpenFDs: 4,
	})
	if err != nil {
		t.Fatalf("openBlockCacheWithOptions: %v", err)
	}

	const totalBlocks = 10
	for i := 0; i < totalBlocks; i++ {
		key := fmt.Sprintf("x/fd-blk-%02d", i)
		if !bc.Put(key, bytes.Repeat([]byte{byte('A' + i)}, 256)) {
			t.Fatalf("Put %s failed", key)
		}
	}
	buf := make([]byte, 256)
	for round := 0; round < 3; round++ {
		for i := 0; i < totalBlocks; i++ {
			key := fmt.Sprintf("x/fd-blk-%02d", i)
			if !bc.ReadRange(key, 0, 256, buf) || !bytes.Equal(buf, bytes.Repeat([]byte{byte('A' + i)}, 256)) {
				t.Fatalf("ReadRange %s failed", key)
			}
			if open := bc.openFDCount(); open > 4 {
				t.Fatalf("openFDCount = %d, exceeded maxOpenFDs=4", open)
			}
		}
	}
	if open := bc.openFDCount(); open != 4 {
		t.Fatalf("expected 4 pooled FDs after warm reads, got %d", open)
	}
	bc.Close()
	if open := bc.openFDCount(); open != 0 {
		t.Fatalf("openFDCount after Close = %d, want 0", open)
	}
	if bc.ReadRange("x/fd-blk-00", 0, 16, buf) {
		t.Fatal("expected ReadRange after Close to return false")
	}

	// 2. Pooling disabled (maxOpenFDs < 0) never retains open FDs.
	bcNoPool, err := openBlockCacheWithOptions(blockCacheOptions{
		dirs:       []string{dir},
		maxBytes:   1 << 20,
		freeRatio:  -1,
		maxOpenFDs: -1,
	})
	if err != nil {
		t.Fatalf("open unpooled blockCache: %v", err)
	}
	t.Cleanup(bcNoPool.Close)
	if !bcNoPool.ReadRange("x/fd-blk-00", 0, 256, buf) {
		t.Fatal("unpooled ReadRange failed")
	}
	if open := bcNoPool.openFDCount(); open != 0 {
		t.Fatalf("unpooled openFDCount = %d, want 0", open)
	}

	// 3. FS.Stop releases pooled FDs cleanly.
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.MaxBlockSize = 128
	srv.caps.ChunkWindowSize = 512
	srv.readPlanLimit = 64
	srv.mu.Unlock()
	srv.seedVirtualExtent("root", "stopfd.bin", 128, map[int64][]byte{0: bytes.Repeat([]byte("S"), 128)})
	stopDir := t.TempDir()
	cl := client.New(srv.srv.URL, "test-key")
	rfs, err := New(Config{
		Client:               cl,
		Exclusive:            true,
		BlockCacheDir:        stopDir,
		BlockCacheMaxBytes:   1 << 20,
		BlockCacheFreeRatio:  -1,
		BlockCacheMaxOpenFDs: 8,
	})
	if err != nil {
		t.Fatalf("New rfs: %v", err)
	}
	if err := rfs.Start(ctx); err != nil {
		t.Fatalf("Start rfs: %v", err)
	}
	attr, err := rfs.Lookup(ctx, inofs.RootIno, "stopfd.bin")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	rbuf := make([]byte, 128)
	if _, err := rfs.ReadAt(ctx, attr.Ino, 0, rbuf); err != nil {
		t.Fatalf("first ReadAt: %v", err)
	}
	if _, err := rfs.ReadAt(ctx, attr.Ino, 0, rbuf); err != nil {
		t.Fatalf("second ReadAt (populate FD pool): %v", err)
	}
	if rfs.blockCache.openFDCount() != 1 {
		t.Fatalf("expected 1 pooled FD before Stop, got %d", rfs.blockCache.openFDCount())
	}
	if err := rfs.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if rfs.blockCache.openFDCount() != 0 {
		t.Fatalf("expected 0 pooled FDs after Stop, got %d", rfs.blockCache.openFDCount())
	}

	// 4. High-contention -race stress test: concurrent ReadRange + Put + LRU eviction + Close.
	stressDirs := []string{t.TempDir(), t.TempDir()}
	stressBC, err := openBlockCacheWithOptions(blockCacheOptions{
		dirs:       stressDirs,
		maxBytes:   6 * 512, // forces frequent LRU eviction across 24 keys
		freeRatio:  -1,
		maxOpenFDs: 4,
	})
	if err != nil {
		t.Fatalf("open stress blockCache: %v", err)
	}
	const stressKeys = 24
	expectedData := make([][]byte, stressKeys)
	for i := 0; i < stressKeys; i++ {
		expectedData[i] = bytes.Repeat([]byte{byte(i + 1)}, 512)
		stressBC.Put(fmt.Sprintf("x/stress-%02d", i), expectedData[i])
	}

	var (
		wg       sync.WaitGroup
		errCh    = make(chan error, 32)
		stopFlag atomic.Bool
	)
	for r := 0; r < 12; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			local := make([]byte, 128)
			for iter := 0; !stopFlag.Load() && iter < 400; iter++ {
				idx := (id + iter) % stressKeys
				off := int64((iter % 4) * 128)
				key := fmt.Sprintf("x/stress-%02d", idx)
				if stressBC.ReadRange(key, off, 128, local) {
					if !bytes.Equal(local, expectedData[idx][off:off+128]) {
						errCh <- fmt.Errorf("reader %d data mismatch on %s", id, key)
						return
					}
				}
			}
		}(r)
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; !stopFlag.Load() && iter < 200; iter++ {
				idx := (id*5 + iter) % stressKeys
				stressBC.Put(fmt.Sprintf("x/stress-%02d", idx), expectedData[idx])
			}
		}(w)
	}
	time.Sleep(40 * time.Millisecond)
	stressBC.Close()
	stopFlag.Store(true)
	wg.Wait()
	close(errCh)
	for serr := range errCh {
		t.Fatal(serr)
	}
	if open := stressBC.openFDCount(); open != 0 {
		t.Fatalf("stress openFDCount after Close = %d, want 0", open)
	}
}

func TestBlockCacheVerifyCRCCorruptionAutoHeal(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	srv.mu.Lock()
	srv.caps.ChunkWindowSize = 64 << 20
	srv.caps.MaxBlockSize = 4 << 20
	srv.caps.MaxReadPlanBlocks = 512
	srv.readPlanLimit = 512
	srv.mu.Unlock()

	payload := make([]byte, 8192)
	for i := range payload {
		payload[i] = byte((i*17 + 3) & 0xff)
	}
	_, keys := srv.seedVirtualExtent("root", "crc.bin", int64(len(payload)), map[int64][]byte{0: payload})
	blockKey := keys[0]
	hash := blockCacheHash(blockKey)

	cacheDir := t.TempDir()
	// Plant an old raw .blk file to confirm verifyCRC ignores raw .blk and uses .blkc.
	rawPath := filepath.Join(cacheDir, hash[:2], hash[2:4], hash+".blk")
	if err := os.MkdirAll(filepath.Dir(rawPath), 0o755); err != nil {
		t.Fatalf("mkdir raw: %v", err)
	}
	if err := os.WriteFile(rawPath, bytes.Repeat([]byte("RAW"), 100), 0o600); err != nil {
		t.Fatalf("write raw .blk: %v", err)
	}
	// Plant a truncated .blkc file to confirm startup recovery deletes it cleanly.
	truncHash := strings.Repeat("b", 64)
	truncPath := filepath.Join(cacheDir, truncHash[:2], truncHash[2:4], truncHash+".blkc")
	if err := os.MkdirAll(filepath.Dir(truncPath), 0o755); err != nil {
		t.Fatalf("mkdir trunc: %v", err)
	}
	if err := os.WriteFile(truncPath, []byte("D9BKshort"), 0o600); err != nil {
		t.Fatalf("write trunc .blkc: %v", err)
	}

	cl1 := client.New(srv.srv.URL, "test-key")
	fs1, err := New(Config{
		Client:              cl1,
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
		BlockCacheVerifyCRC: true,
	})
	if err != nil {
		t.Fatalf("New fs1: %v", err)
	}
	if err := fs1.Start(ctx); err != nil {
		t.Fatalf("Start fs1: %v", err)
	}
	if _, serr := os.Stat(truncPath); !os.IsNotExist(serr) {
		t.Fatalf("expected truncated .blkc removed on startup, statErr=%v", serr)
	}

	attr1, err := fs1.Lookup(ctx, inofs.RootIno, "crc.bin")
	if err != nil {
		t.Fatalf("Lookup crc.bin: %v", err)
	}
	got := make([]byte, len(payload))
	if n, err := fs1.ReadAt(ctx, attr1.Ino, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("initial ReadAt crc.bin: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 1 {
		t.Fatalf("expected 1 full S3 GET (raw .blk ignored), got %d", srv.fullBlockGetCalls.Load())
	}

	// Verify exact 16-byte .blkc binary header format on disk.
	blkcPath := filepath.Join(cacheDir, hash[:2], hash[2:4], hash+".blkc")
	onDisk, err := os.ReadFile(blkcPath)
	if err != nil {
		t.Fatalf("read .blkc: %v", err)
	}
	if len(onDisk) != blockCRCHeaderSize+len(payload) {
		t.Fatalf(".blkc size = %d, want %d", len(onDisk), blockCRCHeaderSize+len(payload))
	}
	if string(onDisk[0:4]) != "D9BK" ||
		binary.BigEndian.Uint16(onDisk[4:6]) != 1 ||
		binary.BigEndian.Uint16(onDisk[6:8]) != 0 ||
		binary.BigEndian.Uint32(onDisk[8:12]) != uint32(len(payload)) ||
		binary.BigEndian.Uint32(onDisk[12:16]) != crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)) {
		t.Fatalf("unexpected .blkc header: %x", onDisk[:blockCRCHeaderSize])
	}

	// Warm partial read uses cached .blkc with 0 S3 GETs.
	slice := make([]byte, 512)
	if n, err := fs1.ReadAt(ctx, attr1.Ino, 1024, slice); err != nil || n != 512 || !bytes.Equal(slice, payload[1024:1536]) {
		t.Fatalf("warm partial ReadAt .blkc: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 1 {
		t.Fatalf("warm partial read triggered S3 GET: %d", srv.fullBlockGetCalls.Load())
	}

	// 1. Corrupt header magic in-place while FD is pooled -> partial ReadAt detects, evicts, heals via S3!
	corruptByte := func(offset int64) {
		t.Helper()
		f, oerr := os.OpenFile(blkcPath, os.O_RDWR, 0)
		if oerr != nil {
			t.Fatalf("open .blkc for corruption: %v", oerr)
		}
		var b [1]byte
		if _, rerr := f.ReadAt(b[:], offset); rerr != nil {
			_ = f.Close()
			t.Fatalf("read byte at %d: %v", offset, rerr)
		}
		b[0] ^= 0xff
		if _, werr := f.WriteAt(b[:], offset); werr != nil {
			_ = f.Close()
			t.Fatalf("write byte at %d: %v", offset, werr)
		}
		_ = f.Close()
	}

	corruptByte(0) // corrupt magic while FD is pooled
	if n, err := fs1.ReadAt(ctx, attr1.Ino, 2048, slice); err != nil || n != 512 || !bytes.Equal(slice, payload[2048:2560]) {
		t.Fatalf("ReadAt after header corruption: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 2 {
		t.Fatalf("header corruption should trigger 1 S3 re-fetch heal (total=2), got %d", srv.fullBlockGetCalls.Load())
	}
	// Healed .blkc serves next read with 0 S3 GETs.
	if n, err := fs1.ReadAt(ctx, attr1.Ino, 2048, slice); err != nil || n != 512 || !bytes.Equal(slice, payload[2048:2560]) {
		t.Fatalf("ReadAt after header heal: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 2 {
		t.Fatalf("healed read triggered unexpected S3 GET: %d", srv.fullBlockGetCalls.Load())
	}

	// 2. Corrupt payload bit on disk -> restart (cold open into FD pool) detects CRC32C mismatch & heals via S3!
	_ = fs1.Stop(ctx)
	corruptByte(blockCRCHeaderSize + 4096)

	fs2 := newTestRemoteFS(t, srv, Config{
		Exclusive:           true,
		BlockCacheDir:       cacheDir,
		BlockCacheMaxBytes:  64 << 20,
		BlockCacheFreeRatio: -1,
		BlockCacheVerifyCRC: true,
	})
	attr2, err := fs2.Lookup(ctx, inofs.RootIno, "crc.bin")
	if err != nil {
		t.Fatalf("Lookup fs2: %v", err)
	}
	if n, err := fs2.ReadAt(ctx, attr2.Ino, 100, slice); err != nil || n != 512 || !bytes.Equal(slice, payload[100:612]) {
		t.Fatalf("ReadAt after payload corruption on restart: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 3 {
		t.Fatalf("payload corruption on cold open should trigger S3 heal (total=3), got %d", srv.fullBlockGetCalls.Load())
	}
	// After healing, subsequent read hits local cache with 0 S3 GETs.
	if n, err := fs2.ReadAt(ctx, attr2.Ino, 4096, slice); err != nil || n != 512 || !bytes.Equal(slice, payload[4096:4608]) {
		t.Fatalf("ReadAt after payload heal: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 3 {
		t.Fatalf("post-heal ReadAt triggered S3 GET: %d", srv.fullBlockGetCalls.Load())
	}

	// 3. Unpooled mode (BlockCacheMaxOpenFDs < 0) detects live payload bit-flip on every partial read!
	fs3 := newTestRemoteFS(t, srv, Config{
		Exclusive:            true,
		BlockCacheDir:        cacheDir,
		BlockCacheMaxBytes:   64 << 20,
		BlockCacheFreeRatio:  -1,
		BlockCacheMaxOpenFDs: -1,
		BlockCacheVerifyCRC:  true,
	})
	attr3, err := fs3.Lookup(ctx, inofs.RootIno, "crc.bin")
	if err != nil {
		t.Fatalf("Lookup fs3: %v", err)
	}
	corruptByte(blockCRCHeaderSize + 5000)
	if n, err := fs3.ReadAt(ctx, attr3.Ino, 0, slice); err != nil || n != 512 || !bytes.Equal(slice, payload[0:512]) {
		t.Fatalf("unpooled ReadAt after payload corruption: n=%d err=%v", n, err)
	}
	if srv.fullBlockGetCalls.Load() != 4 {
		t.Fatalf("unpooled payload corruption should trigger S3 heal (total=4), got %d", srv.fullBlockGetCalls.Load())
	}
}

func TestSplitExtentBlocksParallelSHA256Determinism(t *testing.T) {
	// Single-block inline path (len(blocks) == 1).
	one := []byte("single-block-payload")
	singlePieces := splitExtentPieces([]inofs.WriteSegment{{Offset: 100, Data: one}}, 4096, 65536)
	singleBlocks, singleRefs, singleConsumed := packExtentBatch(singlePieces, 4096, 65536, maxExtentSlicesPerCommit)
	wantOneSum := sha256.Sum256(one)
	if singleConsumed != 1 || len(singleBlocks) != 1 || len(singleRefs) != 1 ||
		singleBlocks[0].chunk != 0 || singleBlocks[0].off != 100 ||
		singleRefs[0].bOff != 0 || singleBlocks[0].sha256 != hex.EncodeToString(wantOneSum[:]) {
		t.Fatalf("single block mismatch: blocks=%+v refs=%+v consumed=%d", singleBlocks, singleRefs, singleConsumed)
	}

	// Multi-block batch spanning multiple chunks and uneven tail block (16 MiB+ total).
	const (
		maxBlock    int64 = 1 << 20
		chunkWindow int64 = 4 << 20
		totalSize         = 16<<20 + 137
	)
	big := make([]byte, totalSize)
	for i := range big {
		big[i] = byte((i*131 + 19) & 0xff)
	}
	segs := []inofs.WriteSegment{
		{Offset: 0, Data: big},
	}

	pieces := splitExtentPieces(segs, maxBlock, chunkWindow)
	got, gotRefs, gotConsumed := packExtentBatch(pieces, maxBlock, chunkWindow, maxExtentSlicesPerCommit)
	if gotConsumed != 17 || len(got) != 17 || len(gotRefs) != 17 {
		t.Fatalf("packExtentBatch produced blocks=%d refs=%d consumed=%d, want 17", len(got), len(gotRefs), gotConsumed)
	}

	// Compare every block's chunk, offset, slice, and SHA256 against serial reference.
	var pos int64
	for i, blk := range got {
		wantChunk := uint32(pos / chunkWindow)
		wantOff := uint32(pos % chunkWindow)
		wantLen := min(int64(len(big))-pos, maxBlock)
		wantSlice := big[pos : pos+wantLen]
		wantSum := sha256.Sum256(wantSlice)
		wantHex := hex.EncodeToString(wantSum[:])
		if blk.chunk != wantChunk || blk.off != wantOff || int64(len(blk.data)) != wantLen || blk.sha256 != wantHex {
			t.Fatalf("block %d mismatch: got (chunk=%d off=%d len=%d sha=%s), want (%d %d %d %s)",
				i, blk.chunk, blk.off, len(blk.data), blk.sha256, wantChunk, wantOff, wantLen, wantHex)
		}
		if gotRefs[i].bOff != 0 || gotRefs[i].blockIdx != i {
			t.Fatalf("ref %d mismatch: %+v", i, gotRefs[i])
		}
		pos += wantLen
	}

	// Repeated concurrent calls produce identical digests under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := splitExtentPieces(segs, maxBlock, chunkWindow)
			res, _, _ := packExtentBatch(p, maxBlock, chunkWindow, maxExtentSlicesPerCommit)
			if len(res) != len(got) {
				errCh <- fmt.Errorf("len=%d want %d", len(res), len(got))
				return
			}
			for i := range res {
				if res[i].sha256 != got[i].sha256 {
					errCh <- fmt.Errorf("block %d sha mismatch: %s vs %s", i, res[i].sha256, got[i].sha256)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestReadPlanCacheInFlightEpochFencing(t *testing.T) {
	ctx := context.Background()

	runFlightCase := func(t *testing.T, triggerInvalidation func(t *testing.T, srv *mockV2Server, rfs *FS, ino uint64, nodeID string)) {
		t.Helper()
		srv := newMockV2Server(t)
		rfs := newTestRemoteFS(t, srv, Config{Exclusive: false})
		srv.waitForSSEClient(t)

		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "plan-flight.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)
		nodeID, _ := rfs.ResolveNodeID(attr.Ino)

		oldData := []byte("OLD-BEFORE-TRUNCATE")
		oldSz := int64(len(oldData))
		if _, err := rfs.WriteSegments(ctx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: oldData}}, &oldSz); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		// Ensure cache starts empty before flight 1.
		rfs.invalidateReadPlans(attr.Ino)

		flight1Entered := make(chan struct{})
		releaseFlight1 := make(chan struct{})
		var releaseOnce sync.Once
		release1 := func() { releaseOnce.Do(func() { close(releaseFlight1) }) }
		defer release1()
		var callSeq atomic.Int32

		srv.hookMu.Lock()
		srv.beforeReadPlan = func(w http.ResponseWriter, req client.V2MetaReadPlanRequest) bool {
			if req.NodeID != nodeID {
				return false
			}
			seq := callSeq.Add(1)
			if seq != 1 {
				return false
			}
			// Snapshot the stale rev-2 response BEFORE blocking so flight 1 returns
			// genuinely stale pre-truncate data once unblocked.
			srv.mu.Lock()
			n := srv.nodes[nodeID]
			staleAttr := srv.attrLocked(n)
			stalePayload := append([]byte(nil), n.data...)
			srv.mu.Unlock()

			close(flight1Entered)
			<-releaseFlight1

			writeJSON(w, http.StatusOK, client.V2MetaReadPlanResponse{
				Attr:             staleAttr,
				InlineDataBase64: base64.StdEncoding.EncodeToString(stalePayload),
				Extents:          []client.V2MetaReadExtent{},
			})
			return true
		}
		srv.hookMu.Unlock()

		// 1. Start Read 1 and pause it inside /v2/meta/read-plan.
		type readRes struct {
			data []byte
			err  error
		}
		read1Ch := make(chan readRes, 1)
		go func() {
			buf := make([]byte, 64)
			n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, buf)
			read1Ch <- readRes{data: buf[:n], err: rerr}
		}()

		select {
		case <-flight1Entered:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for flight 1 to enter /v2/meta/read-plan")
		}

		// 2. Truncate the file on the server to rev 3 ("NEW!") and fire invalidation.
		newData := []byte("NEW!")
		srv.mu.Lock()
		srv.nodes[nodeID].data = append([]byte(nil), newData...)
		srv.nodes[nodeID].revision = 3
		srv.mu.Unlock()
		triggerInvalidation(t, srv, rfs, attr.Ino, nodeID)

		// 3. While Read 1 is STILL paused in flight, Read 2 MUST start a NEW read-plan
		//    flight (NOT join Read 1) and immediately observe the fresh truncated bytes!
		read2Ch := make(chan readRes, 1)
		go func() {
			buf := make([]byte, 64)
			n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, buf)
			read2Ch <- readRes{data: buf[:n], err: rerr}
		}()

		select {
		case r2 := <-read2Ch:
			if r2.err != nil || string(r2.data) != string(newData) {
				release1()
				t.Fatalf("Read 2 = (%q, %v), want (%q, nil)", string(r2.data), r2.err, string(newData))
			}
		case <-time.After(3 * time.Second):
			release1()
			t.Fatal("Read 2 blocked on stale pre-invalidation flight 1!")
		}

		// 4. Unblock stale Read 1 and wait for it to finish.
		release1()
		select {
		case r1 := <-read1Ch:
			if r1.err != nil {
				t.Fatalf("Read 1 err: %v", r1.err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for flight 1 to finish")
		}

		// 5. Read 3 MUST still serve fresh truncated content from cache (read-plan count == 2).
		buf3 := make([]byte, 64)
		n3, err := rfs.ReadAt(ctx, attr.Ino, 0, buf3)
		if err != nil || string(buf3[:n3]) != string(newData) {
			t.Fatalf("Read 3 = (%q, %v), want (%q, nil)", string(buf3[:n3]), err, string(newData))
		}
		if got := srv.readPlanCalls.Load(); got != 2 {
			t.Fatalf("read-plan count = %d, want 2", got)
		}
	}

	t.Run("sse_setmeta_invalidates_inflight", func(t *testing.T) {
		runFlightCase(t, func(t *testing.T, srv *mockV2Server, rfs *FS, ino uint64, nodeID string) {
			t.Helper()
			evCh := make(chan inofs.CacheEvent, 4)
			unsub := rfs.Subscribe(func(ev inofs.CacheEvent) {
				if ev.Ino == ino {
					select {
					case evCh <- ev:
					default:
					}
				}
			})
			defer unsub()

			srv.pushSSE("file_changed", client.ChangeEvent{
				Seq:    srv.sseSeq.Add(1),
				Op:     "setmeta",
				Actor:  "other-client",
				NodeID: nodeID,
			})
			select {
			case <-evCh:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for SSE setmeta event")
			}
		})
	})

	t.Run("clearAll_fences_inflight", func(t *testing.T) {
		runFlightCase(t, func(t *testing.T, _ *mockV2Server, rfs *FS, _ uint64, _ string) {
			t.Helper()
			rfs.clearReadPlans()
		})
	})

	t.Run("invalidateOlderRevision_fences_inflight", func(t *testing.T) {
		runFlightCase(t, func(t *testing.T, _ *mockV2Server, rfs *FS, ino uint64, _ string) {
			t.Helper()
			rfs.invalidateReadPlansOlderThan(ino, 3)
		})
	})
}

type tornRemoteReadDirFS struct {
	*FS
	targetDir       atomic.Uint64
	blockRenameName string
	renameEntered   chan struct{}
	releaseRename   chan struct{}
	firstTornHit    chan struct{}
	firstTornOnce   sync.Once
	renameInFlight  atomic.Bool
}

func (f *tornRemoteReadDirFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if f.blockRenameName != "" && oldName == f.blockRenameName {
		f.renameInFlight.Store(true)
		close(f.renameEntered)
		<-f.releaseRename
		err := f.FS.Rename(ctx, oldParent, oldName, newParent, newName, flags)
		f.renameInFlight.Store(false)
		return err
	}
	return f.FS.Rename(ctx, oldParent, oldName, newParent, newName, flags)
}

func (f *tornRemoteReadDirFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if target := f.targetDir.Load(); target != 0 && ino == target && f.renameInFlight.Load() {
		f.firstTornOnce.Do(func() { close(f.firstTornHit) })
		return []inofs.DirEntry{}, nil
	}
	return f.FS.ReadDir(ctx, ino)
}

func TestRemoteRenameWithEvictedOldParentInvalidatesCacheDirParent(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)

	// Seed server state using a separate un-evicted client.
	seedFS := newTestRemoteFS(t, srv, Config{Exclusive: true})
	seedA, err := seedFS.Mkdir(ctx, inofs.RootIno, "a", 0o755)
	if err != nil {
		t.Fatalf("seed Mkdir a: %v", err)
	}
	seedB, err := seedFS.Mkdir(ctx, inofs.RootIno, "b", 0o755)
	if err != nil {
		t.Fatalf("seed Mkdir b: %v", err)
	}
	if _, err := seedFS.Mkdir(ctx, inofs.RootIno, "ev1", 0o755); err != nil {
		t.Fatalf("seed Mkdir ev1: %v", err)
	}
	seedX, err := seedFS.Mkdir(ctx, seedA.Ino, "x", 0o755)
	if err != nil {
		t.Fatalf("seed Mkdir a/x: %v", err)
	}
	_, fh, err := seedFS.Create(ctx, seedX.Ino, "payload.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("seed Create payload.txt: %v", err)
	}
	_ = fh.Release(ctx)

	aNodeID, ok := seedFS.ResolveNodeID(seedA.Ino)
	if !ok {
		t.Fatal("ResolveNodeID(a) failed")
	}
	bNodeID, ok := seedFS.ResolveNodeID(seedB.Ino)
	if !ok {
		t.Fatal("ResolveNodeID(b) failed")
	}
	xNodeID, ok := seedFS.ResolveNodeID(seedX.Ino)
	if !ok {
		t.Fatal("ResolveNodeID(x) failed")
	}

	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive: false,
		MaxNodes:  2, // force eviction of unpinned /a while pinned x remains mapped
	})

	wrapped := &tornRemoteReadDirFS{
		FS:              rfs,
		blockRenameName: "b",
		renameEntered:   make(chan struct{}),
		releaseRename:   make(chan struct{}),
		firstTornHit:    make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(wrapped.releaseRename) }) }
	t.Cleanup(release)

	cfs := cache.New(wrapped, cache.Config{
		Exclusive: false,
		Events:    rfs,
		DirTTL:    time.Hour,
		AttrTTL:   time.Hour,
		EntryTTL:  time.Hour,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// 1. Warm /a and /a/x in cache.FS (records dirParent[x] = a), then pin x.
	aAttr, err := cfs.Lookup(ctx, inofs.RootIno, "a")
	if err != nil {
		t.Fatalf("cfs.Lookup(a): %v", err)
	}
	xAttr, err := cfs.Lookup(ctx, aAttr.Ino, "x")
	if err != nil {
		t.Fatalf("cfs.Lookup(a/x): %v", err)
	}
	wrapped.targetDir.Store(xAttr.Ino)
	rfs.PinIno(xAttr.Ino)
	t.Cleanup(func() { rfs.UnpinIno(xAttr.Ino) })

	// 2. Evict unpinned /a from remote.nodes while keeping x pinned.
	if _, err := cfs.Lookup(ctx, inofs.RootIno, "b"); err != nil {
		t.Fatalf("cfs.Lookup(b): %v", err)
	}
	if _, err := cfs.Lookup(ctx, inofs.RootIno, "ev1"); err != nil {
		t.Fatalf("cfs.Lookup(ev1): %v", err)
	}
	if _, stillMapped := rfs.ResolveNodeID(aAttr.Ino); stillMapped {
		t.Fatalf("expected unpinned /a evicted from remote.nodes under MaxNodes=2")
	}

	// 3. Peer moves /a/x -> /b/x on server and delivers the real rename inode event.
	srv.mu.Lock()
	aNode := srv.nodes[aNodeID]
	bNode := srv.nodes[bNodeID]
	delete(aNode.children, "x")
	bNode.children["x"] = xNodeID
	srv.mu.Unlock()
	rfs.dispatchInodeEvent("rename", xNodeID, aNodeID, &client.FSEventMeta{
		SrcName:         "x",
		DstParentNodeID: bNodeID,
		DstName:         "x",
	})

	// 4. Local Rename(/b -> /b2) overlaps ReadDir(x) returning a torn empty snapshot.
	//    cache.FS must fence ReadDir(x) (never returning/caching torn []).
	renameDone := make(chan error, 1)
	go func() {
		renameDone <- cfs.Rename(ctx, inofs.RootIno, "b", inofs.RootIno, "b2", 0)
	}()
	<-wrapped.renameEntered

	readDone := make(chan []inofs.DirEntry, 1)
	readErr := make(chan error, 1)
	go func() {
		entries, rerr := cfs.ReadDir(ctx, xAttr.Ino)
		if rerr != nil {
			readErr <- rerr
			return
		}
		readDone <- entries
	}()

	// Wait deterministically until ReadDir hits the torn snapshot during Rename, then release Rename.
	select {
	case <-wrapped.firstTornHit:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ReadDir to hit torn snapshot during Rename")
	}
	release()
	if err := <-renameDone; err != nil {
		t.Fatalf("cfs.Rename(/b -> /b2): %v", err)
	}

	select {
	case err := <-readErr:
		t.Fatalf("cfs.ReadDir(x) failed: %v", err)
	case entries := <-readDone:
		if len(entries) != 1 || entries[0].Name != "payload.txt" {
			t.Fatalf("cfs.ReadDir(x) returned torn listing %+v, want [payload.txt]", entries)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cfs.ReadDir(x)")
	}

	// Follow-up ReadDir(x) must also return [payload.txt] (torn [] was never cached).
	after, err := cfs.ReadDir(ctx, xAttr.Ino)
	if err != nil || len(after) != 1 || after[0].Name != "payload.txt" {
		t.Fatalf("cfs.ReadDir(x) after rename = (%+v, %v), want [payload.txt]", after, err)
	}
}

func TestRemoteCacheLostReplyCreateOTruncInvalidatesReadPlanBeforeMetadataRefresh(t *testing.T) {
	runCase := func(t *testing.T, refillDuringSetAttr bool) {
		ctx := context.Background()
		srv := newMockV2Server(t)
		srv.caps.InlineThreshold = 16 * 1024
		srv.caps.MaxInlineBytes = 16 * 1024
		srv.caps.ChunkWindowSize = 64 * 1024
		srv.caps.MaxBlockSize = 16 * 1024

		rfs := newTestRemoteFS(t, srv, Config{
			Exclusive:            true,
			ReadPlanCacheEntries: 64,
		})

		diskDir := t.TempDir()
		cfs := cache.New(rfs, cache.Config{
			Exclusive:               true,
			AttrTTL:                 time.Hour,
			EntryTTL:                25 * time.Millisecond,
			DirTTL:                  time.Hour,
			DataTTL:                 time.Hour,
			BlockSize:               4096,
			MaxDataBytes:            4 * 1024 * 1024,
			DiskCacheDir:            diskDir,
			DiskCacheMaxBytes:       4 * 1024 * 1024,
			DiskCacheFreeRatio:      -1,
			ParallelReadConcurrency: 4,
			ReadaheadBlocks:         -1,
		})
		t.Cleanup(func() { _ = cfs.Stop(context.Background()) })

		const fname = "inline_lost_reply.bin"
		payload := bytes.Repeat([]byte{'A'}, 8192)
		attr, fh, err := cfs.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := fh.WriteAt(ctx, 0, payload); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := fh.Release(ctx); err != nil {
			t.Fatalf("Release seed handle: %v", err)
		}

		// Open a handle, warm cache attr + L1 + L2 AND remote inline read-plan cache.
		openHandle, err := cfs.Open(ctx, attr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = openHandle.Release(context.Background()) })

		if gotAttr, err := cfs.GetAttr(ctx, attr.Ino); err != nil || gotAttr.Size != int64(len(payload)) {
			t.Fatalf("warm GetAttr = (%+v, %v), want Size=%d", gotAttr, err, len(payload))
		}
		// Trigger a direct ReadAt through remote so rfs.readPlans caches the inline plan,
		// then warm cache L1 + L2 via openHandle.ReadAt.
		warmBuf := make([]byte, len(payload))
		if n, err := rfs.ReadAt(ctx, attr.Ino, 0, warmBuf); err != nil || n != len(payload) || !bytes.Equal(warmBuf, payload) {
			t.Fatalf("warm rfs.ReadAt = (%d, %v)", n, err)
		}
		if plan, ok := rfs.readPlans.get(attr.Ino, 0); !ok || !plan.hasInline || plan.fileSize != int64(len(payload)) {
			t.Fatalf("expected warm inline read plan in rfs.readPlans, ok=%v plan=%+v", ok, plan)
		}
		if n, err := openHandle.ReadAt(ctx, 0, warmBuf); err != nil || n != len(payload) || !bytes.Equal(warmBuf, payload) {
			t.Fatalf("warm openHandle.ReadAt = (%d, %v)", n, err)
		}

		// Let EntryTTL expire so Create(O_TRUNC) runs with a cold dentry (existingIno == 0)
		// while AttrTTL, DataTTL, L2, and rfs.readPlans remain warm.
		time.Sleep(50 * time.Millisecond)

		// Simulate server committing SetAttr(size=0) inside Create(O_TRUNC) and then
		// losing the reply (HTTP 502 without returning the updated Attr).
		var setAttrTruncCommitted atomic.Bool
		var refilledInFlight atomic.Bool
		srv.hookMu.Lock()
		if refillDuringSetAttr {
			srv.onSetAttr = func(req client.V2MetaSetAttrRequest) {
				if req.Size != nil && *req.Size == 0 {
					// Repopulate the old inline read plan AFTER pre-RPC invalidation
					// and BEFORE the server applies the truncate, isolating the
					// post-error invalidation path in remote.SetAttr.
					refillBuf := make([]byte, len(payload))
					if n, rerr := rfs.ReadAt(ctx, attr.Ino, 0, refillBuf); rerr != nil || n != len(payload) {
						t.Errorf("in-flight refill rfs.ReadAt = (%d, %v)", n, rerr)
						return
					}
					if plan, ok := rfs.readPlans.get(attr.Ino, 0); !ok || !plan.hasInline || plan.fileSize != int64(len(payload)) {
						t.Errorf("expected refilled inline read plan during SetAttr, ok=%v plan=%+v", ok, plan)
						return
					}
					refilledInFlight.Store(true)
				}
			}
		}
		srv.afterSetAttr = func(w http.ResponseWriter, req client.V2MetaSetAttrRequest) bool {
			if req.Size != nil && *req.Size == 0 {
				setAttrTruncCommitted.Store(true)
				writeV2Err(w, http.StatusBadGateway, "BAD_GATEWAY", 5, "simulated lost reply after truncate")
				return true
			}
			return false
		}
		srv.hookMu.Unlock()

		if _, _, err := cfs.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC)); err == nil {
			t.Fatal("expected Create(O_TRUNC) to fail with simulated lost-reply error")
		}
		if !setAttrTruncCommitted.Load() {
			t.Fatal("expected server to commit SetAttr(size=0) inside Create(O_TRUNC)")
		}
		if refillDuringSetAttr && !refilledInFlight.Load() {
			t.Fatal("expected onSetAttr hook to refill inline read plan before truncate")
		}
		if _, ok := rfs.readPlans.get(attr.Ino, 0); ok {
			t.Fatal("expected remote read plan invalidated after ambiguous truncating SetAttr error")
		}

		// Immediately read via openHandle BEFORE any GetAttr or metadata refresh:
		// must hit backend and observe EOF (0 bytes), never stale cached inline bytes.
		readBuf := make([]byte, len(payload))
		n, err := openHandle.ReadAt(ctx, 0, readBuf)
		if err != nil || n != 0 {
			t.Fatalf("openHandle.ReadAt before metadata refresh = (%d, %v), want (0, nil)", n, err)
		}

		// Subsequent GetAttr must also observe Size=0.
		postAttr, err := cfs.GetAttr(ctx, attr.Ino)
		if err != nil || postAttr.Size != 0 {
			t.Fatalf("post-lost-reply GetAttr = (%+v, %v), want Size=0", postAttr, err)
		}
	}

	t.Run("warm_plan_before_rpc", func(t *testing.T) { runCase(t, false) })
	t.Run("refilled_plan_during_inflight_setattr", func(t *testing.T) { runCase(t, true) })
}

func TestPublishedRejectsCursorCyclesBeforeIntern(t *testing.T) {
	for _, mode := range []string{"repeat", "cycle", "empty"} {
		t.Run(mode, func(t *testing.T) {
			s := newPublishedProbeServer(t)
			var hits atomic.Int32
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/v2/meta/readdir" {
					return false
				}
				var req client.V2MetaReadDirRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					return false
				}
				s.assertView(req.View)
				next := map[string]string{"": "A", "A": "B", "B": "A"}[req.Cursor]
				n := hits.Add(1)
				if mode == "empty" || n > 3 {
					s.writeReply(w, okPublishedReply(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{}}))
					return true
				}
				if mode == "repeat" {
					next = req.Cursor
				}
				a := publishedTestAttr("x", client.V2MetaKindFile, 2, 4, 0644)
				s.writeReply(w, okPublishedReply(client.V2MetaReadDirResponse{NextCursor: next, Entries: []client.V2MetaDirEntry{{Name: fmt.Sprintf("x-%d", n), NodeID: "x", Kind: a.Kind, Attr: &a}}}))
				return true
			})
			fs := s.startVerified(t, nil)
			var err error
			if mode == "repeat" {
				_, err = fs.ReadDirPage(t.Context(), 1, "A", 128)
			} else {
				var entries []inofs.DirEntry
				entries, err = fs.ReadDir(t.Context(), 1)
				if len(entries) != 0 {
					t.Errorf("published %d entries", len(entries))
				}
			}
			if mode == "empty" {
				if err != nil || hits.Load() != 1 {
					t.Fatalf("empty directory: %v hits=%d", err, hits.Load())
				}
				return
			}
			var pe *client.PublishedError
			if !errors.As(err, &pe) || pe.Kind != client.PublishedErrorProtocol || !errors.Is(err, ErrPublishedCursor) {
				t.Errorf("expected protocol error, got %v", err)
			}
			if _, ok := fs.nodes.inoOf("x"); ok {
				t.Error("rejected directory polluted node table")
			}
			if hits.Load() > 3 {
				t.Error("retried cursor cycle")
			}
		})
	}
}

func TestPublishedNameOnlyDoesNotSupplyAttributes(t *testing.T) {
	s := newPublishedProbeServer(t)
	fs := s.startVerified(t, nil)
	initial := fs.nodes.intern(publishedTestAttr("x", client.V2MetaKindFile, 7, 100, 0644), 1)
	s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/v2/meta/readdir" {
			return false
		}
		s.writeReply(w, okPublishedReply(client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{{Name: "x", NodeID: "x", Kind: client.V2MetaKindFile}}}))
		return true
	})
	p, err := fs.ReadDirPage(t.Context(), 1, "", 128)
	if err != nil || len(p.Entries) != 1 || p.Entries[0].Ino != initial.Ino || p.Entries[0].Attr != nil {
		t.Errorf("old permissions reused as directory evidence: %+v %v", p, err)
	}
	if got, ok := fs.nodes.attrOf(initial.Ino); !ok || got != initial {
		t.Fatalf("lost node revision %+v", got)
	}
}

func TestPublishedInvalidDirectoryEntryBeforeIntern(t *testing.T) {
	for _, invalid := range []string{"name", "kind", "empty-continuation", "duplicate"} {
		t.Run(invalid, func(t *testing.T) {
			s := newPublishedProbeServer(t)
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/v2/meta/readdir" {
					return false
				}
				a := publishedTestAttr("x", client.V2MetaKindFile, 1, 3, 0644)
				e := client.V2MetaDirEntry{NodeID: "x", Name: "x", Kind: a.Kind, Attr: &a}
				p := client.V2MetaReadDirResponse{Entries: []client.V2MetaDirEntry{e}}
				switch invalid {
				case "name":
					p.Entries[0].Name = "a/b"
				case "kind":
					p.Entries[0].Kind = client.V2MetaKindDir
				case "empty-continuation":
					p.Entries = []client.V2MetaDirEntry{}
					p.NextCursor = "more"
				case "duplicate":
					p.Entries = append(p.Entries, e)
				}
				s.writeReply(w, okPublishedReply(p))
				return true
			})
			fs := s.startVerified(t, nil)
			if _, err := fs.ReadDirPage(t.Context(), 1, "", 2); !errors.Is(err, ErrPublishedDirEntry) {
				t.Fatal(err)
			}
			if _, ok := fs.nodes.inoOf("x"); ok {
				t.Fatal("admitted invalid entry")
			}
		})
	}
}
