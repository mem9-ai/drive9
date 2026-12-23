package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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
	f1ID, _ := rfs.NodeIDForIno(f1.Ino)
	f2ID, _ := rfs.NodeIDForIno(f2.Ino)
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

	// 4. SSE EventAttrChanged invalidates f2.
	callsBefore = srv.readPlanCalls.Load()
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          2,
		Op:           "setattr",
		Actor:        "other",
		NodeID:       f2ID,
		ParentNodeID: "root",
	})
	waitEvent(inofs.EventAttrChanged, f2.Ino)
	if _, err := rfs.ReadAt(ctx, f2.Ino, 0, buf[:16]); err != nil {
		t.Fatalf("ReadAt f2 after SSE setattr: %v", err)
	}
	if srv.readPlanCalls.Load() != callsBefore+1 {
		t.Fatalf("expected f2 read-plan re-fetch after SSE setattr")
	}

	// 5. SSE EventInodeRemoved (unlink) invalidates f1.
	callsBefore = srv.readPlanCalls.Load()
	srv.pushSSE("file_changed", client.ChangeEvent{
		Seq:          3,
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

	// 6. SSE EventResetAll clears entire read-plan cache.
	if rfs.readPlans.len() == 0 {
		t.Fatal("expected non-empty readPlanCache before reset")
	}
	srv.pushSSE("reset", client.ResetEvent{Seq: 4, Reason: "retention_gap"})
	waitEvent(inofs.EventResetAll, 0)
	if got := rfs.readPlans.len(); got != 0 {
		t.Fatalf("after SSE reset, readPlanCache len = %d, want 0", got)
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
	if _, err := rfs.Lseek(ctx, 999999, 0, inofs.SeekData); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("missing ino: got %v, want ErrNotFound", err)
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
	if _, err := rfs.ReadDirPage(ctx, 999999, "", 2); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("missing dir: got %v, want ErrNotFound", err)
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
	if _, err := rfs.CopyFileRange(ctx, 999999, 0, inofs.RootIno, 0, 10); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("missing src CopyFileRange = %v, want ErrNotFound", err)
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
