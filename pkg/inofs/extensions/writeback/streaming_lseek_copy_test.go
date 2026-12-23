package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Test Doubles for Streaming, Sparse Lseek, and CopyFileRange */

type recordedWriteSegCall struct {
	ino          uint64
	totalBytes   int64
	expectedSize *int64
	segments     []inofs.WriteSegment
}

type streamSpyFS struct {
	*spyFS

	hookMu       sync.Mutex
	onWriteSegs  func(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) error
	calls        []recordedWriteSegCall
	copyCalls    atomic.Int64
	lseekCalls   atomic.Int64
	sparseRanges map[uint64][]byteRange
}

var (
	_ inofs.LseekFS     = (*streamSpyFS)(nil)
	_ inofs.CopyRangeFS = (*streamSpyFS)(nil)
)

func newStreamSpyFS() *streamSpyFS {
	return &streamSpyFS{
		spyFS:        newSpyFS(),
		sparseRanges: make(map[uint64][]byteRange),
	}
}

func (s *streamSpyFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	s.hookMu.Lock()
	hook := s.onWriteSegs
	s.hookMu.Unlock()
	if hook != nil {
		if err := hook(ctx, ino, segments, expectedSize); err != nil {
			return inofs.Attr{}, err
		}
	}

	var total int64
	copiedSegs := make([]inofs.WriteSegment, len(segments))
	for i, seg := range segments {
		total += int64(len(seg.Data))
		copiedSegs[i] = inofs.WriteSegment{Offset: seg.Offset, Data: append([]byte(nil), seg.Data...)}
	}
	var expCopy *int64
	if expectedSize != nil {
		v := *expectedSize
		expCopy = &v
	}
	s.hookMu.Lock()
	s.calls = append(s.calls, recordedWriteSegCall{
		ino:          ino,
		totalBytes:   total,
		expectedSize: expCopy,
		segments:     copiedSegs,
	})
	s.hookMu.Unlock()

	return s.spyFS.WriteSegments(ctx, ino, segments, expectedSize)
}

func (s *streamSpyFS) recordedCalls() []recordedWriteSegCall {
	s.hookMu.Lock()
	defer s.hookMu.Unlock()
	out := make([]recordedWriteSegCall, len(s.calls))
	copy(out, s.calls)
	return out
}

func (s *streamSpyFS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	s.copyCalls.Add(1)
	return s.mem.CopyFileRange(ctx, srcIno, srcOff, dstIno, dstOff, length)
}

func (s *streamSpyFS) setRemoteSparseExtents(ino uint64, ranges []byteRange) {
	s.hookMu.Lock()
	s.sparseRanges[ino] = append([]byteRange(nil), ranges...)
	s.hookMu.Unlock()
}

func (s *streamSpyFS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	s.lseekCalls.Add(1)
	if offset < 0 || (whence != inofs.SeekData && whence != inofs.SeekHole) {
		return 0, inofs.ErrInvalid
	}
	s.hookMu.Lock()
	ranges, hasCustom := s.sparseRanges[ino]
	s.hookMu.Unlock()
	if !hasCustom {
		return s.mem.Lseek(ctx, ino, offset, whence)
	}
	attr, err := s.mem.GetAttr(ctx, ino)
	if err != nil {
		return 0, err
	}
	if attr.Kind == inofs.KindDir {
		return 0, inofs.ErrIsDir
	}
	if offset >= attr.Size {
		return 0, inofs.ErrNXIO
	}
	if whence == inofs.SeekData {
		if off, ok := nextDataInRanges(ranges, offset, attr.Size); ok {
			return off, nil
		}
		return 0, inofs.ErrNXIO
	}
	if end, covered := rangeCovering(ranges, offset); covered {
		return min(end, attr.Size), nil
	}
	return offset, nil
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", msg)
}

/* Adaptive 4 MiB Streaming Background Uploader Tests */

func TestStreamingLargeSequentialUploadBeforeClose(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name     string
		policy   Policy
		debounce time.Duration
	}{
		{name: "CloseSync", policy: PolicyCloseSync, debounce: 0},
		{name: "WriteBackBypassDebounce", policy: PolicyWriteBack, debounce: time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := newStreamSpyFS()
			wb, err := New(spy, Config{
				Policy:              tc.policy,
				FlushInterval:       time.Hour,
				FlushDebounce:       tc.debounce,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("start: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			// 1. Small file (< 4 MiB) must NOT trigger streaming.
			smallAttr, smallF, err := wb.Create(ctx, inofs.RootIno, "small.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create small: %v", err)
			}
			smallPayload := make([]byte, 1024*1024)
			fillPattern(smallPayload, 10)
			if _, err := smallF.WriteAt(ctx, 0, smallPayload); err != nil {
				t.Fatalf("write small: %v", err)
			}
			time.Sleep(30 * time.Millisecond)
			if flushes, nbytes := wb.StreamingStats(); flushes != 0 || nbytes != 0 {
				t.Fatalf("small file triggered streaming: flushes=%d bytes=%d", flushes, nbytes)
			}
			if len(spy.recordedCalls()) != 0 {
				t.Fatalf("small file flushed prematurely: calls=%d", len(spy.recordedCalls()))
			}
			if err := smallF.Fsync(ctx, true); err != nil {
				t.Fatalf("fsync small: %v", err)
			}
			_ = smallF.Release(ctx)
			realSmallIno := resolveBackendIno(wb, smallAttr.Ino)
			rawSmall, _ := spy.mem.BatchRead(ctx, []uint64{realSmallIno})
			if !bytes.Equal(rawSmall[realSmallIno], smallPayload) {
				t.Fatalf("small file mismatch")
			}

			// 2. Large file (16 MiB + 128 KiB) must stream all 16 MiB BEFORE Close/Fsync!
			attr, f, err := wb.Create(ctx, inofs.RootIno, "large.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create large: %v", err)
			}
			const (
				streamedTarget = 16 * 1024 * 1024
				tailBytes      = 128 * 1024
				totalSize      = streamedTarget + tailBytes
				writeStep      = 256 * 1024
			)
			expected := make([]byte, totalSize)
			fillPattern(expected, 42)
			for off := 0; off < totalSize; off += writeStep {
				end := min(off+writeStep, totalSize)
				if _, err := f.WriteAt(ctx, int64(off), expected[off:end]); err != nil {
					t.Fatalf("write at %d: %v", off, err)
				}
			}

			// Wait for all 4 x 4 MiB aligned chunks to finish streaming BEFORE Close/Flush/Fsync.
			waitUntil(t, 5*time.Second, func() bool {
				_, sb := wb.StreamingStats()
				return sb == streamedTarget
			}, "16 MiB streamed before Close/Fsync")

			flushes, streamedBytes := wb.StreamingStats()
			if flushes == 0 || streamedBytes != streamedTarget {
				t.Fatalf("unexpected StreamingStats before close: flushes=%d bytes=%d", flushes, streamedBytes)
			}

			// Confirm streaming calls passed expectedSize == nil.
			realLargeIno := resolveBackendIno(wb, attr.Ino)
			preCloseCalls := spy.recordedCalls()
			for _, c := range preCloseCalls {
				if c.ino == realLargeIno && c.expectedSize != nil {
					t.Fatalf("streaming WriteSegments passed non-nil expectedSize=%d", *c.expectedSize)
				}
			}

			// ReadAt before Close sees streamed prefix (remote) + buffered tail (RAM) seamlessly!
			readBack := make([]byte, totalSize)
			if n, err := f.ReadAt(ctx, 0, readBack); err != nil || n != totalSize || !bytes.Equal(readBack, expected) {
				t.Fatalf("pre-close ReadAt mismatch: n=%d err=%v", n, err)
			}

			// Close / Fsync must ONLY upload the 128 KiB trailing remainder!
			callsBeforeClose := len(spy.recordedCalls())
			if tc.policy == PolicyCloseSync {
				if err := f.Flush(ctx); err != nil {
					t.Fatalf("flush: %v", err)
				}
			} else {
				if err := f.Fsync(ctx, true); err != nil {
					t.Fatalf("fsync: %v", err)
				}
			}
			_ = f.Release(ctx)

			postCloseCalls := spy.recordedCalls()[callsBeforeClose:]
			var closeBytes int64
			for _, c := range postCloseCalls {
				if c.ino == realLargeIno {
					closeBytes += c.totalBytes
				}
			}
			if closeBytes != tailBytes {
				t.Fatalf("Close/Fsync uploaded %d bytes, want only trailing %d bytes", closeBytes, tailBytes)
			}

			rawLarge, _ := spy.mem.BatchRead(ctx, []uint64{realLargeIno})
			if !bytes.Equal(rawLarge[realLargeIno], expected) {
				t.Fatalf("remote large file mismatch: got len=%d want len=%d", len(rawLarge[realLargeIno]), len(expected))
			}
		})
	}
}

func TestStreamingDisabledWhenNegativeConfig(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()
	wb, err := New(spy, Config{
		Policy:              PolicyCloseSync,
		StreamingChunkBytes: -1,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	attr, f, err := wb.Create(ctx, inofs.RootIno, "disabled.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	payload := make([]byte, 8*1024*1024)
	fillPattern(payload, 9)
	if _, err := f.WriteAt(ctx, 0, payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if flushes, nbytes := wb.StreamingStats(); flushes != 0 || nbytes != 0 {
		t.Fatalf("expected streaming disabled, got flushes=%d bytes=%d", flushes, nbytes)
	}
	if len(spy.recordedCalls()) != 0 {
		t.Fatalf("expected 0 WriteSegments before Flush when streaming disabled, got %d", len(spy.recordedCalls()))
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)
	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], payload) {
		t.Fatalf("payload mismatch")
	}
}

func TestStreamingForegroundWriteAtDoesNotBlockWhileUploadStalled(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce sync.Once
	spy.onWriteSegs = func(ctx context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) error {
		blocked := false
		firstOnce.Do(func() {
			blocked = true
			close(firstEntered)
		})
		if blocked {
			select {
			case <-releaseFirst:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}

	wb, err := New(spy, Config{
		Policy:              PolicyCloseSync,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-releaseFirst:
		default:
			close(releaseFirst)
		}
		_ = wb.Stop(ctx)
	})

	attr, f, err := wb.Create(ctx, inofs.RootIno, "nonblock.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	const (
		chunk = 4 * 1024 * 1024
		tail  = 64 * 1024
		total = 3*chunk + tail
	)
	expected := make([]byte, total)
	fillPattern(expected, 123)

	// Write first 4 MiB and wait until streaming upload stalls inside WriteSegments.
	for off := 0; off < chunk; off += 256 * 1024 {
		if _, err := f.WriteAt(ctx, int64(off), expected[off:off+256*1024]); err != nil {
			t.Fatalf("write chunk 0 at %d: %v", off, err)
		}
	}
	select {
	case <-firstEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for first streaming chunk to enter WriteSegments")
	}

	// While chunk 0 upload is STALLED, write another 8 MiB + 64 KiB in foreground.
	writeDone := make(chan error, 1)
	go func() {
		for off := chunk; off < total; off += 256 * 1024 {
			end := min(off+256*1024, total)
			if _, werr := f.WriteAt(ctx, int64(off), expected[off:end]); werr != nil {
				writeDone <- werr
				return
			}
		}
		writeDone <- nil
	}()
	select {
	case werr := <-writeDone:
		if werr != nil {
			t.Fatalf("foreground WriteAt failed during stalled upload: %v", werr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("foreground WriteAt blocked while chunk 0 upload was stalled")
	}

	// ReadAt and Lseek across both inFlight chunk 0 and buffered chunks 1..2+tail must not block!
	got := make([]byte, total)
	if n, err := f.ReadAt(ctx, 0, got); err != nil || n != total || !bytes.Equal(got, expected) {
		t.Fatalf("ReadAt while stalled mismatch: n=%d err=%v", n, err)
	}
	if off, err := wb.Lseek(ctx, attr.Ino, 0, inofs.SeekData); err != nil || off != 0 {
		t.Fatalf("Lseek(SEEK_DATA) while stalled: off=%d err=%v", off, err)
	}
	if off, err := wb.Lseek(ctx, attr.Ino, 0, inofs.SeekHole); err != nil || off != total {
		t.Fatalf("Lseek(SEEK_HOLE) while stalled: off=%d err=%v, want %d", off, err, total)
	}

	// Unblock chunk 0; chunks 0, 1, 2 (12 MiB) all stream to completion.
	close(releaseFirst)
	waitUntil(t, 5*time.Second, func() bool {
		_, sb := wb.StreamingStats()
		return sb == 3*chunk
	}, "all 12 MiB streamed after unblock")

	callsBeforeFlush := len(spy.recordedCalls())
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)

	var flushBytes int64
	for _, c := range spy.recordedCalls()[callsBeforeFlush:] {
		if c.ino == attr.Ino {
			flushBytes += c.totalBytes
		}
	}
	if flushBytes != tail {
		t.Fatalf("final Flush uploaded %d bytes, want trailing %d bytes", flushBytes, tail)
	}

	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], expected) {
		t.Fatalf("remote content mismatch after stalled streaming")
	}
}

func TestStreamingTempInodeMaterializesAndStreamsAutomatically(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()
	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	attr, f, err := wb.Create(ctx, inofs.RootIno, "temp-large.bin", 0o640, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if !IsTempIno(attr.Ino) {
		t.Fatalf("expected temp inode, got %d", attr.Ino)
	}

	const (
		total = 8*1024*1024 + 32*1024
		step  = 256 * 1024
	)
	expected := make([]byte, total)
	fillPattern(expected, 777)

	// First 2 MiB stays unmaterialized.
	for off := 0; off < 2*1024*1024; off += step {
		if _, err := f.WriteAt(ctx, int64(off), expected[off:off+step]); err != nil {
			t.Fatalf("write at %d: %v", off, err)
		}
	}
	time.Sleep(30 * time.Millisecond)
	if spy.batchCreates.Load() != 0 {
		t.Fatalf("temp inode materialized prematurely at 2 MiB: batchCreates=%d", spy.batchCreates.Load())
	}

	// Write remaining 6 MiB + 32 KiB; must auto-materialize and stream 8 MiB!
	for off := 2 * 1024 * 1024; off < total; off += step {
		end := min(off+step, total)
		if _, err := f.WriteAt(ctx, int64(off), expected[off:end]); err != nil {
			t.Fatalf("write at %d: %v", off, err)
		}
	}

	waitUntil(t, 5*time.Second, func() bool {
		_, sb := wb.StreamingStats()
		return sb == 8*1024*1024
	}, "temp inode auto-materialized and streamed 8 MiB")

	if spy.batchCreates.Load() != 1 {
		t.Fatalf("expected 1 BatchCreate materialization, got %d", spy.batchCreates.Load())
	}

	// Original tempIno remains stable for GetAttr and ReadAt.
	curAttr, err := wb.GetAttr(ctx, attr.Ino)
	if err != nil || curAttr.Ino != attr.Ino || curAttr.Size != total || curAttr.Mode != 0o640 {
		t.Fatalf("GetAttr via tempIno = %+v err=%v", curAttr, err)
	}
	got := make([]byte, total)
	if n, err := wb.ReadAt(ctx, attr.Ino, 0, got); err != nil || n != total || !bytes.Equal(got, expected) {
		t.Fatalf("ReadAt via tempIno mismatch: n=%d err=%v", n, err)
	}

	callsBeforeDrain := len(spy.recordedCalls())
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	_ = f.Release(ctx)

	var drainBytes int64
	for _, c := range spy.recordedCalls()[callsBeforeDrain:] {
		drainBytes += c.totalBytes
	}
	if drainBytes != 32*1024 {
		t.Fatalf("Drain uploaded %d bytes, want trailing 32 KiB", drainBytes)
	}

	looked, err := spy.mem.Lookup(ctx, inofs.RootIno, "temp-large.bin")
	if err != nil {
		t.Fatalf("mem lookup: %v", err)
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{looked.Ino})
	if !bytes.Equal(raw[looked.Ino], expected) {
		t.Fatalf("remote content mismatch for temp-inode streamed file")
	}
}

func TestStreamingErrorRestoresUnderNewerForegroundWrites(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()

	entered := make(chan struct{})
	failNow := make(chan struct{})
	var attempt atomic.Int32
	spy.onWriteSegs = func(ctx context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) error {
		if attempt.Add(1) == 1 {
			close(entered)
			select {
			case <-failNow:
			case <-ctx.Done():
				return ctx.Err()
			}
			return errors.New("simulated s3 503")
		}
		return nil
	}

	wb, err := New(spy, Config{
		Policy:              PolicyCloseSync,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-failNow:
		default:
			close(failNow)
		}
		_ = wb.Stop(ctx)
	})

	attr, f, err := wb.Create(ctx, inofs.RootIno, "retry.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	const chunk = 4 * 1024 * 1024
	orig := make([]byte, chunk)
	fillPattern(orig, 1)
	if _, err := f.WriteAt(ctx, 0, orig); err != nil {
		t.Fatalf("write orig: %v", err)
	}

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for streaming upload attempt 1")
	}

	// Overwrite [1 MiB, 2 MiB) in foreground while attempt 1 is in flight!
	patch := bytes.Repeat([]byte("P"), 1024*1024)
	if _, err := f.WriteAt(ctx, 1024*1024, patch); err != nil {
		t.Fatalf("foreground overwrite during upload: %v", err)
	}

	// Trigger failure on attempt 1 so RestoreUnder rolls back orig UNDER patch.
	close(failNow)

	expected := append([]byte(nil), orig...)
	copy(expected[1024*1024:2*1024*1024], patch)

	// Wait for backoff retry to succeed automatically (streamMinBackoff = 100ms).
	waitUntil(t, 5*time.Second, func() bool {
		_, sb := wb.StreamingStats()
		return sb == chunk
	}, "backoff streaming retry succeeded")

	if wb.QueueStats().FailedOps < 1 {
		t.Fatalf("expected FailedOps >= 1 after injected error, got %+v", wb.QueueStats())
	}

	got := make([]byte, chunk)
	if n, err := f.ReadAt(ctx, 0, got); err != nil || n != chunk || !bytes.Equal(got, expected) {
		t.Fatalf("ReadAt after rollback + retry mismatch: n=%d err=%v", n, err)
	}

	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], expected) {
		t.Fatalf("remote content lost newer foreground write after streaming rollback")
	}
	_ = f.Release(ctx)
}

func TestStreamingTruncateFloorOrdering(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()

	// Seed an existing 12 MiB file full of 'O' directly on MemFS.
	attr, seedF, err := spy.mem.Create(ctx, inofs.RootIno, "trunc-stream.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := seedF.WriteAt(ctx, 0, bytes.Repeat([]byte("O"), 12*1024*1024)); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	_ = seedF.Release(ctx)

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// Buffer a truncate to 0, then write [4 MiB, 8 MiB) (leaving [0, 4 MiB) a hole).
	zero := int64(0)
	if _, err := wb.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &zero}); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	newBlock := bytes.Repeat([]byte("N"), 4*1024*1024)
	if _, err := wb.WriteAt(ctx, attr.Ino, 4*1024*1024, newBlock); err != nil {
		t.Fatalf("write [4M,8M): %v", err)
	}

	waitUntil(t, 5*time.Second, func() bool {
		_, sb := wb.StreamingStats()
		return sb == 4*1024*1024
	}, "streaming applied truncate floor and uploaded [4M,8M)")

	// Remote must already have size 8 MiB with zeros in [0, 4 MiB) — no old 'O' bytes!
	remoteAttr, err := spy.mem.GetAttr(ctx, attr.Ino)
	if err != nil || remoteAttr.Size != 8*1024*1024 {
		t.Fatalf("remote attr = %+v err=%v, want size 8 MiB", remoteAttr, err)
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino][:4*1024*1024], make([]byte, 4*1024*1024)) {
		t.Fatalf("old pre-truncate bytes leaked in [0, 4 MiB)")
	}
	if !bytes.Equal(raw[attr.Ino][4*1024*1024:], newBlock) {
		t.Fatalf("streamed [4 MiB, 8 MiB) content mismatch")
	}
}

/* Spill-File Split Refcounting and Buffer Pool Tests */

func TestSpillSplitRefcountingRace(t *testing.T) {
	store, err := openSpillStore(t.TempDir(), 64*1024*1024, 0, nil)
	if err != nil {
		t.Fatalf("openSpillStore: %v", err)
	}

	const (
		chunkSize = 4 * 1024 * 1024
		startOff  = 1 * 1024 * 1024
		spanLen   = 8 * 1024 * 1024 // [1 MiB, 9 MiB) -> left [1,4), mid [4,8), right [8,9)
	)
	payload := make([]byte, spanLen)
	fillPattern(payload, 31415)

	sf, err := store.createFile(42)
	if err != nil {
		t.Fatalf("createFile: %v", err)
	}
	fileOff, err := sf.append(payload)
	if err != nil {
		t.Fatalf("append: %v", err)
	}

	var src, dst DirtyIntervals
	src.InsertSpilled(startOff, spanLen, sf, fileOff)
	// Release creator's local handle; src holds the sole reference (refs == 1).
	sf.release()

	if !src.HasFullAlignedChunk(chunkSize) {
		t.Fatalf("expected HasFullAlignedChunk true for [1 MiB, 9 MiB)")
	}

	moved := src.MoveAlignedChunksTo(&dst, chunkSize, 16*1024*1024)
	if moved != chunkSize {
		t.Fatalf("moved = %d, want %d", moved, chunkSize)
	}
	if dst.SpilledBytes() != chunkSize || dst.DirtyBytes() != chunkSize {
		t.Fatalf("dst accounting: spilled=%d dirty=%d", dst.SpilledBytes(), dst.DirtyBytes())
	}
	if src.SpilledBytes() != spanLen-chunkSize || src.DirtyBytes() != spanLen-chunkSize {
		t.Fatalf("src accounting: spilled=%d dirty=%d", src.SpilledBytes(), src.DirtyBytes())
	}
	if got := sf.refs.Load(); got != 3 {
		t.Fatalf("expected sf.refs == 3 (left + mid + right), got %d", got)
	}

	// Read middle, left, and right concurrently under -race while releasing middle!
	var wg sync.WaitGroup
	midRefs := dst.snapshotSpanRefs()
	dst.Clear() // drops dst's ref; midRefs + left + right still keep sf alive!

	wg.Add(2)
	go func() {
		defer wg.Done()
		defer releaseSpanRefs(midRefs)
		var collected []byte
		if err := streamSpanRefBatches(midRefs, chunkSize, func(segs []inofs.WriteSegment, _ bool) error {
			for _, seg := range segs {
				if seg.Offset != 4*1024*1024 {
					t.Errorf("mid offset = %d, want 4 MiB", seg.Offset)
				}
				collected = append(collected, seg.Data...)
			}
			return nil
		}); err != nil {
			t.Errorf("stream mid: %v", err)
			return
		}
		if !bytes.Equal(collected, payload[3*1024*1024:7*1024*1024]) {
			t.Errorf("mid payload mismatch")
		}
	}()
	go func() {
		defer wg.Done()
		remRefs := src.snapshotSpanRefs()
		defer releaseSpanRefs(remRefs)
		leftWant := payload[:3*1024*1024]
		rightWant := payload[7*1024*1024:]
		if err := streamSpanRefBatches(remRefs, chunkSize, func(segs []inofs.WriteSegment, _ bool) error {
			for _, seg := range segs {
				switch seg.Offset {
				case 1 * 1024 * 1024:
					if !bytes.Equal(seg.Data, leftWant) {
						t.Errorf("left payload mismatch")
					}
				case 8 * 1024 * 1024:
					if !bytes.Equal(seg.Data, rightWant) {
						t.Errorf("right payload mismatch")
					}
				default:
					t.Errorf("unexpected remaining offset %d", seg.Offset)
				}
			}
			return nil
		}); err != nil {
			t.Errorf("stream remaining: %v", err)
		}
	}()
	wg.Wait()

	// Spill file must still exist because src still holds left + right (refs == 2).
	if store.UsedBytes() != spanLen {
		t.Fatalf("UsedBytes while left/right live = %d, want %d", store.UsedBytes(), spanLen)
	}

	// Clearing src must release the last two refs and unlink the spill file.
	src.Clear()
	if store.UsedBytes() != 0 {
		t.Fatalf("UsedBytes after clearing all refs = %d, want 0", store.UsedBytes())
	}
}

func TestStreamingSpilledTightBudgetQuotaReclaimed(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()
	cacheDir := t.TempDir()
	// 2 MiB RAM budget, 16 MiB writecache cap, writing a 24 MiB file (> writecache cap!).
	// Streaming MUST continuously free completed spill files so the 24 MiB write never hits ENOSPC!
	budget := membudget.New(2*1024*1024, membudget.ModeEnforce, nil)

	wb, err := New(spy, Config{
		Policy:              PolicyCloseSync,
		CacheDir:            cacheDir,
		WriteCacheSizeMB:    16,
		WriteCacheFreeRatio: -1,
		SpillThresholdBytes: 2 * 1024 * 1024,
		Budget:              budget,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	attr, f, err := wb.Create(ctx, inofs.RootIno, "big-spilled.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	const (
		total = 20*1024*1024 + 64*1024
		step  = 256 * 1024
	)
	expected := make([]byte, total)
	fillPattern(expected, 808)

	for off := 0; off < total; off += step {
		end := min(off+step, total)
		if _, err := f.WriteAt(ctx, int64(off), expected[off:end]); err != nil {
			t.Fatalf("write at %d: %v", off, err)
		}
		// Give streaming goroutine a brief breather every 4 MiB boundary to reclaim spill quota.
		if end%(4*1024*1024) == 0 {
			target := int64(end)
			waitUntil(t, 5*time.Second, func() bool {
				_, sb := wb.StreamingStats()
				return sb >= target
			}, "streaming chunk reclaimed spill quota")
		}
	}

	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)

	if wb.SpilledBytes() != 0 {
		t.Fatalf("SpilledBytes after flush = %d, want 0", wb.SpilledBytes())
	}
	if used := budget.UsedBy(membudget.ClassWriteBuffer); used != 0 {
		t.Fatalf("budget after flush = %d, want 0", used)
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], expected) {
		t.Fatalf("remote 20 MiB spilled content mismatch")
	}
}

func TestBufPoolGradedClassesAndReuse(t *testing.T) {
	pool := newGradedBufPool()
	for _, want := range []struct {
		req   int
		class int
	}{
		{req: 1, class: 0},
		{req: 4 * 1024, class: 0},
		{req: 4*1024 + 1, class: 1},
		{req: 64 * 1024, class: 2},
		{req: 256 * 1024, class: 3},
		{req: 1024 * 1024, class: 4},
		{req: 4 * 1024 * 1024, class: 5},
		{req: 5 * 1024 * 1024, class: -1},
	} {
		pb, buf := pool.get(want.req)
		if len(buf) != want.req {
			t.Fatalf("get(%d): len=%d", want.req, len(buf))
		}
		if pb.class != want.class {
			t.Fatalf("get(%d): class=%d want=%d", want.req, pb.class, want.class)
		}
		pool.put(pb)
	}
}

/* Lseek (SEEK_DATA / SEEK_HOLE) Tests */

func TestLseekDirtyBuffersTruncateAndSparseRemote(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()

	// Seed a sparse remote file: size 16384, data at [0, 4096) and [8192, 12288).
	attr, seedF, err := spy.mem.Create(ctx, inofs.RootIno, "sparse.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := seedF.WriteAt(ctx, 0, bytes.Repeat([]byte("A"), 4096)); err != nil {
		t.Fatalf("seed write 1: %v", err)
	}
	if _, err := seedF.WriteAt(ctx, 8192, bytes.Repeat([]byte("B"), 4096)); err != nil {
		t.Fatalf("seed write 2: %v", err)
	}
	size16k := int64(16384)
	if _, err := spy.mem.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &size16k}); err != nil {
		t.Fatalf("seed resize: %v", err)
	}
	_ = seedF.Release(ctx)
	spy.setRemoteSparseExtents(attr.Ino, []byteRange{{start: 0, end: 4096}, {start: 8192, end: 12288}})

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	assertSeek := func(ino uint64, off int64, whence int, want int64, wantErr error) {
		t.Helper()
		got, err := wb.Lseek(ctx, ino, off, whence)
		if !errors.Is(err, wantErr) {
			t.Fatalf("Lseek(ino=%d, off=%d, whence=%d): err=%v, want %v", ino, off, whence, err, wantErr)
		}
		if wantErr == nil && got != want {
			t.Fatalf("Lseek(ino=%d, off=%d, whence=%d): got=%d, want %d", ino, off, whence, got, want)
		}
	}

	// 1. Validation and directory error checks.
	assertSeek(attr.Ino, -1, inofs.SeekData, 0, inofs.ErrInvalid)
	assertSeek(attr.Ino, 0, 99, 0, inofs.ErrInvalid)
	assertSeek(inofs.RootIno, 0, inofs.SeekData, 0, inofs.ErrIsDir)

	// 2. Clean sparse remote file delegates to Inner.
	assertSeek(attr.Ino, 0, inofs.SeekData, 0, nil)
	assertSeek(attr.Ino, 0, inofs.SeekHole, 4096, nil)
	assertSeek(attr.Ino, 4096, inofs.SeekData, 8192, nil)
	assertSeek(attr.Ino, 8192, inofs.SeekHole, 12288, nil)
	assertSeek(attr.Ino, 12288, inofs.SeekData, 0, inofs.ErrNXIO)
	assertSeek(attr.Ino, 16384, inofs.SeekHole, 0, inofs.ErrNXIO)

	// 3. Dirty write fills remote hole [4096, 8192) and appends past EOF at [20480, 24576).
	if _, err := wb.WriteAt(ctx, attr.Ino, 4096, bytes.Repeat([]byte("D"), 4096)); err != nil {
		t.Fatalf("dirty fill hole: %v", err)
	}
	if _, err := wb.WriteAt(ctx, attr.Ino, 20480, bytes.Repeat([]byte("E"), 4096)); err != nil {
		t.Fatalf("dirty tail: %v", err)
	}
	assertSeek(attr.Ino, 0, inofs.SeekHole, 12288, nil)
	assertSeek(attr.Ino, 4096, inofs.SeekData, 4096, nil)
	assertSeek(attr.Ino, 12288, inofs.SeekData, 20480, nil)
	assertSeek(attr.Ino, 12288, inofs.SeekHole, 12288, nil)
	assertSeek(attr.Ino, 20480, inofs.SeekHole, 24576, nil)
	assertSeek(attr.Ino, 24576, inofs.SeekHole, 0, inofs.ErrNXIO)

	// 4. Local truncate down to 2048 removes remote [2048, 12288) and dirty spans, then write at [8192, 10240).
	trunc2k := int64(2048)
	if _, err := wb.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &trunc2k}); err != nil {
		t.Fatalf("truncate 2048: %v", err)
	}
	if _, err := wb.WriteAt(ctx, attr.Ino, 8192, bytes.Repeat([]byte("T"), 2048)); err != nil {
		t.Fatalf("write post-truncate: %v", err)
	}
	assertSeek(attr.Ino, 0, inofs.SeekData, 0, nil)
	assertSeek(attr.Ino, 0, inofs.SeekHole, 2048, nil)
	assertSeek(attr.Ino, 2048, inofs.SeekData, 8192, nil)
	assertSeek(attr.Ino, 8192, inofs.SeekHole, 10240, nil)
	assertSeek(attr.Ino, 10240, inofs.SeekData, 0, inofs.ErrNXIO)

	// 5. Truncate to 0 then extend to 8192 (pure hole file).
	zero := int64(0)
	ext8k := int64(8192)
	if _, err := wb.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &zero}); err != nil {
		t.Fatalf("truncate 0: %v", err)
	}
	if _, err := wb.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &ext8k}); err != nil {
		t.Fatalf("extend 8192: %v", err)
	}
	assertSeek(attr.Ino, 0, inofs.SeekData, 0, inofs.ErrNXIO)
	assertSeek(attr.Ino, 0, inofs.SeekHole, 0, nil)
	assertSeek(attr.Ino, 4096, inofs.SeekHole, 4096, nil)
	assertSeek(attr.Ino, 8192, inofs.SeekHole, 0, inofs.ErrNXIO)

	// 6. Unmaterialized temp inode with sparse dirty writes.
	tempAttr, tempF, err := wb.Create(ctx, inofs.RootIno, "temp-sparse.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create temp sparse: %v", err)
	}
	defer func() { _ = tempF.Release(ctx) }()
	assertSeek(tempAttr.Ino, 0, inofs.SeekData, 0, inofs.ErrNXIO)
	assertSeek(tempAttr.Ino, 0, inofs.SeekHole, 0, inofs.ErrNXIO)

	if _, err := tempF.WriteAt(ctx, 4096, bytes.Repeat([]byte("X"), 4096)); err != nil {
		t.Fatalf("temp write 1: %v", err)
	}
	if _, err := tempF.WriteAt(ctx, 16384, bytes.Repeat([]byte("Y"), 4096)); err != nil {
		t.Fatalf("temp write 2: %v", err)
	}
	assertSeek(tempAttr.Ino, 0, inofs.SeekData, 4096, nil)
	assertSeek(tempAttr.Ino, 0, inofs.SeekHole, 0, nil)
	assertSeek(tempAttr.Ino, 4096, inofs.SeekHole, 8192, nil)
	assertSeek(tempAttr.Ino, 8192, inofs.SeekData, 16384, nil)
	assertSeek(tempAttr.Ino, 16384, inofs.SeekHole, 20480, nil)
	assertSeek(tempAttr.Ino, 20480, inofs.SeekData, 0, inofs.ErrNXIO)
}

/* CopyFileRange Tests */

func TestCopyFileRangeCoherentDirtyTempAndLarge(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()

	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	// 1. Argument validation & edge cases.
	if _, err := wb.CopyFileRange(ctx, 1, -1, 1, 0, 10); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative srcOff: %v", err)
	}
	if _, err := wb.CopyFileRange(ctx, 1, 0, 1, -1, 10); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative dstOff: %v", err)
	}
	if _, err := wb.CopyFileRange(ctx, 1, 0, 1, 0, -1); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative length: %v", err)
	}
	if n, err := wb.CopyFileRange(ctx, 1, 0, 1, 0, 0); err != nil || n != 0 {
		t.Fatalf("zero length: n=%d err=%v", n, err)
	}
	if _, err := wb.CopyFileRange(ctx, inofs.RootIno, 0, inofs.RootIno, 0, 10); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("dir copy: got %v, want ErrIsDir", err)
	}

	// 2. Small copy between unmaterialized temp inodes stays local (zero remote RPCs),
	// even when caller passes a large length like 1 GiB (mimicking cp / io.Copy).
	beforeTempCopy := spy.copyCalls.Load()
	srcTemp, srcF, err := wb.Create(ctx, inofs.RootIno, "src-temp.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create src temp: %v", err)
	}
	dstTemp, dstF, err := wb.Create(ctx, inofs.RootIno, "dst-temp.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create dst temp: %v", err)
	}
	smallData := []byte("uncommitted-dirty-source-payload-0123456789")
	if _, err := srcF.WriteAt(ctx, 0, smallData); err != nil {
		t.Fatalf("write src temp: %v", err)
	}
	copied, err := wb.CopyFileRange(ctx, srcTemp.Ino, 12, dstTemp.Ino, 4, 1<<30)
	if err != nil || copied != int64(len(smallData)-12) {
		t.Fatalf("temp copy: copied=%d err=%v", copied, err)
	}
	if spy.copyCalls.Load() != beforeTempCopy || spy.batchCreates.Load() != 0 {
		t.Fatalf("expected small temp copy purely buffered: copyCalls=%d batchCreates=%d",
			spy.copyCalls.Load()-beforeTempCopy, spy.batchCreates.Load())
	}
	gotDst := make([]byte, 4+len(smallData)-12)
	if n, err := dstF.ReadAt(ctx, 0, gotDst); err != nil || n != len(gotDst) {
		t.Fatalf("read dst temp: n=%d err=%v", n, err)
	}
	wantDst := append(make([]byte, 4), smallData[12:]...)
	if !bytes.Equal(gotDst, wantDst) {
		t.Fatalf("dst temp mismatch: got=%q want=%q", gotDst, wantDst)
	}
	_ = srcF.Release(ctx)
	_ = dstF.Release(ctx)

	// 3. Overlapping self-copy > 256 KiB chunk buffer on a dirty inode must not corrupt bytes!
	ovAttr, ovF, err := wb.Create(ctx, inofs.RootIno, "overlap.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create overlap: %v", err)
	}
	ovOrig := make([]byte, 600*1024)
	fillPattern(ovOrig, 999)
	if _, err := ovF.WriteAt(ctx, 0, ovOrig); err != nil {
		t.Fatalf("write overlap: %v", err)
	}
	// Forward overlapping copy: [0, 512 KiB) -> [100 KiB, 612 KiB).
	const copyLen = 512 * 1024
	const dstOff = 100 * 1024
	nOv, err := wb.CopyFileRange(ctx, ovAttr.Ino, 0, ovAttr.Ino, dstOff, copyLen)
	if err != nil || nOv != copyLen {
		t.Fatalf("overlapping self-copy: n=%d err=%v", nOv, err)
	}
	wantOv := make([]byte, dstOff+copyLen)
	copy(wantOv, ovOrig)
	copy(wantOv[dstOff:], ovOrig[:copyLen])
	gotOv := make([]byte, len(wantOv))
	if n, err := ovF.ReadAt(ctx, 0, gotOv); err != nil || n != len(wantOv) || !bytes.Equal(gotOv, wantOv) {
		t.Fatalf("overlapping self-copy corrupted data: n=%d err=%v", n, err)
	}
	_ = ovF.Release(ctx)

	// 4. Clean real inodes delegate directly to Inner.CopyFileRange (server-side copy path).
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	cleanDst, cleanDstF, err := spy.mem.Create(ctx, inofs.RootIno, "clean-dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create clean dst: %v", err)
	}
	_ = cleanDstF.Release(ctx)
	beforeCopy := spy.copyCalls.Load()
	nClean, err := wb.CopyFileRange(ctx, srcTemp.Ino, 0, cleanDst.Ino, 0, int64(len(smallData)))
	if err != nil || nClean != int64(len(smallData)) {
		t.Fatalf("clean copy: n=%d err=%v", nClean, err)
	}
	if spy.copyCalls.Load() != beforeCopy+1 {
		t.Fatalf("expected clean CopyFileRange to delegate to Inner, calls=%d", spy.copyCalls.Load()-beforeCopy)
	}
	rawClean, _ := spy.mem.BatchRead(ctx, []uint64{cleanDst.Ino})
	if !bytes.Equal(rawClean[cleanDst.Ino], smallData) {
		t.Fatalf("clean copy content mismatch: %q", rawClean[cleanDst.Ino])
	}

	// 5. Large dirty copy (>= StreamingChunkBytes = 4 MiB) flushes dirty state and delegates to Inner!
	bigSrc, bigSrcF, err := wb.Create(ctx, inofs.RootIno, "big-src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create big src: %v", err)
	}
	bigDst, bigDstF, err := wb.Create(ctx, inofs.RootIno, "big-dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create big dst: %v", err)
	}
	bigPayload := make([]byte, 5*1024*1024)
	fillPattern(bigPayload, 2026)
	if _, err := bigSrcF.WriteAt(ctx, 0, bigPayload); err != nil {
		t.Fatalf("write big src: %v", err)
	}
	beforeBig := spy.copyCalls.Load()
	nBig, err := wb.CopyFileRange(ctx, bigSrc.Ino, 0, bigDst.Ino, 0, int64(len(bigPayload)))
	if err != nil || nBig != int64(len(bigPayload)) {
		t.Fatalf("large copy: n=%d err=%v", nBig, err)
	}
	if spy.copyCalls.Load() != beforeBig+1 {
		t.Fatalf("expected large CopyFileRange to flush & delegate to Inner, calls=%d", spy.copyCalls.Load()-beforeBig)
	}
	gotBig := make([]byte, len(bigPayload))
	if n, err := bigDstF.ReadAt(ctx, 0, gotBig); err != nil || n != len(bigPayload) || !bytes.Equal(gotBig, bigPayload) {
		t.Fatalf("large copy read back mismatch: n=%d err=%v", n, err)
	}
	_ = bigSrcF.Release(ctx)
	_ = bigDstF.Release(ctx)
}

func TestCopyFileRangeWriteSyncDelegatesDirectly(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()
	wb, err := New(spy, Config{Policy: PolicyWriteSync})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	a, fa, _ := wb.Create(ctx, inofs.RootIno, "a.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	b, fb, _ := wb.Create(ctx, inofs.RootIno, "b.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	_, _ = fa.WriteAt(ctx, 0, []byte("hello-sync-copy"))
	n, err := wb.CopyFileRange(ctx, a.Ino, 6, b.Ino, 0, 9)
	if err != nil || n != 9 {
		t.Fatalf("write-sync copy: n=%d err=%v", n, err)
	}
	if spy.copyCalls.Load() != 1 {
		t.Fatalf("expected 1 Inner CopyFileRange call, got %d", spy.copyCalls.Load())
	}
	raw, _ := spy.mem.BatchRead(ctx, []uint64{b.Ino})
	if string(raw[b.Ino]) != "sync-copy" {
		t.Fatalf("write-sync copy dst = %q, want sync-copy", raw[b.Ino])
	}
	_ = fa.Release(ctx)
	_ = fb.Release(ctx)
}

/* Streaming High-Concurrency Ramp-Up, Fairness, Zero-Copy, and Benchmark */

func TestStreamingConfigBatchScaling(t *testing.T) {
	const (
		mib4  = 4 * 1024 * 1024
		mib16 = 16 * 1024 * 1024
		mib24 = 24 * 1024 * 1024
		mib32 = 32 * 1024 * 1024
		mib64 = 64 * 1024 * 1024
	)

	cases := []struct {
		name               string
		cfg                Config
		wantConcurrency    int
		wantStreamWorkers  int
		wantMaxBatchBytes  int64
		wantStreamingChunk int64
	}{
		{
			name:               "AllDefaults",
			cfg:                Config{},
			wantConcurrency:    16,
			wantStreamWorkers:  16,
			wantMaxBatchBytes:  mib64,
			wantStreamingChunk: mib4,
		},
		{
			name:               "UploadConcurrency16",
			cfg:                Config{UploadConcurrency: 16},
			wantConcurrency:    16,
			wantStreamWorkers:  16,
			wantMaxBatchBytes:  mib64,
			wantStreamingChunk: mib4,
		},
		{
			name:               "UploadConcurrency8",
			cfg:                Config{UploadConcurrency: 8},
			wantConcurrency:    8,
			wantStreamWorkers:  8,
			wantMaxBatchBytes:  mib32,
			wantStreamingChunk: mib4,
		},
		{
			name:               "UploadConcurrency2ClampedFloor",
			cfg:                Config{UploadConcurrency: 2},
			wantConcurrency:    2,
			wantStreamWorkers:  2,
			wantMaxBatchBytes:  mib16,
			wantStreamingChunk: mib4,
		},
		{
			name:               "UploadConcurrency32ClampedCeiling",
			cfg:                Config{UploadConcurrency: 32},
			wantConcurrency:    32,
			wantStreamWorkers:  32,
			wantMaxBatchBytes:  mib64,
			wantStreamingChunk: mib4,
		},
		{
			name:               "ExplicitOverrideHonored",
			cfg:                Config{UploadConcurrency: 16, StreamingMaxBatchBytes: mib24},
			wantConcurrency:    16,
			wantStreamWorkers:  16,
			wantMaxBatchBytes:  mib24,
			wantStreamingChunk: mib4,
		},
		{
			name:               "ExplicitOverrideRaisedToChunkSize",
			cfg:                Config{UploadConcurrency: 16, StreamingChunkBytes: 8 * 1024 * 1024, StreamingMaxBatchBytes: mib4},
			wantConcurrency:    16,
			wantStreamWorkers:  16,
			wantMaxBatchBytes:  8 * 1024 * 1024,
			wantStreamingChunk: 8 * 1024 * 1024,
		},
		{
			name:               "HugeChunkExceedsDefaultCap",
			cfg:                Config{UploadConcurrency: 16, StreamingChunkBytes: 96 * 1024 * 1024},
			wantConcurrency:    16,
			wantStreamWorkers:  16,
			wantMaxBatchBytes:  96 * 1024 * 1024,
			wantStreamingChunk: 96 * 1024 * 1024,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.cfg.withDefaults()
			if got.UploadConcurrency != tc.wantConcurrency {
				t.Fatalf("UploadConcurrency = %d, want %d", got.UploadConcurrency, tc.wantConcurrency)
			}
			if got.streamConcurrency() != tc.wantStreamWorkers {
				t.Fatalf("streamConcurrency = %d, want %d", got.streamConcurrency(), tc.wantStreamWorkers)
			}
			if got.StreamingChunkBytes != tc.wantStreamingChunk {
				t.Fatalf("StreamingChunkBytes = %d, want %d", got.StreamingChunkBytes, tc.wantStreamingChunk)
			}
			if got.StreamingMaxBatchBytes != tc.wantMaxBatchBytes {
				t.Fatalf("StreamingMaxBatchBytes = %d, want %d", got.StreamingMaxBatchBytes, tc.wantMaxBatchBytes)
			}
		})
	}
}

func TestStreamingSustainedRampUpSingleBatchRPC(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()

	batch0Entered := make(chan struct{})
	releaseBatch0 := make(chan struct{})
	var firstOnce sync.Once
	spy.onWriteSegs = func(ctx context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) error {
		blocked := false
		firstOnce.Do(func() {
			blocked = true
			close(batch0Entered)
		})
		if blocked {
			select {
			case <-releaseBatch0:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}

	wb, err := New(spy, Config{
		Policy:              PolicyCloseSync,
		UploadConcurrency:   16,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-releaseBatch0:
		default:
			close(releaseBatch0)
		}
		_ = wb.Stop(ctx)
	})

	attr, f, err := wb.Create(ctx, inofs.RootIno, "sustained-40m.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	const (
		chunk = 4 * 1024 * 1024
		total = 40 * 1024 * 1024
		step  = 256 * 1024
	)
	expected := make([]byte, total)
	fillPattern(expected, 4040)

	// Write the first 4 MiB chunk and verify immediate low-latency streaming trigger.
	for off := 0; off < chunk; off += step {
		if _, err := f.WriteAt(ctx, int64(off), expected[off:off+step]); err != nil {
			t.Fatalf("write batch0 at %d: %v", off, err)
		}
	}
	select {
	case <-batch0Entered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for batch 0 (4 MiB) to enter WriteSegments")
	}

	// While batch 0 is stalled, write the remaining 36 MiB without blocking.
	writeDone := make(chan error, 1)
	go func() {
		for off := chunk; off < total; off += step {
			if _, werr := f.WriteAt(ctx, int64(off), expected[off:off+step]); werr != nil {
				writeDone <- werr
				return
			}
		}
		writeDone <- nil
	}()
	select {
	case werr := <-writeDone:
		if werr != nil {
			t.Fatalf("foreground WriteAt failed while batch 0 stalled: %v", werr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("foreground WriteAt blocked while batch 0 stalled")
	}

	// Unblock batch 0; the double-buffered inner loop must coalesce all remaining
	// 36 MiB into ONE single WriteSegments RPC.
	close(releaseBatch0)
	waitUntil(t, 5*time.Second, func() bool {
		_, sb := wb.StreamingStats()
		return sb == total
	}, "all 40 MiB streamed")

	calls := spy.recordedCalls()
	var fileCalls []recordedWriteSegCall
	for _, c := range calls {
		if c.ino == attr.Ino {
			fileCalls = append(fileCalls, c)
		}
	}
	if len(fileCalls) != 2 {
		t.Fatalf("expected exactly 2 WriteSegments RPCs (4 MiB + 36 MiB), got %d", len(fileCalls))
	}
	if fileCalls[0].totalBytes != chunk || fileCalls[0].expectedSize != nil {
		t.Fatalf("batch 0 = (bytes=%d, exp=%v), want (%d, nil)", fileCalls[0].totalBytes, fileCalls[0].expectedSize, chunk)
	}
	if fileCalls[1].totalBytes != total-chunk || fileCalls[1].expectedSize != nil {
		t.Fatalf("batch 1 = (bytes=%d, exp=%v), want (%d, nil)", fileCalls[1].totalBytes, fileCalls[1].expectedSize, total-chunk)
	}

	flushes, streamedBytes := wb.StreamingStats()
	if flushes != 2 || streamedBytes != total {
		t.Fatalf("StreamingStats = (flushes=%d, bytes=%d), want (2, %d)", flushes, streamedBytes, total)
	}

	callsBeforeFlush := len(spy.recordedCalls())
	if err := f.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	_ = f.Release(ctx)
	if len(spy.recordedCalls()) != callsBeforeFlush {
		t.Fatalf("Flush emitted extra WriteSegments after 40 MiB aligned stream: +%d", len(spy.recordedCalls())-callsBeforeFlush)
	}

	raw, _ := spy.mem.BatchRead(ctx, []uint64{attr.Ino})
	if !bytes.Equal(raw[attr.Ino], expected) {
		t.Fatalf("remote 40 MiB payload mismatch (got len=%d want len=%d)", len(raw[attr.Ino]), len(expected))
	}
}

func TestStreamingZeroStarvationOnFlushWaiters(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name   string
		policy Policy
		syncOp func(wb *WritebackFS, f inofs.File) error
	}{
		{
			name:   "Flush",
			policy: PolicyCloseSync,
			syncOp: func(_ *WritebackFS, f inofs.File) error {
				return f.Flush(ctx)
			},
		},
		{
			name:   "Fsync",
			policy: PolicyWriteBack,
			syncOp: func(_ *WritebackFS, f inofs.File) error {
				return f.Fsync(ctx, true)
			},
		},
		{
			name:   "Drain",
			policy: PolicyWriteBack,
			syncOp: func(wb *WritebackFS, _ inofs.File) error {
				return wb.Drain(ctx)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := newStreamSpyFS()

			batch0Entered := make(chan struct{})
			releaseBatch0 := make(chan struct{})
			var firstOnce sync.Once
			spy.onWriteSegs = func(ctx context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) error {
				blocked := false
				firstOnce.Do(func() {
					blocked = true
					close(batch0Entered)
				})
				if blocked {
					select {
					case <-releaseBatch0:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}

			const (
				chunk = 4 * 1024 * 1024
				tail  = 64 * 1024
				total = 4*chunk + tail
				step  = 256 * 1024
			)

			// Cap StreamingMaxBatchBytes to 1 chunk (4 MiB) so that without
			// flushWaiters yielding, the inner streaming loop would run 3 extra
			// batches (12 MiB) before releasing buf.flushMu.
			wb, err := New(spy, Config{
				Policy:                 tc.policy,
				SyncMode:               SyncStrict,
				FlushInterval:          time.Hour,
				FlushDebounce:          time.Hour,
				StreamingChunkBytes:    chunk,
				StreamingMaxBatchBytes: chunk,
				WriteCacheFreeRatio:    -1,
			})
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			if err := wb.Start(ctx); err != nil {
				t.Fatalf("start: %v", err)
			}
			t.Cleanup(func() {
				select {
				case <-releaseBatch0:
				default:
					close(releaseBatch0)
				}
				_ = wb.Stop(ctx)
			})

			attr, f, err := wb.Create(ctx, inofs.RootIno, "fairness-"+tc.name+".bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}

			expected := make([]byte, total)
			fillPattern(expected, 909)

			// Trigger batch 0 streaming upload and wait for it to stall inside WriteSegments.
			for off := 0; off < chunk; off += step {
				if _, err := f.WriteAt(ctx, int64(off), expected[off:off+step]); err != nil {
					t.Fatalf("write batch0 at %d: %v", off, err)
				}
			}
			select {
			case <-batch0Entered:
			case <-time.After(3 * time.Second):
				t.Fatalf("timed out waiting for batch 0 to enter WriteSegments")
			}

			// Queue 3 additional aligned chunks + 64 KiB tail while batch 0 is stalled.
			for off := chunk; off < total; off += step {
				end := min(off+step, total)
				if _, err := f.WriteAt(ctx, int64(off), expected[off:end]); err != nil {
					t.Fatalf("write remaining at %d: %v", off, err)
				}
			}

			// Start Flush/Fsync/Drain and wait until it is queued on buf.flushMu (flushWaiters > 0).
			opDone := make(chan error, 1)
			go func() {
				opDone <- tc.syncOp(wb, f)
			}()
			waitUntil(t, 3*time.Second, func() bool {
				wb.mu.Lock()
				buf := wb.inodes[wb.resolveInoLocked(attr.Ino)]
				wb.mu.Unlock()
				return buf != nil && buf.flushWaiters.Load() > 0
			}, "flushWaiters > 0")

			// Release batch 0: streaming MUST break out of its inner loop after batch 0
			// and immediately hand buf.flushMu to Flush/Fsync/Drain.
			close(releaseBatch0)

			select {
			case opErr := <-opDone:
				if opErr != nil {
					t.Fatalf("%s failed: %v", tc.name, opErr)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s starved behind streaming loop", tc.name)
			}
			_ = f.Release(ctx)

			flushes, streamedBytes := wb.StreamingStats()
			if flushes != 1 || streamedBytes != chunk {
				t.Fatalf("streaming did not yield immediately to %s: flushes=%d bytes=%d, want (1, %d)",
					tc.name, flushes, streamedBytes, chunk)
			}

			realIno := resolveBackendIno(wb, attr.Ino)
			raw, _ := spy.mem.BatchRead(ctx, []uint64{realIno})
			if !bytes.Equal(raw[realIno], expected) {
				t.Fatalf("remote content mismatch after %s yield (got len=%d want len=%d)", tc.name, len(raw[realIno]), len(expected))
			}
		})
	}
}

func TestStreamingMultiFileConcurrentFullUploadConcurrency(t *testing.T) {
	ctx := context.Background()
	spy := newStreamSpyFS()

	const (
		numFiles   = 8
		chunk      = 4 * 1024 * 1024
		streamSize = 2 * chunk
		tail       = 32 * 1024
		fileSize   = streamSize + tail
		step       = 256 * 1024
	)

	var (
		activeUploads atomic.Int32
		maxConcurrent atomic.Int32
		barrierHits   atomic.Int32
		allEntered    = make(chan struct{})
		closeOnce     sync.Once
	)
	spy.onWriteSegs = func(ctx context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64) error {
		cur := activeUploads.Add(1)
		defer activeUploads.Add(-1)
		for {
			prev := maxConcurrent.Load()
			if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
				break
			}
		}
		if hit := barrierHits.Add(1); hit <= numFiles {
			if hit == numFiles {
				closeOnce.Do(func() { close(allEntered) })
			}
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-allEntered:
			case <-timer.C:
				return errors.New("timed out waiting for full concurrent streaming saturation")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}

	wb, err := New(spy, Config{
		Policy:              PolicyCloseSync,
		UploadConcurrency:   numFiles,
		MaxDirtyBytes:       128 * 1024 * 1024,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		closeOnce.Do(func() { close(allEntered) })
		_ = wb.Stop(ctx)
	})

	type fileState struct {
		ino      uint64
		f        inofs.File
		expected []byte
	}
	files := make([]fileState, numFiles)
	for i := range numFiles {
		attr, f, err := wb.Create(ctx, inofs.RootIno, fmt.Sprintf("concurrent-%02d.bin", i), 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create file %d: %v", i, err)
		}
		payload := make([]byte, fileSize)
		fillPattern(payload, uint32(100+i))
		files[i] = fileState{ino: attr.Ino, f: f, expected: payload}
	}

	// Write all 8 files concurrently without calling Flush so only streaming
	// workers upload the aligned 8 MiB per file.
	var writeWG sync.WaitGroup
	errCh := make(chan error, numFiles)
	for i := range numFiles {
		writeWG.Add(1)
		go func(fs fileState) {
			defer writeWG.Done()
			for off := 0; off < fileSize; off += step {
				end := min(off+step, fileSize)
				if _, werr := fs.f.WriteAt(ctx, int64(off), fs.expected[off:end]); werr != nil {
					errCh <- werr
					return
				}
			}
		}(files[i])
	}
	writeWG.Wait()
	close(errCh)
	for werr := range errCh {
		if werr != nil {
			t.Fatalf("concurrent write failed: %v", werr)
		}
	}

	waitUntil(t, 10*time.Second, func() bool {
		_, sb := wb.StreamingStats()
		return sb == int64(numFiles)*streamSize
	}, "all 8 files streamed 8 MiB each")

	if got := maxConcurrent.Load(); got != numFiles {
		t.Fatalf("max concurrent streaming uploads = %d, want %d (full UploadConcurrency)", got, numFiles)
	}

	for i, fs := range files {
		if err := fs.f.Flush(ctx); err != nil {
			t.Fatalf("flush file %d: %v", i, err)
		}
		_ = fs.f.Release(ctx)
		raw, _ := spy.mem.BatchRead(ctx, []uint64{fs.ino})
		if !bytes.Equal(raw[fs.ino], fs.expected) {
			t.Fatalf("file %d content mismatch", i)
		}
	}
}

func TestStreamingZeroCopyAlignedRAMSegments(t *testing.T) {
	const (
		chunk     = 4 * 1024 * 1024
		numChunks = 16
		batchCap  = numChunks * chunk // 64 MiB
	)

	// 1. 16 x 4 MiB aligned RAM spans pass straight through zero-copy in ONE batch.
	var d DirtyIntervals
	for i := range numChunks {
		buf := make([]byte, chunk)
		buf[0] = byte(i + 1)
		buf[chunk-1] = byte(i + 17)
		d.Insert(int64(i)*chunk, buf)
	}
	refs := d.snapshotSpanRefs()
	if len(refs) != numChunks {
		t.Fatalf("expected %d RAM refs, got %d", numChunks, len(refs))
	}

	var beforeMem, afterMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)

	var (
		callCount int
		gotSegs   int
		gotBytes  int64
	)
	err := streamSpanRefBatches(refs, batchCap, func(segs []inofs.WriteSegment, final bool) error {
		callCount++
		if !final {
			t.Errorf("expected single final batch, got final=false")
		}
		if len(segs) != numChunks {
			t.Errorf("expected %d zero-copy segments, got %d", numChunks, len(segs))
			return nil
		}
		gotSegs = len(segs)
		for i, seg := range segs {
			wantOff := int64(i) * chunk
			if seg.Offset != wantOff || len(seg.Data) != chunk {
				t.Errorf("seg[%d] = (off=%d, len=%d), want (%d, %d)", i, seg.Offset, len(seg.Data), wantOff, chunk)
				continue
			}
			// Backing slice pointer identity proves zero payload copy.
			if &seg.Data[0] != &refs[i].data[0] {
				t.Errorf("seg[%d] copied payload instead of zero-copy passing immutable RAM slice", i)
			}
			gotBytes += int64(len(seg.Data))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("streamSpanRefBatches RAM: %v", err)
	}
	runtime.ReadMemStats(&afterMem)
	if callCount != 1 || gotSegs != numChunks || gotBytes != batchCap {
		t.Fatalf("RAM batch = (calls=%d, segs=%d, bytes=%d), want (1, %d, %d)", callCount, gotSegs, gotBytes, numChunks, batchCap)
	}
	if delta := afterMem.TotalAlloc - beforeMem.TotalAlloc; delta > 1024*1024 {
		t.Fatalf("64 MiB zero-copy RAM extraction allocated %d bytes, expected < 1 MiB", delta)
	}

	// 2. Multiple tiny adjacent RAM spans coalesce into one pooled scratch segment.
	tinyRefs := make([]spanRef, 16)
	var tinyWant []byte
	for i := range tinyRefs {
		b := bytes.Repeat([]byte{byte('a' + i)}, 4096)
		tinyWant = append(tinyWant, b...)
		tinyRefs[i] = spanRef{start: int64(i) * 4096, length: 4096, data: b}
	}
	tinyCalls := 0
	if err := streamSpanRefBatches(tinyRefs, batchCap, func(segs []inofs.WriteSegment, final bool) error {
		tinyCalls++
		if !final || len(segs) != 1 || segs[0].Offset != 0 || !bytes.Equal(segs[0].Data, tinyWant) {
			t.Errorf("tiny coalesce mismatch: final=%v len=%d", final, len(segs))
		}
		return nil
	}); err != nil {
		t.Fatalf("streamSpanRefBatches tiny: %v", err)
	}
	if tinyCalls != 1 {
		t.Fatalf("tinyCalls = %d, want 1", tinyCalls)
	}

	// 3. Large spilled span (16 MiB) streams in ONE 64 MiB batch using 4 x 4 MiB
	// pooled segments (never allocating > 4 MiB outside ioBufPool).
	store, err := openSpillStore(t.TempDir(), 64*1024*1024, 0, nil)
	if err != nil {
		t.Fatalf("openSpillStore: %v", err)
	}
	spilledPayload := make([]byte, 4*chunk)
	fillPattern(spilledPayload, 707)
	sf, err := store.createFile(99)
	if err != nil {
		t.Fatalf("createFile: %v", err)
	}
	fOff, err := sf.append(spilledPayload)
	if err != nil {
		sf.release()
		t.Fatalf("append spill: %v", err)
	}
	spillRefs := []spanRef{{start: 0, length: int64(len(spilledPayload)), spill: sf, fileOff: fOff}}
	defer releaseSpanRefs(spillRefs)

	spillCalls := 0
	var spillCollected []byte
	if err := streamSpanRefBatches(spillRefs, batchCap, func(segs []inofs.WriteSegment, final bool) error {
		spillCalls++
		if !final {
			t.Errorf("expected single batch for 16 MiB spill under 64 MiB limit")
		}
		if len(segs) != 4 {
			t.Errorf("expected 4 x 4 MiB pooled spill segments, got %d", len(segs))
		}
		for i, seg := range segs {
			if seg.Offset != int64(i)*chunk || len(seg.Data) != chunk {
				t.Errorf("spill seg[%d] = (off=%d, len=%d), want (%d, %d)", i, seg.Offset, len(seg.Data), int64(i)*chunk, chunk)
			}
			spillCollected = append(spillCollected, seg.Data...)
		}
		return nil
	}); err != nil {
		t.Fatalf("streamSpanRefBatches spill: %v", err)
	}
	if spillCalls != 1 || !bytes.Equal(spillCollected, spilledPayload) {
		t.Fatalf("spill batch mismatch: calls=%d len=%d", spillCalls, len(spillCollected))
	}
}

type nopBatchWriterFS struct {
	*inofs.MemFS
}

func (n *nopBatchWriterFS) WriteSegments(_ context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	var maxEnd int64
	for _, seg := range segments {
		if end := seg.Offset + int64(len(seg.Data)); end > maxEnd {
			maxEnd = end
		}
	}
	if expectedSize != nil {
		maxEnd = *expectedSize
	}
	return inofs.Attr{Ino: ino, Kind: inofs.KindRegular, Size: maxEnd, Mode: 0o644, Nlink: 1}, nil
}

func BenchmarkWritebackStreaming64MiB(b *testing.B) {
	ctx := context.Background()
	inner := &nopBatchWriterFS{MemFS: inofs.NewMemFS()}
	wb, err := New(inner, Config{
		Policy:              PolicyCloseSync,
		UploadConcurrency:   16,
		MaxDirtyBytes:       128 * 1024 * 1024,
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		b.Fatalf("new: %v", err)
	}
	if err := wb.Start(ctx); err != nil {
		b.Fatalf("start: %v", err)
	}
	defer func() { _ = wb.Stop(ctx) }()

	_, f, err := wb.Create(ctx, inofs.RootIno, "bench-64m.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		b.Fatalf("create: %v", err)
	}
	defer func() { _ = f.Release(ctx) }()

	const (
		totalSize = 64 * 1024 * 1024
		step      = 256 * 1024
	)
	chunk := make([]byte, step)
	fillPattern(chunk, 2026)

	b.SetBytes(totalSize)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for off := int64(0); off < totalSize; off += step {
			if _, err := f.WriteAt(ctx, off, chunk); err != nil {
				b.Fatalf("WriteAt(%d): %v", off, err)
			}
		}
		if err := f.Flush(ctx); err != nil {
			b.Fatalf("Flush: %v", err)
		}
	}
	b.StopTimer()
}
