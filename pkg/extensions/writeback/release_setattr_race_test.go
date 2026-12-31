package writeback

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

func TestClosedHandleSkippedBySetAttrGetAttrAndPendingListAttr(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	payload := make([]byte, 88)
	for i := range payload {
		payload[i] = byte('a' + (i % 26))
	}

	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/obj.bin",
		Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:    0o664,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("OpCreate: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Simulate the Release race window where h is still reachable via
	// w.handleFor(path), its buffer was discarded during close, and its
	// 88-byte image is already staged in wbCache / Staging.Pending.
	bh := writebackHandleOf(res.Handle)
	if bh == nil {
		t.Fatal("expected *bufferingHandle")
	}
	bh.mu.Lock()
	bh.closed = true
	bh.baseSize = 0
	writebuffer.Discard(&bh.buf)
	bh.mu.Unlock()
	t.Cleanup(func() {
		wb.untrackAndLast(bh)
	})

	// 1. Pure-timestamp OpSetAttr (utimensat) must skip the closed handle and
	// return the staged 88-byte size, never 0.
	setRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpSetAttr,
		Path:  "/obj.bin",
		Size:  -1,
		Mtime: time.Unix(1700000000, 0),
	})
	if err != nil {
		t.Fatalf("OpSetAttr(mtime): %v", err)
	}
	if setRes.Attr == nil || setRes.Attr.Size != int64(len(payload)) {
		t.Errorf("OpSetAttr(mtime) attr = %+v, want Size=%d", setRes.Attr, len(payload))
	}

	// 2. OpGetAttr and OpLookup must skip the closed handle and report 88 bytes.
	for _, kind := range []fs.OpKind{fs.OpGetAttr, fs.OpLookup} {
		getRes, gerr := ch.Dispatch(ctx, &fs.Op{Kind: kind, Path: "/obj.bin"})
		if gerr != nil {
			t.Fatalf("%v: %v", kind, gerr)
		}
		if getRes.Attr == nil || getRes.Attr.Size != int64(len(payload)) {
			t.Errorf("%v attr = %+v, want Size=%d", kind, getRes.Attr, len(payload))
		}
	}

	// 3. pendingListAttr must also read staged size (88) safely without touching
	// the closed handle.
	if sz, _, _, ok := wb.pendingListAttr("/obj.bin"); !ok || sz != int64(len(payload)) {
		t.Errorf("pendingListAttr = (size=%d, ok=%v), want (%d, true)", sz, ok, len(payload))
	}

	// 4. Pathname chmod must skip the closed handle, journal 0444 onto staged
	// metadata, and report the true 88-byte size.
	chmodRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/obj.bin",
		Size:    -1,
		Mode:    0o444,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("OpSetAttr(chmod): %v", err)
	}
	if chmodRes.Attr == nil || chmodRes.Attr.Size != int64(len(payload)) || chmodRes.Attr.Mode&0o777 != 0o444 {
		t.Errorf("OpSetAttr(chmod) attr = %+v, want Size=%d Mode=0444", chmodRes.Attr, len(payload))
	}
}

func TestConcurrentReleaseAndUtimensatNeverReturnsZeroSize(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	payload := make([]byte, 88)
	for i := range payload {
		payload[i] = byte('0' + (i % 10))
	}

	for i := range 100 {
		p := fmt.Sprintf("/git-obj-%03d", i)
		res, err := ch.Dispatch(ctx, &fs.Op{
			Kind:    fs.OpCreate,
			Path:    p,
			Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:    0o664,
			HasMode: true,
		})
		if err != nil {
			t.Fatalf("iter %d OpCreate: %v", i, err)
		}
		if err := res.Handle.Write(ctx, 0, payload); err != nil {
			t.Fatalf("iter %d Write: %v", i, err)
		}
		if err := res.Handle.Flush(ctx); err != nil {
			t.Fatalf("iter %d Flush: %v", i, err)
		}

		// Mirror Linux FUSE: async Release races userspace utimensat + stat.
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(3)
		var setSize, getSize int64
		var setErr, getErr error
		go func() {
			defer wg.Done()
			<-start
			_ = res.Handle.Release(ctx)
		}()
		go func() {
			defer wg.Done()
			<-start
			sres, serr := ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpSetAttr,
				Path:  p,
				Size:  -1,
				Mtime: time.Unix(1700000000, 0),
			})
			setErr = serr
			if sres.Attr != nil {
				setSize = sres.Attr.Size
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			gres, gerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: p})
			getErr = gerr
			if gres.Attr != nil {
				getSize = gres.Attr.Size
			}
		}()
		close(start)
		wg.Wait()

		if setErr != nil {
			t.Errorf("iter %d OpSetAttr(mtime): %v", i, setErr)
		} else if setSize != int64(len(payload)) {
			t.Errorf("iter %d OpSetAttr(mtime) returned Size=%d, want %d", i, setSize, len(payload))
		}
		if getErr != nil {
			t.Errorf("iter %d OpGetAttr: %v", i, getErr)
		} else if getSize != int64(len(payload)) {
			t.Errorf("iter %d OpGetAttr returned Size=%d, want %d", i, getSize, len(payload))
		}
	}

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
}

func TestConcurrentReleaseAndPathnameChmodPreservesModeAndSize(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	payload := []byte("loose-object-payload-for-chmod-release-race")

	for i := range 50 {
		p := fmt.Sprintf("/chmod-race-%03d", i)
		res, err := ch.Dispatch(ctx, &fs.Op{
			Kind:    fs.OpCreate,
			Path:    p,
			Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:    0o664,
			HasMode: true,
		})
		if err != nil {
			t.Fatalf("iter %d OpCreate: %v", i, err)
		}
		if err := res.Handle.Write(ctx, 0, payload); err != nil {
			t.Fatalf("iter %d Write: %v", i, err)
		}
		if err := res.Handle.Flush(ctx); err != nil {
			t.Fatalf("iter %d Flush: %v", i, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		var chmodSize int64
		var chmodMode uint32
		var chmodErr error
		go func() {
			defer wg.Done()
			<-start
			_ = res.Handle.Release(ctx)
		}()
		go func() {
			defer wg.Done()
			<-start
			sres, serr := ch.Dispatch(ctx, &fs.Op{
				Kind:    fs.OpSetAttr,
				Path:    p,
				Size:    -1,
				Mode:    0o444,
				HasMode: true,
			})
			chmodErr = serr
			if sres.Attr != nil {
				chmodSize = sres.Attr.Size
				chmodMode = sres.Attr.Mode & 0o777
			}
		}()
		close(start)
		wg.Wait()

		if chmodErr != nil {
			t.Errorf("iter %d OpSetAttr(chmod): %v", i, chmodErr)
		} else if chmodSize != int64(len(payload)) || chmodMode != 0o444 {
			t.Errorf("iter %d OpSetAttr(chmod) = (size=%d, mode=%o), want (%d, 0444)", i, chmodSize, chmodMode, len(payload))
		}
	}

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	for i := range 50 {
		p := fmt.Sprintf("/chmod-race-%03d", i)
		node, ok := b.Node(p)
		if !ok {
			t.Errorf("%s missing on remote after Drain", p)
			continue
		}
		if len(node.Data) != len(payload) {
			t.Errorf("%s remote len = %d, want %d", p, len(node.Data), len(payload))
		}
		if node.Mode&0o777 != 0o444 {
			t.Errorf("%s remote mode = %o, want 0444", p, node.Mode&0o777)
		}
	}
}

func TestFchmodDuringStaging(t *testing.T) {
	for _, tc := range []struct {
		name    string
		queue   bool
		event   bool
		sibling bool
		second  bool
		retire  bool
	}{
		{name: "queue/event", queue: true, event: true},
		{name: "queue/event-newer", queue: true, event: true, second: true},
		{name: "queue/before-bind", queue: true},
		{name: "cache/before-bind"},
		{name: "cache/retired-before-bind", retire: true},
		{name: "queue/sibling", queue: true, sibling: true},
		{name: "cache/sibling", sibling: true},
		{name: "queue/newer", queue: true, second: true},
		{name: "cache/newer", second: true},
		{name: "queue/newer-sibling", queue: true, sibling: true, second: true},
		{name: "cache/newer-sibling", sibling: true, second: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const path, payload = "/chmod-stage", "first flush"
			b := testbackend.NewBackend()
			bus := fs.NewEventBus()
			opts := Options{Policy: PolicyWriteBack, Events: bus}
			if !tc.queue {
				opts.WriteCacheDir = t.TempDir()
			}
			ch, wb := newUploadStack(t, b, opts)
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			h := createModeFile(t, ch, path, 0o644)
			target := h
			if tc.sibling {
				res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: path, Flags: syscall.O_RDWR})
				if err != nil {
					t.Fatal(err)
				}
				target = res.Handle
			}
			if err := h.Write(ctx, 0, []byte(payload)); err != nil {
				t.Fatal(err)
			}

			paused, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			defer unblock()
			pause := sync.OnceFunc(func() {
				close(paused)
				<-resume
			})
			installTestGateHook(t, wb, func(gate string) {
				if gate == "stage:beforeBind" && !tc.event {
					pause()
				}
			})
			off := bus.On(fs.EventStaged, func(fs.Event) {
				if tc.event {
					pause()
				}
			})
			defer off()
			flushed := make(chan error, 1)
			go func() { flushed <- h.Flush(ctx) }()
			select {
			case <-paused:
			case err := <-flushed:
				t.Fatalf("Flush returned before staging: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if meta, track := wb.pendingMetaTrack(path); meta == nil || (track == pendingGenQueue) != tc.queue {
				t.Fatalf("unexpected staging: %+v, track %d", meta, track)
			}
			chmod := func(fd fs.Handle, mode uint32) {
				t.Helper()
				if _, err := ch.Dispatch(ctx, &fs.Op{
					Kind: fs.OpSetAttr, Path: path, Handle: fd, Size: -1, Mode: mode, HasMode: true,
				}); err != nil {
					t.Fatalf("fchmod(%04o): %v", mode, err)
				}
			}
			want := uint32(0o600)
			if tc.second {
				chmod(h, want)
				want = 0o444
			}
			chmod(target, want)
			if tc.event {
				if meta, ok := wb.pendingMeta(path); !ok || !meta.HasMode || meta.Mode != want {
					t.Fatalf("mode during EventStaged = %+v, want %04o", meta, want)
				}
			}
			var uploaded chan error
			if tc.retire {
				// UploadSync can retire the pair, but OnSuccess needs the
				// path lock still held by Flush to acknowledge the inode.
				retired := make(chan struct{})
				ack := wb.uploader.OnSuccess
				wb.uploader.OnSuccess = func(meta staging.WriteBackMeta, rev int64, gens StagingGens) {
					close(retired)
					ack(meta, rev, gens)
				}
				uploaded = make(chan error, 1)
				go func() { uploaded <- wb.uploader.UploadSync(ctx, path) }()
				select {
				case <-retired:
				case err := <-uploaded:
					t.Fatalf("upload returned before acknowledgement: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			unblock()
			wait := func(done <-chan error) {
				t.Helper()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			wait(flushed)
			if tc.retire {
				wait(uploaded)
			}
			if tc.sibling {
				if err := target.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if n, ok := b.Node(path); !ok || n.Mode&0o777 != want || string(n.Data) != payload {
				t.Errorf("remote file = %+v, want mode %04o and data %q", n, want, payload)
			}
		})
	}
}

func newChmodStageStack(t *testing.T, b http.Handler, track pendingGenSource, dir string) (*fs.Chain, *Writeback, func()) {
	t.Helper()
	opts := Options{Policy: PolicyWriteBack, SyncMode: "interactive"}
	if track == pendingGenCache {
		opts.WriteCacheDir = dir
		opts.UploadConcurrency = 1
	} else {
		st, err := staging.NewStaging(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(st.Close)
		opts.Staging = st
	}
	ch, wb := newUploadStack(t, b, opts)
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })

	// Hold queued uploads before they acquire the lock needed to restage.
	allowUpload := make(chan struct{})
	resume := sync.OnceFunc(func() { close(allowUpload) })
	t.Cleanup(resume)
	wb.queue.PathLock = func(path string) func() {
		<-allowUpload
		return wb.pathLocks.lock(path)
	}
	return ch, wb, resume
}

// PutWithBaseRevAndMode omits base_resource_id, just as the pre-upgrade
// writer did. An unwired pending index writes .meta instead of the WAL.
func stageLegacyOverwrite(t *testing.T, wb *Writeback, path string, metaFile, hasMode, fsync bool) {
	t.Helper()
	data := []byte("mine")
	size := int64(len(data))
	var mode uint32
	if hasMode {
		mode = 0o600
	}
	if wb.wbCache != nil {
		if err := wb.wbCache.PutWithBaseRevAndMode(path, data, size, staging.PendingOverwrite, 1, mode, hasMode); err != nil {
			t.Fatal(err)
		}
		return
	}
	st := wb.opts.Staging
	if err := st.Shadow.WriteFull(path, data, 1); err != nil {
		t.Fatal(err)
	}
	if err := st.Shadow.Sync(path); err != nil {
		t.Fatal(err)
	}
	idx := st.Pending
	if metaFile {
		var err error
		idx, err = staging.NewPendingIndex(st.Pending.Dir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(idx.Close)
	}
	if _, err := idx.PutWithBaseRevAndMode(path, size, staging.PendingOverwrite, 1, mode, hasMode); err != nil {
		t.Fatal(err)
	}
	if fsync {
		// Interactive fsync followed the pending record with a data-only frame.
		if err := st.Journal.AppendSync(staging.JournalEntry{Op: staging.JournalFsync, Path: path, Length: size, BaseRev: 1}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestChmodOverwriteRecoveryRejectsReplacement(t *testing.T) {
	const path = "/chmod-restart"
	for _, tc := range []struct {
		name       string
		track      pendingGenSource
		updateMode bool
		fsync      bool
		legacy     bool
		metaFile   bool
	}{
		{name: "queue/pre-upgrade-meta", track: pendingGenQueue, legacy: true, metaFile: true},
		{name: "queue/pre-upgrade-wal", track: pendingGenQueue, legacy: true},
		{name: "queue/pre-upgrade-fsync-wal", track: pendingGenQueue, legacy: true, fsync: true},
		{name: "cache/pre-upgrade", track: pendingGenCache, legacy: true},
		{name: "queue/pre-upgrade-late-mode", track: pendingGenQueue, legacy: true, updateMode: true},
		{name: "cache/pre-upgrade-late-mode", track: pendingGenCache, legacy: true, updateMode: true},
		{name: "queue/flush", track: pendingGenQueue},
		{name: "queue/fsync", track: pendingGenQueue, fsync: true},
		{name: "queue/update-mode", track: pendingGenQueue, updateMode: true},
		{name: "cache/flush", track: pendingGenCache},
		{name: "cache/update-mode", track: pendingGenCache, updateMode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			backend := testbackend.NewBackend()
			backend.Seed(path, []byte("old"))
			oldID := backend.ObjectID(path)
			modeOnDisk := !tc.legacy || !tc.updateMode

			// Subtest cleanup stops the workers and closes the ledger before
			// restart. Cancel only the in-memory work, leaving the WAL intact.
			if !t.Run("stage", func(t *testing.T) {
				ch, wb, _ := newChmodStageStack(t, backend, tc.track, dir)
				if tc.legacy {
					stageLegacyOverwrite(t, wb, path, tc.metaFile, modeOnDisk, tc.fsync)
					return
				}
				t.Cleanup(func() {
					for _, cancel := range wb.queue.cancelPathEntries(path) {
						cancel()
					}
				})
				ctx := t.Context()
				h := openExisting(t, ch, path)
				// Discard the descriptor without submitting a cache upload on Release.
				defer fs.ReleaseRejectedOpen(ctx, h)
				if err := h.Write(ctx, 0, []byte("mine")); err != nil {
					t.Fatal(err)
				}
				if !tc.updateMode {
					if _, err := ch.Dispatch(ctx, &fs.Op{
						Kind: fs.OpSetAttr, Path: path, Handle: h, Size: -1, Mode: 0o600, HasMode: true,
					}); err != nil {
						t.Fatal(err)
					}
				}
				stage := h.Flush
				if tc.fsync {
					stage = h.Sync
				}
				if err := stage(ctx); err != nil {
					t.Fatal(err)
				}
				if tc.updateMode {
					if m, ok := wb.pendingMeta(path); !ok || m.HasMode {
						t.Fatalf("expected data-only staging before UpdateMode, got %+v", m)
					}
					update := wb.opts.Staging.Pending.UpdateMode
					if tc.track == pendingGenCache {
						update = wb.wbCache.UpdateMode
					}
					if err := update(path, 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}) {
				return
			}
			if reqs := backend.Requests(); reqs["PUT /v1/fs"+path] != 0 || reqs["POST /v2/meta/setattr"] != 0 {
				t.Fatalf("published before restart: %v", reqs)
			}
			backend.Remove(path)
			backend.Seed(path, []byte("peer"))
			peerID := backend.ObjectID(path)
			if oldID == "" || peerID == "" || peerID == oldID {
				t.Fatalf("expected distinct inodes, got %q and %q", oldID, peerID)
			}

			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					if got := r.Header.Get("X-Dat9-Expected-Revision"); got != "1" {
						t.Errorf("recovered PUT revision = %q, want 1", got)
					}
					if got := r.Header.Get("X-Dat9-Expected-Resource"); got != oldID {
						t.Errorf("recovered PUT resource = %q, want %q", got, oldID)
					}
				}
				backend.ServeHTTP(w, r)
			})
			ch, wb, resume := newChmodStageStack(t, handler, tc.track, dir)
			wb.opts.Client.SetSmallFileThresholdForTests(client.DefaultSmallFileThreshold)
			if tc.track == pendingGenQueue {
				if err := wb.opts.Staging.Recover(); err != nil {
					t.Fatal(err)
				}
			}
			wantID, wantPUTs := oldID, 1
			if tc.legacy {
				wantID, wantPUTs = "", 0
			}
			m, track := wb.pendingMetaTrack(path)
			if track != tc.track || !m.Recovered() || m.Kind != staging.PendingOverwrite || m.BaseRev != 1 ||
				m.BaseResourceID != wantID || m.ResourceID != "" || m.HasMode != modeOnDisk || m.HasMode && m.Mode != 0o600 {
				t.Fatalf("unexpected recovered metadata: %+v (track %d)", m, track)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if tc.track == pendingGenQueue {
				wb.queue.RecoverPending()
				if !modeOnDisk {
					// The worker cannot take its path lock until resume.
					if err := wb.opts.Staging.Pending.UpdateMode(path, 0o600); err != nil {
						t.Fatal(err)
					}
					// A caller rebuilding the entry from the older snapshot
					// must also honor the matching index record.
					entry := &CommitEntry{Path: path, Kind: m.Kind, Size: m.Size, BaseRev: m.BaseRev, PendingIndexGen: m.PutGen()}
					if wb.queue.batchWriteEligible(entry) {
						t.Error("recovered chmod was eligible for batch write")
					}
					if _, err := wb.queue.uploadEntry(ctx, entry); !errors.Is(err, client.ErrResourceMismatch) {
						t.Errorf("upload with stale entry = %v, want resource mismatch", err)
					}
				} else if tc.legacy && wb.queue.HasPath(path) {
					t.Error("queued an overwrite without its original resource ID")
				}
			} else if !modeOnDisk {
				if err := wb.wbCache.UpdateMode(path, 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := wb.uploader.uploadData(ctx, m, []byte("mine"), 1, &client.CreateFileResult{}); !errors.Is(err, client.ErrResourceMismatch) {
					t.Errorf("upload with stale metadata = %v, want resource mismatch", err)
				}
				wb.uploader.Submit(path)
			} else {
				wb.uploader.RecoverPending()
			}
			resume()
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if tc.legacy {
				if tc.track == pendingGenCache {
					if err := wb.uploader.UploadSync(ctx, path); !errors.Is(err, client.ErrResourceMismatch) {
						t.Errorf("UploadSync = %v, want resource mismatch", err)
					}
					if got, ok := wb.wbCache.Get(path); !ok || string(got) != "mine" {
						t.Errorf("preserved cache = %q, ok = %v", got, ok)
					}
				} else if got, err := wb.opts.Staging.Shadow.ReadAll(path); err != nil || string(got) != "mine" {
					t.Errorf("preserved shadow = %q, err = %v", got, err)
				}
				for _, op := range []*fs.Op{
					{Kind: fs.OpCreate, Path: path, Flags: syscall.O_WRONLY | syscall.O_APPEND},
					{Kind: fs.OpSetAttr, Path: path, Size: -1, Mode: 0o700, HasMode: true},
					{Kind: fs.OpRename, Path: path, Path2: "/moved"},
				} {
					if _, err := ch.Dispatch(ctx, op); !errors.Is(err, client.ErrResourceMismatch) {
						t.Errorf("%v = %v, want resource mismatch", op.Kind, err)
					}
				}
			}
			if reqs := backend.Requests(); reqs["PUT /v1/fs"+path] != wantPUTs || reqs["POST /v2/meta/setattr"] != 0 {
				t.Errorf("expected %d PUTs and no chmod, got %v", wantPUTs, reqs)
			}
			if n, ok := backend.Node(path); !ok || n.ResourceID != peerID || n.Rev != 1 || string(n.Data) != "peer" || n.Mode != 0o644 {
				t.Errorf("replacement changed on recovery: %+v", n)
			}
			wantKind := staging.PendingOverwrite
			if tc.track == pendingGenQueue {
				wantKind = staging.PendingConflict
				if err := wb.queue.PathTerminalFailure(path); !errors.Is(err, client.ErrResourceMismatch) {
					t.Errorf("terminal failure = %v, want resource mismatch", err)
				}
			}
			if m, _ := wb.pendingMeta(path); !m.Recovered() || m.Kind != wantKind || m.BaseResourceID != wantID ||
				m.ResourceID != "" || !m.HasMode || m.Mode != 0o600 {
				t.Errorf("lost or retargeted recovered overwrite: %+v", m)
			}
		})
	}
}

func TestCloseSyncChmodOverwriteReplacement(t *testing.T) {
	const path = "/chmod-inline"
	ch, b := newModeStack(t, &methodRecorder{})
	b.Seed(path, []byte("old"))
	a := openExisting(t, ch, path)
	if err := a.Write(t.Context(), 0, []byte("mine")); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.Dispatch(t.Context(), &fs.Op{Kind: fs.OpSetAttr, Path: path, Handle: a, Size: -1, Mode: 0o600, HasMode: true}); err != nil {
		t.Fatal(err)
	}
	b.Remove(path)
	b.Seed(path, []byte("peer"))
	if err := a.Release(t.Context()); !errors.Is(err, client.ErrResourceMismatch) {
		t.Fatalf("close = %v, want resource mismatch", err)
	}
	if n, ok := b.Node(path); !ok || string(n.Data) != "peer" || n.Mode != 0o644 {
		t.Fatalf("replacement changed on close: %+v", n)
	}
}

func TestExistingFileSiblingChmod(t *testing.T) {
	type ordering int
	const (
		firstStage ordering = iota
		twoChmods
		afterLanding
		directChmod
		reopen
		reopenAfterClose
		reopenReplaced
		reopenUnknown
		replaceStaged
		ignoreResource
		higherRevision
		removeStaged
		chmodAfterEnqueue
		chmodDuringPUT
	)
	for _, tc := range []struct {
		name  string
		track pendingGenSource
		order ordering
	}{
		{"cache/first-stage", pendingGenCache, firstStage},
		{"queue/first-stage", pendingGenQueue, firstStage},
		{"cache/older-chmod-flushes-first", pendingGenCache, twoChmods},
		{"queue/older-chmod-flushes-first", pendingGenQueue, twoChmods},
		{"cache/after-landing", pendingGenCache, afterLanding},
		{"cache/direct-chmod", pendingGenCache, directChmod},
		{"queue/writable-reopen", pendingGenQueue, reopen},
		{"queue/reopen-after-close", pendingGenQueue, reopenAfterClose},
		{"queue/reopen-replaced-inode", pendingGenQueue, reopenReplaced},
		{"queue/reopen-unknown-inode-fail-closed", pendingGenQueue, reopenUnknown},
		{"cache/reopen-replaced-inode-same-rev", pendingGenCache, reopenReplaced},
		{"queue/staged-same-rev", pendingGenQueue, replaceStaged},
		{"cache/staged-same-rev", pendingGenCache, replaceStaged},
		{"queue/ignored-header", pendingGenQueue, ignoreResource},
		{"cache/ignored-header", pendingGenCache, ignoreResource},
		{"queue/staged-higher-rev", pendingGenQueue, higherRevision},
		{"queue/removed", pendingGenQueue, removeStaged},
		{"queue/chmod-after-enqueue", pendingGenQueue, chmodAfterEnqueue},
		{"queue/chmod-during-put", pendingGenQueue, chmodDuringPUT},
		{"cache/chmod-during-put", pendingGenCache, chmodDuringPUT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const path = "/chmod-existing"
			backend := testbackend.NewBackend()
			backend.Seed(path, []byte("v0"))
			var handler http.Handler = backend
			var updateMode func(string, uint32) error
			ready := make(chan struct{})
			if tc.order == ignoreResource || tc.order == higherRevision || tc.order == chmodDuringPUT {
				oldID := backend.ObjectID(path)
				handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPut && r.Header.Get("X-Dat9-Expected-Revision") != "" {
						<-ready
						if tc.order == chmodDuringPUT {
							// Attach the mode only after a data-only PUT is on the wire.
							if id := r.Header.Get("X-Dat9-Expected-Resource"); id != "" {
								t.Errorf("data-only PUT unexpectedly bound to %q", id)
							}
							if err := updateMode(path, 0o600); err != nil {
								t.Error(err)
							}
						} else {
							if id := r.Header.Get("X-Dat9-Expected-Resource"); id != oldID {
								t.Errorf("PUT resource = %q, want %q", id, oldID)
							}
							// Enforce only the revision, including on any LWW retry.
							r.Header.Del("X-Dat9-Expected-Resource")
						}
					}
					backend.ServeHTTP(w, r)
				})
			}
			ch, wb, resume := newChmodStageStack(t, handler, tc.track, t.TempDir())
			updateMode = wb.opts.Staging.Pending.UpdateMode
			if tc.track == pendingGenCache {
				updateMode = wb.wbCache.UpdateMode
			}
			close(ready)
			write := func(h *bufferingHandle, data string) {
				t.Helper()
				if err := h.Write(ctx, 0, []byte(data)); err != nil {
					t.Fatal(err)
				}
			}
			chmod := func(h *bufferingHandle, mode uint32) {
				t.Helper()
				if _, err := ch.Dispatch(ctx, &fs.Op{
					Kind: fs.OpSetAttr, Path: path, Handle: h, Size: -1, Mode: mode, HasMode: true,
				}); err != nil {
					t.Fatalf("fchmod(%04o): %v", mode, err)
				}
			}
			// Zero here means an overwrite that leaves remote permissions alone.
			flush := func(h *bufferingHandle, want uint32) stagedImageID {
				t.Helper()
				if err := h.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				m, track := wb.pendingMetaTrack(path)
				if track != tc.track || m == nil || m.Kind != staging.PendingOverwrite ||
					m.HasMode != (want != 0) || m.Mode != want {
					t.Fatalf("staged on track %d: %+v, want track %d and mode %04o", track, m, tc.track, want)
				}
				return stagedImageID{track, m.ImageGen()}
			}
			checkBinding := func(h *bufferingHandle, id stagedImageID) {
				t.Helper()
				h.mu.Lock()
				defer h.mu.Unlock()
				if h.modeImage != id || h.hasPendingMode || h.modeAppliedImage.gen != 0 || h.retryMode {
					t.Errorf("sibling image = %+v, pending = %t, applied = %+v, retry = %t, want %+v with no pending chmod",
						h.modeImage, h.hasPendingMode, h.modeAppliedImage, h.retryMode, id)
				}
			}
			checkRemote := func(data string, mode uint32) {
				t.Helper()
				if n, ok := backend.Node(path); !ok || string(n.Data) != data || n.Mode&0o777 != mode {
					t.Fatalf("remote file = %+v, want data %q and mode %04o", n, data, mode)
				}
			}

			switch tc.order {
			case replaceStaged, ignoreResource, higherRevision, removeStaged, chmodAfterEnqueue, chmodDuringPUT:
				wb.opts.Client.SetSmallFileThresholdForTests(client.DefaultSmallFileThreshold)
				oldID := backend.ObjectID(path)
				a := openExisting(t, ch, path)
				write(a, "mine")
				if tc.order == chmodAfterEnqueue || tc.order == chmodDuringPUT {
					flush(a, 0)
					if tc.order == chmodAfterEnqueue {
						chmod(a, 0o600)
					}
				} else {
					chmod(a, 0o600)
					flush(a, 0o600)
				}
				m, ok := wb.pendingMeta(path)
				if !ok || m.BaseRev != 1 || m.BaseResourceID != oldID || m.ResourceID != "" {
					t.Fatalf("staged overwrite = %+v, want base inode %q at revision 1", m, oldID)
				}
				if tc.track == pendingGenQueue {
					// A mode-less enqueue snapshot must also consult the live generation.
					entry := &CommitEntry{
						Path: path, Kind: m.Kind, Size: m.Size, BaseRev: m.BaseRev,
						BaseResourceID: oldID, PendingIndexGen: m.PutGen(),
					}
					if wb.queue.batchWriteEligible(entry) != (tc.order == chmodDuringPUT) {
						t.Fatalf("unexpected batch eligibility with staged mode = %t", m.HasMode)
					}
				}
				backend.Remove(path)
				if tc.order == higherRevision {
					if err := wb.opts.Client.WriteCtx(ctx, path, []byte("peer")); err != nil {
						t.Fatal(err)
					}
				} else if tc.order != removeStaged {
					backend.Seed(path, []byte("peer"))
				}
				if tc.order != removeStaged {
					peerID := backend.ObjectID(path)
					if peer, ok := backend.Node(path); !ok || peerID == oldID || (peer.Rev > 1) != (tc.order == higherRevision) {
						t.Fatalf("unexpected replacement for %q: %+v", oldID, peer)
					}
				}
				wantPuts := backend.Requests()["PUT /v1/fs"+path] + 1
				if err := a.Release(ctx); err != nil {
					t.Fatal(err)
				}
				resume()
				if err := wb.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				switch tc.order {
				case removeStaged:
					if _, ok := backend.Node(path); ok {
						t.Error("recreated a missing inode")
					}
				case ignoreResource, chmodDuringPUT:
					checkRemote("mine", 0o644)
				default:
					checkRemote("peer", 0o644)
				}
				if reqs := backend.Requests(); reqs["PUT /v1/fs"+path] != wantPuts || reqs["POST /v2/meta/setattr"] != 0 {
					t.Errorf("unexpected retry or chmod: %v", reqs)
				}
				wantKind := staging.PendingOverwrite
				if tc.track == pendingGenQueue {
					wantKind = staging.PendingConflict
					if err := wb.queue.PathTerminalFailure(path); !errors.Is(err, client.ErrResourceMismatch) {
						t.Errorf("terminal failure = %v, want resource mismatch", err)
					}
				}
				if m, ok := wb.pendingMeta(path); !ok || m.Kind != wantKind || !m.HasMode || m.ResourceID != "" {
					t.Errorf("lost or retargeted staged chmod: %+v", m)
				}
				return
			}

			if tc.order == reopenReplaced || tc.order == reopenUnknown {
				oldID := backend.ObjectID(path)
				if tc.track == pendingGenCache {
					// Park the sole uploader on another path. A's Release queues
					// the overwrite, but B's fchmod can still take its path gate.
					t.Cleanup(wb.uploader.acquirePath("/hold"))
					wb.uploader.Submit("/hold")
				} else {
					// Only the fake's direct PUT enforces positive revisions.
					wb.opts.Client.SetSmallFileThresholdForTests(client.DefaultSmallFileThreshold)
				}
				wantID := oldID
				if tc.order == reopenUnknown {
					// A legacy record has the shadow and base revision but no inode ID.
					st := wb.opts.Staging
					if err := st.Shadow.WriteFull(path, []byte("v1"), 1); err != nil {
						t.Fatal(err)
					}
					if _, err := st.Pending.PutWithBaseRevAndMode(path, 2, staging.PendingOverwrite, 1, 0, false); err != nil {
						t.Fatal(err)
					}
					wb.queue.RecoverPending()
					wantID = ""
				} else {
					a := openExisting(t, ch, path)
					write(a, "v1")
					flush(a, 0)
					if err := a.Release(ctx); err != nil {
						t.Fatal(err)
					}
				}
				old, track := wb.pendingMetaTrack(path)
				if track != tc.track || old == nil || old.Kind != staging.PendingOverwrite ||
					old.BaseRev != 1 || old.InodeID() != wantID || old.ResourceID != "" {
					t.Fatalf("staged overwrite = %+v, want base inode %q at revision 1", old, wantID)
				}

				backend.Remove(path)
				if tc.track == pendingGenCache {
					backend.Seed(path, []byte("peer"))
				} else if err := wb.opts.Client.WriteCtx(ctx, path, []byte("peer")); err != nil {
					t.Fatal(err)
				}
				b := openExisting(t, ch, path)
				peer, ok := backend.Node(path)
				if !ok || peer.ResourceID == "" || peer.ResourceID == oldID || peer.Mode != 0o644 ||
					(tc.track == pendingGenCache && peer.Rev != 1) || (tc.track == pendingGenQueue && peer.Rev < 2) {
					t.Fatalf("unexpected replacement for %q: %+v", oldID, peer)
				}
				b.mu.Lock()
				if b.resourceID != peer.ResourceID || b.supersededPendingGen != 0 {
					t.Errorf("reopen got inode %q and pending generation %d, want %q and no lineage",
						b.resourceID, b.supersededPendingGen, peer.ResourceID)
				}
				b.mu.Unlock()
				checkBinding(b, stagedImageID{})
				chmod(b, 0o600)
				checkRemote("peer", 0o600)
				if m, ok := wb.pendingMeta(path); !ok || m.Generation != old.Generation || m.HasMode {
					t.Fatalf("replacement fchmod changed the old overwrite: %+v", m)
				}
				if err := b.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if tc.track == pendingGenCache {
					if !wb.uploader.CancelQueued(path) {
						t.Fatal("old overwrite was not queued during reopen")
					}
					return
				}
				// The newer revision rejects the first PUT. Force any live
				// last-writer-wins retry to conflict as well.
				backend.ForceConflict(path, 1)
				resume()
				if err := wb.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				if m, ok := wb.pendingMeta(path); !ok || m.Kind != staging.PendingConflict || m.HasMode {
					t.Fatalf("expected the old overwrite to conflict without a chmod: %+v", m)
				}
				checkRemote("peer", 0o600)
				return
			}

			a := openExisting(t, ch, path)
			var b *bufferingHandle
			if tc.order != reopen && tc.order != reopenAfterClose {
				b = openExisting(t, ch, path)
			}
			want := uint32(0o600)
			switch tc.order {
			case firstStage:
				// B holds the only copy of the chmod when A publishes first.
				write(b, "b1")
				chmod(b, want)
				write(a, "v1")
				checkBinding(b, flush(a, want))
				write(b, "v2")
				flush(b, want)
			case twoChmods:
				write(b, "v1")
				chmod(b, 0o600)
				write(a, "v2")
				want = 0o700
				chmod(a, want)
				checkBinding(a, flush(b, want))
				flush(a, want)
			case afterLanding, reopen, reopenAfterClose:
				write(a, "v1")
				first := flush(a, 0)
				if tc.order == afterLanding {
					if err := wb.uploader.UploadSync(ctx, path); err != nil {
						t.Fatal(err)
					}
					if m, ok := wb.pendingMeta(path); ok {
						t.Fatalf("first image did not retire: %+v", m)
					}
					checkRemote("v1", 0o644)
				} else {
					if tc.order == reopenAfterClose {
						// Only the pending index can identify the image on reopen.
						if err := a.Release(ctx); err != nil {
							t.Fatal(err)
						}
						a = openExisting(t, ch, path)
						checkBinding(a, first)
					}
					b = openExisting(t, ch, path)
					checkBinding(b, first)
				}
				// Keep both buffers identical so B's later close cannot change the data.
				write(b, "v2")
				chmod(b, want)
				if tc.order != afterLanding {
					if m, ok := wb.pendingMeta(path); !ok || m.ImageGen() != first.gen || !m.HasMode || m.Mode != want {
						t.Fatalf("reopened writer did not chmod the first queue image: %+v", m)
					}
				}
				write(a, "v2")
				second := flush(a, want)
				if second == first {
					t.Fatal("second flush did not replace the first image")
				}
				checkBinding(b, second)
				if tc.order == afterLanding {
					if err := wb.uploader.UploadSync(ctx, path); err != nil {
						t.Fatal(err)
					}
					checkRemote("v2", want)
				}
			case directChmod:
				c := openExisting(t, ch, path)
				write(b, "v1")
				chmod(b, 0o600)
				want = 0o755
				chmod(c, want)
				checkRemote("v0", want)
				checkBinding(b, stagedImageID{})
				if err := c.Release(ctx); err != nil {
					t.Fatal(err)
				}
				write(b, "v2")
				flush(b, 0)
			}
			for _, h := range []*bufferingHandle{a, b} {
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			resume()
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			checkRemote("v2", want)
		})
	}
}

func TestRestagePreservesSiblingChmod(t *testing.T) {
	type setup int
	const (
		existing setup = iota
		olderWriter
		olderReader
		handoff
		copiedCreate
		olderSibling
		beforeAck
		landFirst
	)
	for _, tc := range []struct {
		name          string
		first, second pendingGenSource
		closeSibling  bool
		setup         setup
	}{
		{name: "cache/open", first: pendingGenCache, second: pendingGenCache},
		{name: "cache/closed", first: pendingGenCache, second: pendingGenCache, closeSibling: true},
		{name: "cache/older-writer-mode", first: pendingGenCache, second: pendingGenCache, closeSibling: true, setup: olderWriter},
		{name: "queue", first: pendingGenQueue, second: pendingGenQueue},
		{name: "cache-to-queue", first: pendingGenCache, second: pendingGenQueue},
		{name: "cache/new-with-older-sibling", first: pendingGenCache, second: pendingGenCache, closeSibling: true, setup: olderReader},
		{name: "cache/handoff/open", first: pendingGenCache, second: pendingGenCache, setup: handoff},
		{name: "cache/handoff/closed", first: pendingGenCache, second: pendingGenCache, setup: handoff, closeSibling: true},
		{name: "queue/handoff/open", first: pendingGenQueue, second: pendingGenQueue, setup: handoff},
		{name: "queue/handoff/closed", first: pendingGenQueue, second: pendingGenQueue, setup: handoff, closeSibling: true},
		{name: "queue/copied-create", first: pendingGenQueue, second: pendingGenQueue, setup: copiedCreate},
		{name: "queue/older-sibling", first: pendingGenQueue, second: pendingGenQueue, setup: olderSibling},
		{name: "cache/before-ack", first: pendingGenCache, second: pendingGenCache, setup: beforeAck, closeSibling: true},
		{name: "cache/after-landing", first: pendingGenCache, second: pendingGenCache, setup: landFirst, closeSibling: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const path = "/chmod-restage"
			b := testbackend.NewBackend()
			ch, wb, resume := newChmodStageStack(t, b, tc.first, t.TempDir())
			staged := func(want pendingGenSource) *staging.WriteBackMeta {
				t.Helper()
				meta, track := wb.pendingMetaTrack(path)
				if meta == nil || track != want {
					t.Fatalf("expected staging on track %d, got track %d, meta %+v", want, track, meta)
				}
				return meta
			}
			chmod := func(fd fs.Handle, mode uint32) {
				t.Helper()
				if _, err := ch.Dispatch(ctx, &fs.Op{
					Kind: fs.OpSetAttr, Path: path, Handle: fd, Size: -1, Mode: mode, HasMode: true,
				}); err != nil {
					t.Fatalf("fchmod(%04o): %v", mode, err)
				}
			}
			release := func(fd fs.Handle) {
				t.Helper()
				h := writebackHandleOf(fd)
				h.mu.Lock()
				if h.hasPendingMode && h.pendingMode != 0o600 {
					t.Errorf("stale pending mode %04o on close", h.pendingMode)
				}
				h.mu.Unlock()
				if err := fd.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			checkMode := func() {
				t.Helper()
				for _, kind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr, fs.OpSetAttr} {
					res, err := ch.Dispatch(ctx, &fs.Op{Kind: kind, Path: path, Size: -1, Mtime: time.Unix(1700000000, 0)})
					if err != nil || res.Attr == nil || res.Attr.Mode&0o777 != 0o600 {
						t.Errorf("%v attr = %+v, err = %v, want mode 0600", kind, res.Attr, err)
					}
				}
				if entries := listRoot(t, ch); len(entries) != 1 || entries[0].Attr.Mode&0o777 != 0o600 {
					t.Errorf("listing = %+v, want one file with mode 0600", entries)
				}
			}
			var writer fs.Handle
			if tc.setup == existing || tc.setup == olderWriter {
				b.Seed(path, []byte("v0"))
				writer = openExisting(t, ch, path)
			} else {
				writer = createModeFile(t, ch, path, 0o644)
			}
			restager := writer
			switch tc.setup {
			case handoff:
				restager = openExisting(t, ch, path)
				// Run B's entire fchmod between Put and bind on A's first Flush.
				beforeBind := sync.OnceFunc(func() { chmod(restager, 0o664) })
				installTestGateHook(t, wb, func(gate string) {
					if gate == "stage:beforeBind" {
						beforeBind()
					}
				})
			case copiedCreate:
				// Default create permissions are implicit. Make 0644 explicit
				// on A so B copies it before there is an image on the queue.
				chmod(writer, 0o644)
				reopened := openExisting(t, ch, path)
				reopened.mu.Lock()
				copied := reopened.hasPendingMode && reopened.pendingMode == 0o644 && reopened.modeAppliedImage.gen == 0
				reopened.mu.Unlock()
				if !copied {
					t.Fatal("reopen did not inherit the unstaged create mode")
				}
				restager = reopened
			case olderSibling:
				restager = openExisting(t, ch, path)
				chmod(restager, 0o640)
				chmod(writer, 0o664)
			}
			if err := writer.Write(ctx, 0, []byte("v1")); err != nil {
				t.Fatal(err)
			}
			uploadFirst := tc.setup == landFirst || tc.setup == beforeAck
			if tc.setup == olderWriter || uploadFirst {
				chmod(writer, 0o700)
			}
			if err := writer.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			first := staged(tc.first)
			var older fs.Handle
			if (tc.setup == olderWriter || uploadFirst) && (!first.HasMode || first.Mode != 0o700) {
				t.Fatalf("first stage did not carry the writer's chmod: %+v", first)
			}
			if tc.setup == olderWriter {
				// A writable reopen also copies the old mode from this image.
				older = openAppend(t, ch, path)
			}
			if tc.setup == olderReader {
				// The older descriptor stays open after the latest chmod's owner closes.
				older = openRO(t, ch, path)
				chmod(older, 0o700)
			}
			if (tc.setup == handoff || tc.setup == olderSibling) && (!first.HasMode || first.Mode != 0o664) {
				t.Fatalf("first stage did not carry the winning chmod: %+v", first)
			}
			var sibling fs.Handle
			if restager != writer && tc.first == pendingGenCache {
				// The append fast path opens C on A's image without staging B.
				sibling = openAppend(t, ch, path)
			} else {
				sibling = openRO(t, ch, path)
			}
			chmod(sibling, 0o600)
			if m := staged(tc.first); m.ImageGen() != first.ImageGen() || !m.HasMode || m.Mode != 0o600 {
				t.Fatalf("fchmod did not update the first image: %+v", m)
			}
			if tc.closeSibling {
				release(sibling)
			}
			checkMode()
			var acknowledge func()
			if uploadFirst {
				// Cache retirement precedes the path-locked acknowledgement.
				// Exercise restaging on both sides of that boundary.
				ack := wb.uploader.OnSuccess
				if tc.setup == beforeAck {
					wb.uploader.OnSuccess = func(meta staging.WriteBackMeta, rev int64, gens StagingGens) {
						acknowledge = func() { ack(meta, rev, gens) }
					}
				}
				if err := wb.uploader.UploadSync(ctx, path); err != nil {
					t.Fatal(err)
				}
				wb.uploader.OnSuccess = ack
				if n, ok := b.Node(path); !ok || n.Mode&0o777 != 0o600 || string(n.Data) != "v1" || wb.wbCache.HasMeta(path) {
					t.Fatalf("expected first image to land at 0600 and retire, got %+v", n)
				}
				h := writebackHandleOf(writer)
				h.mu.Lock()
				if tc.setup == landFirst && (h.hasPendingMode || h.modeAppliedImage.gen != 0) {
					t.Error("landing left the writer's applied mode armed")
				}
				if tc.setup == beforeAck && (!h.isNew || h.modeAppliedImage.gen != first.ImageGen()) {
					t.Error("expected an unacknowledged create carrying the original mode")
				}
				h.mu.Unlock()
			}

			if err := restager.Write(ctx, 0, []byte("v2")); err != nil {
				t.Fatal(err)
			}
			flush := restager.Flush
			if tc.first != tc.second {
				// Interactive fsync moves even a small cache image to the queue.
				flush = restager.Sync
			}
			if err := flush(ctx); err != nil {
				t.Fatal(err)
			}
			if tc.setup == beforeAck {
				acknowledge()
				reopened, err := staging.NewWriteBackCache(wb.opts.WriteCacheDir)
				if err != nil {
					t.Fatal(err)
				}
				n, _ := b.Node(path)
				if m, ok := reopened.GetMeta(path); !ok || m.Kind != staging.PendingOverwrite || m.BaseRev != n.Rev ||
					m.BaseResourceID == "" || m.BaseResourceID != n.ResourceID || m.ResourceID != "" {
					t.Errorf("restaged create did not persist the acknowledged inode and revision: %+v, remote %+v", m, n)
				}
			}
			second := staged(tc.second)
			if tc.first == tc.second && second.ImageGen() == first.ImageGen() {
				t.Fatal("second flush did not replace the first image")
			}
			if uploadFirst {
				if second.Kind != staging.PendingOverwrite || second.HasMode {
					t.Errorf("restage should preserve remote permissions: %+v", second)
				}
			} else if !second.HasMode || second.Mode != 0o600 {
				t.Errorf("restaged mode = %+v, want 0600", second)
			}
			checkMode()
			if restager != writer && tc.second == pendingGenCache {
				// Both writers own a cache flush. Land it once before either closes.
				if err := wb.uploader.UploadSync(ctx, path); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.closeSibling {
				release(sibling)
			}
			if older != nil {
				release(older)
			}
			if restager != writer {
				release(restager)
			}
			release(writer)
			resume()
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if n, ok := b.Node(path); !ok || string(n.Data) != "v2" || n.Mode&0o777 != 0o600 {
				t.Errorf("remote file = %+v, want data %q and mode 0600", n, "v2")
			}
		})
	}
}

func TestChmodAfterStagedModeRetired(t *testing.T) {
	for _, tc := range []struct {
		name     string
		queue    bool
		byHandle bool
		truncate bool
	}{
		{name: "cache/release"},
		{name: "queue/release", queue: true},
		{name: "cache/open-fchmod", byHandle: true},
		{name: "queue/open-fchmod", queue: true, byHandle: true},
		{name: "cache/open-fchmod-after-truncate", byHandle: true, truncate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			b := testbackend.NewBackend()
			ch, wb := newUploadStack(t, b, Options{
				Policy: PolicyWriteBack, WriteCacheDir: t.TempDir(), Exclusive: !tc.byHandle,
			})
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })

			// Flush enqueues a shadow immediately. Keep it pending until
			// chmod has armed the handle, just like a cache awaiting Release.
			allowUpload := make(chan struct{})
			resume := sync.OnceFunc(func() { close(allowUpload) })
			t.Cleanup(resume)
			if tc.queue {
				wb.wbCacheMaxBytes = 1
				wb.queue.BeforeUpload = func(context.Context, string) error {
					<-allowUpload
					return nil
				}
			}
			const path, payload = "/chmod-race", "staged payload"
			flags := uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY)
			if tc.truncate {
				b.Seed(path, []byte("old"))
				flags = syscall.O_TRUNC | syscall.O_WRONLY
			}
			res, err := ch.Dispatch(ctx, &fs.Op{
				Kind: fs.OpCreate, Path: path, Flags: flags, Mode: 0o664, HasMode: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			h := res.Handle
			if err := h.Write(ctx, 0, []byte(payload)); err != nil {
				t.Fatal(err)
			}
			if err := h.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if wb.opts.Staging.Pending.HasPending(path) != tc.queue || wb.wbCache.HasMeta(path) == tc.queue {
				t.Fatal("Flush did not stage on the expected track")
			}
			if tc.truncate {
				// A prior staged chmod changes the metadata generation. The
				// payload acknowledgement must still retire the truncation.
				if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: path, Size: -1, Mode: 0o664, HasMode: true}); err != nil {
					t.Fatal(err)
				}
			}

			// Run the entire landing between unlocking h.mu and updating
			// either staged entry. The worker must still see the create mode.
			setattrs := -1
			installTestGateHook(t, wb, func(gate string) {
				if gate != "chmod:beforeStagedMode" {
					return
				}
				if !tc.byHandle {
					if err := h.Release(ctx); err != nil {
						t.Fatal(err)
					}
				} else if !tc.queue {
					wb.uploader.Submit(path)
				}
				resume()
				if err := wb.queue.WaitIdle(ctx); err != nil {
					t.Fatal(err)
				}
				if err := wb.uploader.WaitIdle(ctx); err != nil {
					t.Fatal(err)
				}
				if n, ok := b.Node(path); !ok || n.Mode&0o777 != 0o664 || wb.hasPendingLocalState(path) {
					t.Fatalf("expected retired staging and remote mode 0664, got %+v", n)
				}
				setattrs = b.Requests()["POST /v2/meta/setattr"]
			})
			op := &fs.Op{Kind: fs.OpSetAttr, Path: path, Size: -1, Mode: 0o444, HasMode: true}
			if tc.byHandle {
				op.Handle = h
			}
			got, err := ch.Dispatch(ctx, op)
			if err != nil {
				t.Fatal(err)
			}
			if setattrs < 0 {
				t.Fatal("chmod bypassed the staged mode update")
			}
			if got.Attr == nil || got.Attr.Mode&0o777 != 0o444 || got.Attr.Size != int64(len(payload)) {
				t.Fatalf("chmod attr = %+v, want mode 0444 and size %d", got.Attr, len(payload))
			}
			if tc.byHandle {
				if b.Requests()["POST /v2/meta/setattr"] != setattrs+1 {
					t.Error("expected fchmod to target the uploaded inode")
				}
				bh := writebackHandleOf(h)
				bh.mu.Lock()
				pending := bh.hasPendingMode
				bh.mu.Unlock()
				if pending {
					t.Error("fchmod left a pending mode on the clean handle")
				}
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if n, ok := b.Node(path); !ok || n.Mode&0o777 != 0o444 || string(n.Data) != payload {
				t.Errorf("remote file = %+v, want mode 0444 and data %q", n, payload)
			}
		})
	}
}

func TestChmodDuringParentRenameAndReuse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		queue    bool
		moved    bool
		pathname bool
		sibling  bool
		reopen   bool
		external bool
	}{
		{name: "cache/landed"},
		{name: "cache/moved", moved: true},
		{name: "cache/reopened", moved: true, reopen: true},
		{name: "cache/sibling", moved: true, sibling: true},
		{name: "queue/landed", queue: true},
		{name: "queue/moved", queue: true, moved: true},
		{name: "queue/reopened", queue: true, moved: true, reopen: true},
		{name: "queue/sibling", queue: true, moved: true, sibling: true},
		{name: "cache/pathname", moved: true, pathname: true},
		{name: "queue/pathname", queue: true, moved: true, pathname: true},
		{name: "cache/external-replacement", external: true},
		{name: "queue/external-replacement", queue: true, external: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const old, dst = "/d/a", "/d2/a"
			b := testbackend.NewBackend()
			b.SeedDir("/d", 0o755)
			var ch *fs.Chain
			var wb *Writeback
			if tc.queue {
				ch, wb = newUploadStack(t, b, Options{Policy: PolicyWriteBack, WriteCacheDir: t.TempDir()})
				wb.wbCacheMaxBytes = 1
			} else {
				// Without a queue, directory rename moves cached descendants
				// instead of synchronously landing them before the RPC.
				ch, wb, _ = newWriteCacheStack(t, PolicyWriteBack, b)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			allowFirst, allowRest := make(chan struct{}), make(chan struct{})
			resumeFirst := sync.OnceFunc(func() { close(allowFirst) })
			resumeRest := sync.OnceFunc(func() { close(allowRest) })
			t.Cleanup(resumeFirst)
			t.Cleanup(resumeRest)
			if tc.queue {
				wb.queue.BeforeUpload = func(ctx context.Context, _ string) error {
					select {
					case <-allowFirst:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
			stage := func(payload string, mode uint32) fs.Handle {
				t.Helper()
				h := createModeFile(t, ch, old, mode)
				if err := h.Write(ctx, 0, []byte(payload)); err != nil {
					t.Fatal(err)
				}
				if err := h.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				if meta, track := wb.pendingMetaTrack(old); meta == nil || (track == pendingGenQueue) != tc.queue {
					t.Fatalf("unexpected staging at %s: %+v, track %d", old, meta, track)
				}
				return h
			}
			openReader := func() fs.Handle {
				t.Helper()
				res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: old, Flags: syscall.O_RDONLY})
				if err != nil {
					t.Fatal(err)
				}
				return res.Handle
			}
			var reader fs.Handle
			if tc.sibling {
				b.Seed(old, []byte("base"))
				reader = openReader()
			}
			a := stage("original A", 0o664)
			if tc.reopen {
				reader = openReader()
			}
			op := &fs.Op{Kind: fs.OpSetAttr, Path: old, Size: -1, Mode: 0o444, HasMode: true}
			if reader != nil {
				op.Handle = reader
			} else if !tc.pathname {
				op.Handle = a
			}
			var replacement fs.Handle
			installTestGateHook(t, wb, func(gate string) {
				if gate != "chmod:beforeStagedMode" {
					return
				}
				if tc.queue {
					// Rename drains queued children. Leave A's shadow and
					// pending entry for the descendant transfer to re-enqueue.
					if tc.moved {
						if err := wb.queue.CancelPathPreserveLocal(old); err != nil {
							t.Fatal(err)
						}
					}
					resumeFirst()
					if err := wb.queue.WaitIdle(ctx); err != nil {
						t.Fatal(err)
					}
					// Park the next workers BEFORE they take the path locks
					// that rename needs to finish checking the old subtree.
					wb.queue.PathLock = func(path string) func() {
						<-allowRest
						return wb.pathLocks.lock(path)
					}
				} else if !tc.moved {
					if err := wb.uploader.UploadSync(ctx, old); err != nil {
						t.Fatal(err)
					}
				}
				if tc.external {
					// Another mount moves A. Its descriptor still has the
					// old path, so rechecking h.path alone cannot protect B.
					b.SeedDir("/d2", 0o755)
					b.SeedHardlink(old, dst)
					b.Remove(old)
				} else if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/d", Path2: "/d2"}); err != nil {
					t.Fatal(err)
				}
				if wb.hasPendingLocalState(old) || wb.hasPendingLocalState(dst) != tc.moved {
					t.Fatal("rename did not leave the expected staged image")
				}
				if !tc.moved {
					if n, ok := b.Node(dst); !ok || n.Mode&0o777 != 0o664 {
						t.Fatalf("expected A to land with its create mode, got %+v", n)
					}
				}
				if !tc.external {
					b.SeedDir("/d", 0o755)
				}
				replacement = stage("replacement B", 0o600)
			})
			if _, err := ch.Dispatch(ctx, op); err != nil {
				t.Fatal(err)
			}
			if replacement == nil {
				t.Fatal("chmod bypassed the staged mode gate")
			}
			wantA, wantB := uint32(0o444), uint32(0o600)
			if tc.pathname {
				wantA, wantB = 0o664, 0o444
				h := writebackHandleOf(a)
				h.mu.Lock()
				seq := h.modeSeq
				h.mu.Unlock()
				if seq != 0 {
					t.Error("pathname chmod modified the moved handle")
				}
			}
			if m, ok := wb.pendingMeta(old); !ok || !m.HasMode || m.Mode != wantB {
				t.Fatalf("B's staged mode = %+v, want %04o", m, wantB)
			}
			if tc.moved {
				if m, ok := wb.pendingMeta(dst); !ok || !m.HasMode || m.Mode != wantA {
					t.Fatalf("A's staged mode = %+v, want %04o", m, wantA)
				}
			}
			resumeRest()
			if reader != nil {
				if err := reader.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			for _, h := range []fs.Handle{replacement, a} {
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if n, ok := b.Node(dst); !ok || n.Mode&0o777 != wantA || string(n.Data) != "original A" {
				t.Errorf("%s = %+v, want A with mode %04o", dst, n, wantA)
			}
			if n, ok := b.Node(old); !ok || n.Mode&0o777 != wantB || string(n.Data) != "replacement B" {
				t.Errorf("%s = %+v, want B with mode %04o", old, n, wantB)
			}
		})
	}
}

func TestPathnameTruncateRechecksLiveDirtySiblingAfterReleaseWait(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/sib.txt", []byte("seed"))
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	// Handle A opens and writes 6 unflushed bytes.
	resA, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/sib.txt", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatalf("open A: %v", err)
	}
	if err := resA.Handle.Write(ctx, 0, []byte("abcdef")); err != nil {
		t.Fatalf("write A: %v", err)
	}
	// Handle B opens cleanly afterward and now owns w.live["/sib.txt"].
	resB, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/sib.txt", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatalf("open B: %v", err)
	}

	// Pause bhB inside bhB.inner.Release(ctx) — deterministically holding
	// execution right after finishWritebackClose() so untrackAndLast MUST have
	// promoted sibling A BEFORE releaseDone closed.
	bhB := writebackHandleOf(resB.Handle)
	if bhB == nil {
		t.Fatal("expected *bufferingHandle for B")
	}
	enteredInner := make(chan struct{})
	allowInner := make(chan struct{})
	var enterOnce, allowOnce sync.Once
	unblockInner := func() { allowOnce.Do(func() { close(allowInner) }) }
	t.Cleanup(unblockInner)

	bhB.mu.Lock()
	bhB.inner = releaseBlockingHandle{
		Handle: bhB.inner,
		onRelease: func() {
			enterOnce.Do(func() { close(enteredInner) })
			<-allowInner
		},
	}
	bhB.releasing = true
	bhB.releaseDone = make(chan struct{})
	bhB.mu.Unlock()

	truncDone := make(chan error, 1)
	go func() {
		_, terr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/sib.txt", Size: 2})
		truncDone <- terr
	}()

	relBDone := make(chan error, 1)
	go func() {
		relBDone <- resB.Handle.Release(ctx)
	}()

	// Wait until B has passed finishWritebackClose() and is paused inside
	// inner.Release; truncate MUST wake up, see promoted sibling A, and
	// truncate A's live buffer before inner.Release even resumes.
	select {
	case <-enteredInner:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for B to enter inner.Release")
	}

	select {
	case terr := <-truncDone:
		if terr != nil {
			t.Fatalf("pathname truncate(2): %v", terr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pathname truncate(2) blocked behind inner.Release")
	}

	buf := make([]byte, 8)
	n, err := resA.Handle.Read(ctx, 0, buf)
	if err != nil {
		t.Fatalf("read A after truncate: %v", err)
	}
	if got := string(buf[:n]); got != "ab" {
		t.Errorf("live sibling A read = %q, want %q", got, "ab")
	}

	unblockInner()
	if err := <-relBDone; err != nil {
		t.Fatalf("release B: %v", err)
	}
	if err := resA.Handle.Release(ctx); err != nil {
		t.Fatalf("release A: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if node, ok := b.Node("/sib.txt"); !ok || string(node.Data) != "ab" {
		t.Errorf("remote /sib.txt = (ok=%v, data=%q), want %q", ok, string(node.Data), "ab")
	}
}

func TestPathnameChmodLookupAndUtimeSurvivingNewSiblingWhileInnerReleasePaused(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	// Handle A creates an unlanded isNew file and writes 5 bytes without flushing.
	resA, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/sib-new.txt",
		Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_RDWR),
		Mode:    0o644,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("create A: %v", err)
	}
	if err := resA.Handle.Write(ctx, 0, []byte("hello")); err != nil {
		t.Fatalf("write A: %v", err)
	}

	// Handle B reopens the still-unlanded file cleanly and takes over w.live["/sib-new.txt"].
	resB, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/sib-new.txt",
		Flags: uint32(syscall.O_RDWR),
	})
	if err != nil {
		t.Fatalf("open B: %v", err)
	}
	bhB := writebackHandleOf(resB.Handle)
	if bhB == nil {
		t.Fatal("expected *bufferingHandle for B")
	}

	enteredInner := make(chan struct{})
	allowInner := make(chan struct{})
	var enterOnce, allowOnce sync.Once
	unblockInner := func() { allowOnce.Do(func() { close(allowInner) }) }
	t.Cleanup(unblockInner)

	bhB.mu.Lock()
	bhB.inner = releaseBlockingHandle{
		Handle: bhB.inner,
		onRelease: func() {
			enterOnce.Do(func() { close(enteredInner) })
			<-allowInner
		},
	}
	bhB.mu.Unlock()

	relBDone := make(chan error, 1)
	go func() {
		relBDone <- resB.Handle.Release(ctx)
	}()

	// Wait until B has finished finishWritebackClose() and is paused inside
	// inner.Release; sibling A must already be promoted into w.live.
	select {
	case <-enteredInner:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for B to enter inner.Release")
	}

	// 1. Pathname chmod must attach to surviving unlanded sibling A (not remote ENOENT).
	chmodRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/sib-new.txt",
		Size:    -1,
		Mode:    0o600,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("pathname chmod while inner.Release paused: %v", err)
	}
	if chmodRes.Attr == nil || chmodRes.Attr.Size != 5 || chmodRes.Attr.Mode&0o777 != 0o600 {
		t.Errorf("pathname chmod attr = %+v, want Size=5 Mode=0600", chmodRes.Attr)
	}

	// 2. Lookup and GetAttr must see surviving unlanded sibling A (never ENOENT).
	for _, kind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
		getRes, gerr := ch.Dispatch(ctx, &fs.Op{Kind: kind, Path: "/sib-new.txt"})
		if gerr != nil {
			t.Fatalf("%v while inner.Release paused: %v", kind, gerr)
		}
		if getRes.Attr == nil || getRes.Attr.Size != 5 || getRes.Attr.Mode&0o777 != 0o600 {
			t.Errorf("%v attr = %+v, want Size=5 Mode=0600", kind, getRes.Attr)
		}
	}

	// 3. Pure-timestamp SetAttr must also resolve against surviving sibling A.
	utimeRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpSetAttr,
		Path:  "/sib-new.txt",
		Size:  -1,
		Mtime: time.Unix(1700000000, 0),
	})
	if err != nil {
		t.Fatalf("utime while inner.Release paused: %v", err)
	}
	if utimeRes.Attr == nil || utimeRes.Attr.Size != 5 || utimeRes.Attr.Mode&0o777 != 0o600 {
		t.Errorf("utime attr = %+v, want Size=5 Mode=0600", utimeRes.Attr)
	}

	unblockInner()
	if err := <-relBDone; err != nil {
		t.Fatalf("release B: %v", err)
	}
	if err := resA.Handle.Release(ctx); err != nil {
		t.Fatalf("release A: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	node, ok := b.Node("/sib-new.txt")
	if !ok {
		t.Fatal("remote /sib-new.txt missing after Drain")
	}
	if string(node.Data) != "hello" || node.Mode&0o777 != 0o600 {
		t.Errorf("remote /sib-new.txt = (data=%q, mode=%o), want (%q, 0600)", string(node.Data), node.Mode&0o777, "hello")
	}
}

func TestPureTimestampSetAttrUsesStagingPendingMode(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/staged-mode.txt", []byte("seed"))
	b.SetNodeMode("/staged-mode.txt", 0o644)
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	// Open an existing file cleanly (no pendingMode on handle, wbCache has no entry).
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/staged-mode.txt",
		Flags: uint32(syscall.O_RDWR),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		_ = res.Handle.Release(ctx)
	})

	// Stage a deferred chmod (0600) in Staging.Pending only (leaving wbCache empty).
	if wb.opts.Staging == nil || wb.opts.Staging.Pending == nil {
		t.Fatal("expected Staging.Pending to be configured")
	}
	if _, err := wb.opts.Staging.Pending.PutWithBaseRevAndMode("/staged-mode.txt", 4, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatalf("Staging.Pending.PutWithBaseRevAndMode: %v", err)
	}

	utimeRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpSetAttr,
		Path:  "/staged-mode.txt",
		Size:  -1,
		Mtime: time.Unix(1700000000, 0),
	})
	if err != nil {
		t.Fatalf("OpSetAttr(mtime): %v", err)
	}
	if utimeRes.Attr == nil || utimeRes.Attr.Mode&0o777 != 0o600 {
		t.Errorf("OpSetAttr(mtime) attr = %+v, want Mode=0600 from Staging.Pending", utimeRes.Attr)
	}
}

func TestPathnameChmodWaitReleaseRespectsContextCancel(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/cancel.txt",
		Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:    0o644,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("OpCreate: %v", err)
	}
	bh := writebackHandleOf(res.Handle)
	if bh == nil {
		t.Fatal("expected *bufferingHandle")
	}
	done := make(chan struct{})
	bh.mu.Lock()
	bh.releasing = true
	bh.releaseDone = done
	bh.mu.Unlock()
	t.Cleanup(func() {
		close(done)
		wb.untrackAndLast(bh)
	})

	cctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	_, err = ch.Dispatch(cctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/cancel.txt",
		Size:    -1,
		Mode:    0o444,
		HasMode: true,
	})
	if err == nil {
		t.Fatal("expected cancellation error while release is blocked, got nil")
	}
}
