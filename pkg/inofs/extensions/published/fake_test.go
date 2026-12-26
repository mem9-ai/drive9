package published

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

var (
	errFakeStart  = errors.New("fake branch start failed")
	errFakeLookup = errors.New("fake branch lookup failed after pin")
)

type recordingPinner struct {
	mu         sync.Mutex
	pins       map[uint64]int
	underflows int
}

func newRecordingPinner() *recordingPinner {
	return &recordingPinner{pins: make(map[uint64]int)}
}

func (p *recordingPinner) PinIno(ino uint64) {
	if p == nil || ino == 0 {
		return
	}
	p.mu.Lock()
	p.pins[ino]++
	p.mu.Unlock()
}

func (p *recordingPinner) UnpinIno(ino uint64) {
	if p == nil || ino == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pins[ino] <= 0 {
		p.underflows++
		return
	}
	p.pins[ino]--
	if p.pins[ino] == 0 {
		delete(p.pins, ino)
	}
}

func (p *recordingPinner) TryPinIno(ino uint64) bool {
	if p == nil || ino == 0 {
		return false
	}
	p.PinIno(ino)
	return true
}

func (p *recordingPinner) count(ino uint64) int {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pins[ino]
}

func (p *recordingPinner) total() int {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, c := range p.pins {
		n += c
	}
	return n
}

type fdFile struct {
	ino          uint64
	fd           uintptr
	inner        inofs.File
	releaseCalls atomic.Int32
	onRelease    func()
}

var (
	_ inofs.File              = (*fdFile)(nil)
	_ inofs.BackingFDProvider = (*fdFile)(nil)
)

func (f *fdFile) Ino() uint64 {
	if f.inner != nil {
		return f.inner.Ino()
	}
	return f.ino
}

func (f *fdFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	if f.inner == nil {
		return 0, nil
	}
	return f.inner.ReadAt(ctx, off, dst)
}

func (f *fdFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if f.inner == nil {
		return len(data), nil
	}
	return f.inner.WriteAt(ctx, off, data)
}

func (f *fdFile) Flush(ctx context.Context) error {
	if f.inner == nil {
		return nil
	}
	return f.inner.Flush(ctx)
}

func (f *fdFile) Fsync(ctx context.Context, dataSync bool) error {
	if f.inner == nil {
		return nil
	}
	return f.inner.Fsync(ctx, dataSync)
}

func (f *fdFile) Release(ctx context.Context) error {
	f.releaseCalls.Add(1)
	if f.onRelease != nil {
		f.onRelease()
	}
	if f.inner == nil {
		return nil
	}
	return f.inner.Release(ctx)
}

func (f *fdFile) BackingFD() (uintptr, bool) {
	if f.fd == 0 {
		return 0, false
	}
	return f.fd, true
}

type testOnlyCapability interface {
	TestOnly()
}

type fakeMain struct {
	inofs.BaseFS
	mem              *inofs.MemFS
	pinner           *recordingPinner
	startCalls       atomic.Int32
	stopCalls        atomic.Int32
	openFD           uintptr
	createFD         uintptr
	fileReleases     atomic.Int32
	lookupCalls      atomic.Int32
	getAttrCalls     atomic.Int32
	rootGetAttrCalls atomic.Int32
	readDirCalls     atomic.Int32
	readDirPageCalls atomic.Int32
	readDirPageHook  func(context.Context, uint64, string, int) (inofs.DirPage, error)
}

var (
	_ inofs.Filesystem     = (*fakeMain)(nil)
	_ inofs.InodePinner    = (*fakeMain)(nil)
	_ inofs.TryInodePinner = (*fakeMain)(nil)
	_ inofs.NodeIDResolver = (*fakeMain)(nil)
	_ testOnlyCapability   = (*fakeMain)(nil)
)

func newFakeMain() *fakeMain {
	mem := inofs.NewMemFS()
	return &fakeMain{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
		pinner: newRecordingPinner(),
	}
}

func (f *fakeMain) Start(context.Context) error {
	f.startCalls.Add(1)
	return nil
}

func (f *fakeMain) Stop(context.Context) error {
	f.stopCalls.Add(1)
	return nil
}

func (f *fakeMain) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	f.lookupCalls.Add(1)
	attr, err := f.mem.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	if receipt := inofs.LookupPinFrom(ctx); receipt != nil && attr.Ino > inofs.RootIno {
		f.pinner.PinIno(attr.Ino)
		receipt.RecordPinned(attr.Ino)
	}
	return attr, nil
}

func (f *fakeMain) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	f.getAttrCalls.Add(1)
	if ino == inofs.RootIno {
		f.rootGetAttrCalls.Add(1)
	}
	return f.mem.GetAttr(ctx, ino)
}

func (f *fakeMain) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	f.readDirCalls.Add(1)
	return f.mem.ReadDir(ctx, ino)
}

func (f *fakeMain) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	f.readDirPageCalls.Add(1)
	if f.readDirPageHook != nil {
		return f.readDirPageHook(ctx, ino, cursor, limit)
	}
	entries, err := f.mem.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	start, _ := strconv.Atoi(cursor)
	if start < 0 {
		start = 0
	}
	if start > len(entries) {
		start = len(entries)
	}
	end := len(entries)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	next := ""
	if end < len(entries) {
		next = strconv.Itoa(end)
	}
	return inofs.DirPage{Entries: entries[start:end], NextCursor: next}, nil
}

func (f *fakeMain) PinIno(ino uint64)   { f.pinner.PinIno(ino) }
func (f *fakeMain) UnpinIno(ino uint64) { f.pinner.UnpinIno(ino) }

func (f *fakeMain) TryPinIno(ino uint64) bool {
	if ino == inofs.RootIno {
		return true
	}
	if _, err := f.mem.GetAttr(context.Background(), ino); err != nil {
		return false
	}
	f.pinner.PinIno(ino)
	return true
}

func (f *fakeMain) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	inner, err := f.mem.Open(ctx, ino, flags)
	if err != nil {
		return nil, err
	}
	return &fdFile{
		ino:       ino,
		fd:        f.openFD,
		inner:     inner,
		onRelease: func() { f.fileReleases.Add(1) },
	}, nil
}

func (f *fakeMain) Create(ctx context.Context, parent uint64, name string, mode, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, inner, err := f.mem.Create(ctx, parent, name, mode, flags)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	fd := f.createFD
	return attr, &fdFile{
		ino:       attr.Ino,
		fd:        fd,
		inner:     inner,
		onRelease: func() { f.fileReleases.Add(1) },
	}, nil
}

func (f *fakeMain) ResolveNodeID(ino uint64) (string, bool) {
	if ino == 0 {
		return "", false
	}
	return fmt.Sprintf("main:%d", ino), true
}

func (f *fakeMain) InternNodeID(context.Context, string) (uint64, error) {
	return 0, inofs.ErrNotFound
}

func (f *fakeMain) TestOnly() {}

type fakeBranch struct {
	inofs.BaseFS
	mem        *inofs.MemFS
	pinner     *recordingPinner
	nodePrefix string
	openFD     uintptr

	startCalls   atomic.Int32
	stopCalls    atomic.Int32
	failStarts   atomic.Int32
	fileReleases atomic.Int32

	startEntered chan struct{}
	startGate    chan struct{}
	startOnce    sync.Once
	stopEntered  chan struct{}
	stopGate     chan struct{}
	stopOnce     sync.Once
	onStop       func()

	failLookupAfterPin atomic.Bool
}

var (
	_ inofs.Filesystem     = (*fakeBranch)(nil)
	_ inofs.InodePinner    = (*fakeBranch)(nil)
	_ inofs.TryInodePinner = (*fakeBranch)(nil)
	_ inofs.NodeIDResolver = (*fakeBranch)(nil)
)

func newFakeBranch() *fakeBranch {
	mem := inofs.NewMemFS()
	return &fakeBranch{
		BaseFS:     inofs.BaseFS{Inner: mem},
		mem:        mem,
		pinner:     newRecordingPinner(),
		nodePrefix: "b",
		openFD:     77,
	}
}

func (f *fakeBranch) Start(ctx context.Context) error {
	n := f.startCalls.Add(1)
	if n == 1 && f.startEntered != nil {
		f.startOnce.Do(func() { close(f.startEntered) })
	}
	if n == 1 && f.startGate != nil {
		select {
		case <-f.startGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.failStarts.Add(-1) >= 0 {
		return errFakeStart
	}
	return nil
}

func (f *fakeBranch) Stop(ctx context.Context) error {
	f.stopCalls.Add(1)
	if f.stopEntered != nil {
		f.stopOnce.Do(func() { close(f.stopEntered) })
	}
	if f.onStop != nil {
		f.onStop()
	}
	if f.stopGate != nil {
		select {
		case <-f.stopGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (f *fakeBranch) PinIno(ino uint64)   { f.pinner.PinIno(ino) }
func (f *fakeBranch) UnpinIno(ino uint64) { f.pinner.UnpinIno(ino) }

func (f *fakeBranch) TryPinIno(ino uint64) bool {
	if ino == inofs.RootIno {
		return true
	}
	if _, err := f.mem.GetAttr(context.Background(), ino); err != nil {
		return false
	}
	f.pinner.PinIno(ino)
	return true
}

func (f *fakeBranch) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if name == "." {
		return f.mem.GetAttr(ctx, parent)
	}
	if name == ".." {
		parentIno, ok := f.parentOf(parent)
		if !ok {
			return inofs.Attr{}, inofs.ErrStale
		}
		return f.mem.GetAttr(ctx, parentIno)
	}
	attr, err := f.mem.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	if receipt := inofs.LookupPinFrom(ctx); receipt != nil && attr.Ino > inofs.RootIno {
		f.pinner.PinIno(attr.Ino)
		receipt.RecordPinned(attr.Ino)
	}
	if f.failLookupAfterPin.Swap(false) {
		return inofs.Attr{}, errFakeLookup
	}
	return attr, nil
}

func (f *fakeBranch) parentOf(ino uint64) (uint64, bool) {
	if ino == inofs.RootIno {
		return inofs.RootIno, true
	}
	var find func(dir uint64, visited map[uint64]bool) (uint64, bool)
	find = func(dir uint64, visited map[uint64]bool) (uint64, bool) {
		if visited[dir] {
			return 0, false
		}
		visited[dir] = true
		entries, err := f.mem.ReadDir(context.Background(), dir)
		if err != nil {
			return 0, false
		}
		for _, entry := range entries {
			if entry.Name == "." || entry.Name == ".." {
				continue
			}
			if entry.Ino == ino {
				return dir, true
			}
			if entry.Kind == inofs.KindDir {
				if found, ok := find(entry.Ino, visited); ok {
					return found, true
				}
			}
		}
		return 0, false
	}
	return find(inofs.RootIno, make(map[uint64]bool))
}

func (f *fakeBranch) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	inner, err := f.mem.Open(ctx, ino, flags)
	if err != nil {
		return nil, err
	}
	return &fdFile{
		ino:       ino,
		fd:        f.openFD,
		inner:     inner,
		onRelease: func() { f.fileReleases.Add(1) },
	}, nil
}

func (f *fakeBranch) Create(ctx context.Context, parent uint64, name string, mode, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, inner, err := f.mem.Create(ctx, parent, name, mode, flags)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	return attr, &fdFile{ino: attr.Ino, fd: f.openFD, inner: inner, onRelease: func() { f.fileReleases.Add(1) }}, nil
}

func (f *fakeBranch) ResolveNodeID(ino uint64) (string, bool) {
	if ino == 0 {
		return "", false
	}
	if ino == inofs.RootIno {
		return "root", true
	}
	return fmt.Sprintf("%s:%d", f.nodePrefix, ino), true
}

func (f *fakeBranch) InternNodeID(context.Context, string) (uint64, error) {
	return 0, inofs.ErrNotFound
}

func seedFile(t *testing.T, mem *inofs.MemFS, parent uint64, name, contents string) inofs.Attr {
	t.Helper()
	ctx := context.Background()
	attr, fh, err := mem.Create(ctx, parent, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	if contents != "" {
		if _, err := fh.WriteAt(ctx, 0, []byte(contents)); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := fh.Release(ctx); err != nil {
		t.Fatalf("release %s: %v", name, err)
	}
	return attr
}

func newTestRouter(t *testing.T, main inofs.Filesystem, mutate func(*Config), branches ...*fakeBranch) *Router {
	t.Helper()
	var next atomic.Int32
	cfg := Config{
		Main: main,
		newBranch: func(spec TargetSpec) (inofs.Filesystem, error) {
			i := int(next.Add(1) - 1)
			if i >= len(branches) {
				return nil, fmt.Errorf("unexpected target %s generation %d", spec.FSID, spec.Generation)
			}
			return branches[i], nil
		},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("published.New: %v", err)
	}
	t.Cleanup(func() { _ = r.Stop(context.Background()) })
	return r
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

type mappingView struct {
	branch       uint64
	kernelPins   int
	openRefs     int
	branchPinned bool
	targetRefs   int
	retired      bool
}

func inspectMapping(r *Router, global uint64) (mappingView, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.byGlobal[global]
	if m == nil {
		return mappingView{}, false
	}
	return mappingView{
		branch:       m.branch,
		kernelPins:   m.kernelPins,
		openRefs:     m.openRefs,
		branchPinned: m.branchPinned,
		targetRefs:   m.target.refs,
		retired:      m.target.retired,
	}, true
}

func inspectTarget(r *Router, t *Target) (refs int, retired, closing, started bool) {
	r.mu.Lock()
	refs = t.refs
	retired = t.retired
	r.mu.Unlock()
	t.startMu.Lock()
	started = t.started
	t.startMu.Unlock()
	closing = t.closing.Load()
	return
}
