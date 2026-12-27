package published

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

func TestInodeAllocationHardlinkGenerationRootAndSynthetic(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	branches := []*fakeBranch{newFakeBranch(), newFakeBranch(), newFakeBranch()}
	for _, branch := range branches {
		fileAttr := seedFile(t, branch.mem, inofs.RootIno, "a.txt", "alpha")
		if _, err := branch.mem.Link(ctx, fileAttr.Ino, inofs.RootIno, "alias.txt"); err != nil {
			t.Fatalf("Link alias: %v", err)
		}
	}
	r := newTestRouter(t, main, nil, branches...)

	t1, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget t1: %v", err)
	}
	if t1.FSID() != "drive_a" || t1.Generation() == 0 {
		t.Fatalf("t1 identity = fsid:%q gen:%d", t1.FSID(), t1.Generation())
	}
	if err := r.ActivateTarget(t1); err != nil {
		t.Fatalf("ActivateTarget t1: %v", err)
	}

	rootGlobal, rootMap, err := r.internBranchAttr(t1, inofs.Attr{
		Ino:      inofs.RootIno,
		Kind:     inofs.KindDir,
		Mode:     0o755,
		Nlink:    2,
		Revision: 1,
	}, nil)
	if err != nil {
		t.Fatalf("intern target root: %v", err)
	}
	if !inofs.IsPublishedIno(rootGlobal.Ino) || rootGlobal.Ino == inofs.RootIno {
		t.Fatalf("published root ino = %d, want Published partition and not root 1", rootGlobal.Ino)
	}
	if rootMap.branch != inofs.RootIno {
		t.Fatalf("root mapping branch ino = %d, want %d", rootMap.branch, inofs.RootIno)
	}

	first, err := r.lookupInTarget(ctx, t1, inofs.RootIno, "a.txt")
	if err != nil {
		t.Fatalf("lookup a.txt: %v", err)
	}
	alias, err := r.lookupInTarget(ctx, t1, inofs.RootIno, "alias.txt")
	if err != nil {
		t.Fatalf("lookup alias.txt: %v", err)
	}
	if first.Ino != alias.Ino {
		t.Fatalf("hardlink inos differ: %d vs %d", first.Ino, alias.Ino)
	}
	if !inofs.IsPublishedIno(first.Ino) || first.Ino == rootGlobal.Ino {
		t.Fatalf("file ino = %d, want Published ino distinct from root %d", first.Ino, rootGlobal.Ino)
	}

	synth1, _, err := r.internSynthetic(nil, t1, "/deps", inofs.Attr{Kind: inofs.KindDir, Mode: 0o555, Nlink: 2})
	if err != nil {
		t.Fatalf("intern synthetic: %v", err)
	}
	synthAgain, _, err := r.internSynthetic(nil, t1, "/deps", inofs.Attr{Kind: inofs.KindDir, Mode: 0o555, Nlink: 2})
	if err != nil {
		t.Fatalf("re-intern synthetic: %v", err)
	}
	if synth1.Ino != synthAgain.Ino || !inofs.IsPublishedIno(synth1.Ino) || synth1.Ino == inofs.RootIno {
		t.Fatalf("synthetic mapping = %d / %d, want stable Published ino", synth1.Ino, synthAgain.Ino)
	}

	t2, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget t2: %v", err)
	}
	if t2.Generation() <= t1.Generation() {
		t.Fatalf("t2 generation %d <= t1 generation %d", t2.Generation(), t1.Generation())
	}
	if err := r.ActivateTarget(t2); err != nil {
		t.Fatalf("ActivateTarget t2: %v", err)
	}
	if got := r.ActiveTarget(); got != t2 {
		t.Fatalf("ActiveTarget = %p, want t2 %p", got, t2)
	}
	if refs, retired, _, _ := inspectTarget(r, t1); !retired || refs != 0 {
		t.Fatalf("t1 after replace: refs=%d retired=%v, want 0/true", refs, retired)
	}

	second, err := r.lookupInTarget(ctx, t2, inofs.RootIno, "a.txt")
	if err != nil {
		t.Fatalf("lookup a.txt on t2: %v", err)
	}
	if second.Ino == first.Ino || !inofs.IsPublishedIno(second.Ino) {
		t.Fatalf("new target reused/leaked ino: old=%d new=%d", first.Ino, second.Ino)
	}
	synth2, _, err := r.internSynthetic(nil, t2, "/deps", inofs.Attr{Kind: inofs.KindDir, Mode: 0o555, Nlink: 2})
	if err != nil {
		t.Fatalf("intern synthetic t2: %v", err)
	}
	if synth2.Ino == synth1.Ino {
		t.Fatalf("synthetic ino reused across targets: %d", synth2.Ino)
	}

	t3, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget t3: %v", err)
	}
	if err := r.ActivateTarget(t3); err != nil {
		t.Fatalf("ActivateTarget t3: %v", err)
	}
	third, err := r.lookupInTarget(ctx, t3, inofs.RootIno, "a.txt")
	if err != nil {
		t.Fatalf("lookup a.txt on t3: %v", err)
	}
	if third.Ino == first.Ino || third.Ino == second.Ino {
		t.Fatalf("retired inode was reused: first=%d second=%d third=%d", first.Ino, second.Ino, third.Ino)
	}
}

func TestMappingEvictionReleasesBranchPinAndSkipsPinned(t *testing.T) {
	ctx := context.Background()
	branch := newFakeBranch()
	for _, name := range []string{"a", "b", "c", "d"} {
		seedFile(t, branch.mem, inofs.RootIno, name, name)
	}
	r := newTestRouter(t, newFakeMain(), func(cfg *Config) {
		cfg.MaxTrackedInodes = 2
	}, branch)
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	if err := r.ActivateTarget(target); err != nil {
		t.Fatalf("ActivateTarget: %v", err)
	}

	lookup := func(name string) (inofs.Attr, uint64) {
		t.Helper()
		attr, err := r.lookupInTarget(ctx, target, inofs.RootIno, name)
		if err != nil {
			t.Fatalf("lookup %s: %v", name, err)
		}
		m, ok := inspectMapping(r, attr.Ino)
		if !ok {
			t.Fatalf("mapping for %s (%d) missing", name, attr.Ino)
		}
		return attr, m.branch
	}

	a, aBranch := lookup("a")
	r.PinIno(a.Ino)
	b1, bBranch := lookup("b")
	_, cBranch := lookup("c")

	if _, ok := inspectMapping(r, b1.Ino); ok {
		t.Fatalf("unpinned oldest mapping b (%d) was not evicted", b1.Ino)
	}
	if got := branch.pinner.count(bBranch); got != 0 {
		t.Fatalf("evicted mapping leaked branch pin: %d", got)
	}
	if got := branch.pinner.count(aBranch); got != 1 {
		t.Fatalf("pinned mapping a branch pins = %d, want 1", got)
	}
	if got := branch.pinner.count(cBranch); got != 1 {
		t.Fatalf("mapping c branch pins = %d, want 1", got)
	}
	if r.TryPinIno(b1.Ino) {
		t.Fatalf("TryPinIno(%d) succeeded for evicted mapping", b1.Ino)
	}
	if _, ok := inspectMapping(r, b1.Ino); ok {
		t.Fatal("TryPinIno allocated a new mapping for an evicted inode")
	}

	r.UnpinIno(a.Ino)
	b2, _ := lookup("b")
	if b2.Ino == b1.Ino {
		t.Fatalf("re-interned evicted branch inode reused global ino %d", b2.Ino)
	}
	if _, ok := inspectMapping(r, a.Ino); ok {
		t.Fatalf("now-unpinned mapping a (%d) was not evicted", a.Ino)
	}
	if got := branch.pinner.count(aBranch); got != 0 {
		t.Fatalf("evicted mapping a branch pin count = %d, want 0", got)
	}
	if _, err := r.lookupInTarget(ctx, target, inofs.RootIno, "c"); err != nil {
		t.Fatalf("re-lookup c: %v", err)
	}
	if got := branch.pinner.count(cBranch); got != 1 {
		t.Fatalf("duplicate lookup accumulated branch pins: %d, want 1", got)
	}

	var count int
	r.mu.Lock()
	for _, m := range r.byGlobal {
		if m.target == target {
			count++
		}
	}
	r.mu.Unlock()
	if count > 2 {
		t.Fatalf("target mapping count = %d, want <= 2", count)
	}
}

func TestLookupReceiptHandoffBranchPinsAndRetiredTryPin(t *testing.T) {
	ctx := context.Background()
	branch := newFakeBranch()
	fileAttr := seedFile(t, branch.mem, inofs.RootIno, "a.txt", "alpha")
	r := newTestRouter(t, newFakeMain(), nil, branch)
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	if err := r.ActivateTarget(target); err != nil {
		t.Fatalf("ActivateTarget: %v", err)
	}

	lookupWithReceipt := func() (inofs.Attr, *inofs.LookupPinReceipt) {
		t.Helper()
		outer := inofs.NewLookupPinReceipt()
		attr, err := r.lookupInTarget(inofs.WithLookupPin(ctx, outer), target, inofs.RootIno, "a.txt")
		if err != nil {
			t.Fatalf("lookup with receipt: %v", err)
		}
		return attr, outer
	}

	first, outer := lookupWithReceipt()
	if !inofs.IsPublishedIno(first.Ino) {
		t.Fatalf("global ino = %d, want Published partition", first.Ino)
	}
	if got := branch.pinner.count(fileAttr.Ino); got != 1 {
		t.Fatalf("branch pin count after lookup = %d, want 1", got)
	}
	m, ok := inspectMapping(r, first.Ino)
	if !ok {
		t.Fatalf("mapping missing for %d", first.Ino)
	}
	if m.kernelPins != 1 || m.targetRefs != 2 || !m.branchPinned {
		t.Fatalf("mapping after receipt lookup = %+v, want kernelPins=1 targetRefs=2 branchPinned=true", m)
	}
	if !outer.Take(first.Ino) {
		t.Fatalf("outer receipt did not record global Published ino %d", first.Ino)
	}
	if outer.Take(fileAttr.Ino) {
		t.Fatalf("outer receipt leaked branch-local ino %d", fileAttr.Ino)
	}
	r.UnpinIno(first.Ino)
	if m, _ := inspectMapping(r, first.Ino); m.kernelPins != 0 || m.targetRefs != 1 {
		t.Fatalf("after unpin: kernelPins=%d targetRefs=%d, want 0/1", m.kernelPins, m.targetRefs)
	}
	if got := branch.pinner.count(fileAttr.Ino); got != 1 {
		t.Fatalf("mapping branch pin changed after kernel unpin: %d", got)
	}

	second, outer2 := lookupWithReceipt()
	if second.Ino != first.Ino {
		t.Fatalf("second lookup ino = %d, want %d", second.Ino, first.Ino)
	}
	if got := branch.pinner.count(fileAttr.Ino); got != 1 {
		t.Fatalf("second lookup accumulated branch pins: %d, want 1", got)
	}
	if !outer2.Take(first.Ino) {
		t.Fatal("second outer receipt missing global ino")
	}
	r.UnpinIno(first.Ino)

	branch.failLookupAfterPin.Store(true)
	outerErr := inofs.NewLookupPinReceipt()
	if _, err := r.lookupInTarget(inofs.WithLookupPin(ctx, outerErr), target, inofs.RootIno, "a.txt"); !errors.Is(err, errFakeLookup) {
		t.Fatalf("failing lookup err = %v, want errFakeLookup", err)
	}
	if got := branch.pinner.count(fileAttr.Ino); got != 1 {
		t.Fatalf("failed lookup leaked branch pin: count=%d, want 1", got)
	}
	if outerErr.Take(first.Ino) {
		t.Fatal("failed lookup recorded a pin in outer receipt")
	}

	file, err := r.Open(ctx, first.Ino, 0)
	if err != nil {
		t.Fatalf("Open published file: %v", err)
	}
	r.PinIno(first.Ino)
	r.RetireActiveTarget()
	if r.ActiveTarget() != nil {
		t.Fatal("retire left an active target")
	}
	if !r.TryPinIno(first.Ino) {
		t.Fatal("TryPinIno failed for live retired target mapping")
	}
	if r.ActiveTarget() != nil {
		t.Fatal("TryPinIno revived retired target as live route")
	}
	r.UnpinIno(first.Ino)
	r.UnpinIno(first.Ino)
	if branch.stopCalls.Load() != 0 {
		t.Fatal("retired target stopped while an open file handle remained")
	}
	if err := file.Release(ctx); err != nil {
		t.Fatalf("release published file: %v", err)
	}
	waitClosed(t, target.stopped, "retired target close")
	if branch.stopCalls.Load() != 1 {
		t.Fatalf("branch stop calls = %d, want 1", branch.stopCalls.Load())
	}
	if got := branch.pinner.total(); got != 0 {
		t.Fatalf("retired target leaked %d branch pins", got)
	}
	if r.TryPinIno(first.Ino) {
		t.Fatal("TryPinIno succeeded after target close")
	}
}

func TestTargetLazyStartSerializationAndFailureNotCached(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "a.txt", "alpha")
	branch.failStarts.Store(1)
	r := newTestRouter(t, main, nil, branch)
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	if err := r.ActivateTarget(target); err != nil {
		t.Fatalf("ActivateTarget: %v", err)
	}
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Router.Start: %v", err)
	}
	if main.startCalls.Load() != 1 || branch.startCalls.Load() != 0 {
		t.Fatalf("Router.Start calls = main:%d branch:%d, want 1/0", main.startCalls.Load(), branch.startCalls.Load())
	}

	if _, err := r.lookupInTarget(ctx, target, inofs.RootIno, "a.txt"); !errors.Is(err, errFakeStart) {
		t.Fatalf("first lazy lookup err = %v, want errFakeStart", err)
	}
	if _, _, _, started := inspectTarget(r, target); started {
		t.Fatal("failed Start cached started=true")
	}
	if branch.startCalls.Load() != 1 {
		t.Fatalf("first Start calls = %d, want 1", branch.startCalls.Load())
	}
	if _, err := r.lookupInTarget(ctx, target, inofs.RootIno, "a.txt"); err != nil {
		t.Fatalf("retry lazy lookup: %v", err)
	}
	if _, _, _, started := inspectTarget(r, target); !started {
		t.Fatal("successful retry did not mark target started")
	}
	if branch.startCalls.Load() != 2 {
		t.Fatalf("retry Start calls = %d, want 2", branch.startCalls.Load())
	}

	serialBranch := newFakeBranch()
	seedFile(t, serialBranch.mem, inofs.RootIno, "b.txt", "bravo")
	serialBranch.startEntered = make(chan struct{})
	serialBranch.startGate = make(chan struct{})
	r2 := newTestRouter(t, newFakeMain(), nil, serialBranch)
	t2, err := r2.NewTarget(TargetSpec{FSID: "drive_b"})
	if err != nil {
		t.Fatalf("NewTarget t2: %v", err)
	}
	if err := r2.ActivateTarget(t2); err != nil {
		t.Fatalf("ActivateTarget t2: %v", err)
	}
	errCh := make(chan error, 2)
	go func() { errCh <- t2.ensureStarted(ctx) }()
	waitClosed(t, serialBranch.startEntered, "first serialized Start")
	go func() { errCh <- t2.ensureStarted(ctx) }()
	time.Sleep(20 * time.Millisecond)
	if got := serialBranch.startCalls.Load(); got != 1 {
		t.Fatalf("concurrent lazy Start calls = %d, want 1", got)
	}
	close(serialBranch.startGate)
	for range 2 {
		if err := <-errCh; err != nil {
			t.Fatalf("serialized Start: %v", err)
		}
	}
	if got := serialBranch.startCalls.Load(); got != 1 {
		t.Fatalf("serialized Start calls after completion = %d, want 1", got)
	}
}

func TestTargetRefsRetireAndAsyncStop(t *testing.T) {
	ctx := context.Background()
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "a.txt", "alpha")
	branch.stopEntered = make(chan struct{})
	var r *Router
	lockedDuringStop := false
	branch.onStop = func() {
		select {
		case <-branch.stopEntered:
			t.Error("stopEntered signaled before lock check")
		default:
		}
		if !r.mu.TryLock() {
			lockedDuringStop = true
			return
		}
		r.mu.Unlock()
	}
	r = newTestRouter(t, newFakeMain(), nil, branch)
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	if err := r.ActivateTarget(target); err != nil {
		t.Fatalf("ActivateTarget: %v", err)
	}
	attr, err := r.lookupInTarget(ctx, target, inofs.RootIno, "a.txt")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	r.PinIno(attr.Ino) // kernel lookup pin
	r.PinIno(attr.Ino) // independent open-dir pin
	file, err := r.Open(ctx, attr.Ino, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if refs, retired, _, _ := inspectTarget(r, target); refs != 4 || retired {
		t.Fatalf("active target refs=%d retired=%v, want 4/false", refs, retired)
	}

	if got := r.RetireActiveTarget(); got != target {
		t.Fatalf("RetireActiveTarget = %p, want %p", got, target)
	}
	if branch.stopCalls.Load() != 0 {
		t.Fatal("target stopped on retire while refs remained")
	}
	if err := file.Release(ctx); err != nil {
		t.Fatalf("file Release: %v", err)
	}
	r.UnpinIno(attr.Ino)
	if branch.stopCalls.Load() != 0 {
		t.Fatal("target stopped while one pin remained")
	}

	branch.stopGate = make(chan struct{})
	unpinDone := make(chan struct{})
	go func() {
		r.UnpinIno(attr.Ino)
		close(unpinDone)
	}()
	waitClosed(t, unpinDone, "last UnpinIno")
	waitClosed(t, branch.stopEntered, "target Stop to start")
	if lockedDuringStop {
		t.Fatal("target Stop ran while Router.mu was held")
	}
	select {
	case <-target.stopped:
		t.Fatal("target stopped before Stop gate was released")
	default:
	}
	close(branch.stopGate)
	waitClosed(t, target.stopped, "target Stop to complete")
	if branch.stopCalls.Load() != 1 {
		t.Fatalf("branch Stop calls = %d, want 1", branch.stopCalls.Load())
	}
	if got := branch.pinner.total(); got != 0 {
		t.Fatalf("branch pin leak after target stop: %d", got)
	}
}

func TestRetireActiveTargetDeferredStopsAfterFinish(t *testing.T) {
	ctx := context.Background()
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "a.txt", "alpha")
	r := newTestRouter(t, newFakeMain(), nil, branch)
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	if err := r.ActivateTarget(target); err != nil {
		t.Fatalf("ActivateTarget: %v", err)
	}
	if got := r.RetireActiveTargetDeferred(); got != target {
		t.Fatalf("RetireActiveTargetDeferred = %p, want %p", got, target)
	}
	if branch.stopCalls.Load() != 0 {
		t.Fatal("deferred retire stopped the target before FinishRetiredTargetClose")
	}
	if _, _, ok := r.ActiveBinding(); ok {
		t.Fatal("deferred retire left a live binding")
	}
	r.FinishRetiredTargetClose(target)
	waitClosed(t, target.stopped, "deferred retired target Stop")
	if got := branch.stopCalls.Load(); got != 1 {
		t.Fatalf("branch Stop calls = %d, want 1", got)
	}
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Router.Stop: %v", err)
	}
}

func TestRouterStopWaitsForInFlightTargetClose(t *testing.T) {
	ctx := context.Background()
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "a.txt", "alpha")
	branch.stopEntered = make(chan struct{})
	branch.stopGate = make(chan struct{})
	main := newFakeMain()
	var r *Router
	branch.onStop = func() {
		if !r.mu.TryLock() {
			t.Error("target Stop ran while Router.mu was held")
			return
		}
		r.mu.Unlock()
	}
	r = newTestRouter(t, main, nil, branch)
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	if err := r.ActivateTarget(target); err != nil {
		t.Fatalf("ActivateTarget: %v", err)
	}
	if _, err := r.lookupInTarget(ctx, target, inofs.RootIno, "a.txt"); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	r.RetireActiveTarget()
	waitClosed(t, branch.stopEntered, "retired target Stop to start")

	stopDone := make(chan error, 1)
	go func() { stopDone <- r.Stop(ctx) }()
	select {
	case err := <-stopDone:
		t.Fatalf("Router.Stop returned before target Stop completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(branch.stopGate)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Router.Stop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Router.Stop did not finish after target Stop")
	}
	if branch.stopCalls.Load() != 1 {
		t.Fatalf("branch Stop calls = %d, want 1", branch.stopCalls.Load())
	}
	if main.stopCalls.Load() != 1 {
		t.Fatalf("main Stop calls = %d, want 1", main.stopCalls.Load())
	}
}

func TestRouterDoesNotUnwrapMainAndForwardsMainPinner(t *testing.T) {
	main := newFakeMain()
	attr := seedFile(t, main.mem, inofs.RootIno, "m.txt", "main")
	r := newTestRouter(t, main, nil)
	if _, ok := any(r).(inofs.Unwrapper); ok {
		t.Fatal("Router implements Unwrapper and exposes Main through inofs.As")
	}
	if _, ok := inofs.As[testOnlyCapability](r); ok {
		t.Fatal("inofs.As leaked Main-only capability through Router")
	}
	if _, ok := inofs.As[inofs.NodeIDResolver](r); ok {
		t.Fatal("inofs.As leaked Main NodeIDResolver through Router")
	}
	if p, ok := inofs.As[inofs.InodePinner](r); !ok || p != r {
		t.Fatalf("inofs.As[InodePinner](router) = (%v, %v), want router", p, ok)
	}
	if p, ok := inofs.As[inofs.TryInodePinner](r); !ok || p != r {
		t.Fatalf("inofs.As[TryInodePinner](router) = (%v, %v), want router", p, ok)
	}

	r.PinIno(attr.Ino)
	if got := main.pinner.count(attr.Ino); got != 1 {
		t.Fatalf("Main pin count = %d, want 1", got)
	}
	r.UnpinIno(attr.Ino)
	if got := main.pinner.count(attr.Ino); got != 0 {
		t.Fatalf("Main pin count after unpin = %d, want 0", got)
	}
	if !r.TryPinIno(attr.Ino) {
		t.Fatal("TryPinIno(Main) failed for live Main inode")
	}
	if got := main.pinner.count(attr.Ino); got != 1 {
		t.Fatalf("Main pin count after TryPinIno = %d, want 1", got)
	}
}

func TestPublishedDiskLifetime(t *testing.T) {
	base := t.TempDir()
	var dirs []string
	r := newTestRouter(t, newFakeMain(), func(c *Config) {
		c.CacheBase = base
		c.newBranch = func(spec TargetSpec) (inofs.Filesystem, error) {
			dirs = append(dirs, spec.CacheDir)
			if spec.CacheDir != "" {
				if err := os.WriteFile(spec.CacheDir+"/block", []byte("payload"), 0o600); err != nil {
					return nil, err
				}
			}
			return newFakeBranch(), nil
		}
	})
	create := func() *Target {
		target, err := r.NewTarget(TargetSpec{FSID: "A"})
		if err != nil {
			t.Fatal(err)
		}
		return target
	}
	disabled := create()
	if dirs[0] != "" {
		t.Error("zero capacity enabled disk cache")
	}
	if err := r.DiscardTarget(t.Context(), disabled); err != nil {
		t.Fatal(err)
	}
	r.cfg.Cache.DiskCacheMaxBytes = 1 << 20
	first := create()
	if dirs[1] == "" {
		t.Fatal("missing enabled cache")
	}
	if err := r.ActivateTarget(first); err != nil {
		t.Fatal(err)
	}
	attr, err := r.targetRootAttr(t.Context(), first)
	if err != nil {
		t.Fatal(err)
	}
	r.PinIno(attr.Ino)
	r.RetireActiveTarget()
	probe := create()
	if dirs[2] != "" {
		t.Error("duplicated allowance while retired target pinned")
	}
	if err := r.DiscardTarget(t.Context(), probe); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dirs[1]); err != nil {
		t.Fatal(err)
	}
	r.UnpinIno(attr.Ino)
	waitClosed(t, first.stopped, "retirement")
	if _, err := os.Stat(dirs[1]); !os.IsNotExist(err) {
		t.Errorf("retired disk cache: %v", err)
	}
	next := create()
	if dirs[3] == "" || dirs[3] == dirs[1] {
		t.Error("new generation did not get isolated quota")
	}
	if err := r.DiscardTarget(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dirs[3]); !os.IsNotExist(err) {
		t.Errorf("probe disk cache: %v", err)
	}
}
