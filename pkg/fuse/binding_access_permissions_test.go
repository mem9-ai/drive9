//go:build linux || darwin

package fuse

import (
	"context"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/extensions/localize"
	"github.com/mem9-ai/drive9/pkg/fs"
)

const (
	permissionTestRoot = "/deps/go"
	permissionTestPath = permissionTestRoot + "/tool"
	permissionMountUID = 4101
	permissionMountGID = 5101
	permissionNewUID   = 4201
	permissionNewGID   = 5201
)

type permissionOwner struct {
	uid, gid       uint32
	hasUID, hasGID bool
}

func ownerOfPermissionEntry(entry *InodeEntry) permissionOwner {
	return permissionOwner{entry.Uid, entry.Gid, entry.HasUID, entry.HasGID}
}

type accessPermissionFixture struct {
	fs        *FS
	callbacks *viewRequestFS
	ino       uint64
	mode      func() uint32
	backing   *localize.Overlay
}

func newAccessPermissionFixture(t *testing.T, overlay bool, mode uint32, old permissionOwner, gate fs.Handler) accessPermissionFixture {
	t.Helper()
	terminal := newMemCore()
	terminal.paths["/deps"] = &memEntry{isDir: true, mode: 0o755}
	terminal.paths[permissionTestRoot] = &memEntry{isDir: true, mode: 0o755}
	terminal.paths[permissionTestPath] = &memEntry{mode: mode}
	localRoot := t.TempDir()
	backing := localize.NewOverlay(localRoot)
	if overlay {
		file, err := backing.OpenFile(permissionTestPath, syscall.O_CREAT|syscall.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if err := backing.Chmod(permissionTestPath, mode); err != nil {
			t.Fatal(err)
		}
	}
	local, err := localize.New(localize.Options{
		LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true,
		DeclarativeLocal: func(_ context.Context, path string) bool {
			return overlay && path == permissionTestPath
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Options{
		Extensions: []fs.Handler{gate, local, terminal}, OwnerSet: true,
		Uid: permissionMountUID, Gid: permissionMountGID,
		DefaultPermissions: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.rootTag = "/"
	f.publishedOpens = &publishedOpenCache{now: time.Now}
	f.bindings = testBindingMap(t, nil, permissionTestRoot, fixtureFSID)
	f.publishedOverlayRoutes = true
	f.publishedBatch = &publishedSmallBatch{overlay: true}
	f.viewLocalState = true
	if !overlay {
		// Keep the unclaimed workspace name writable. Its second live alias
		// still puts the inode in the protected permission scope.
		f.bindings = testBindingMap(t, nil, "/protected", fixtureFSID)
		ino := f.inodes.Lookup("/protected/alias", false, 0, time.Time{})
		if !f.inodes.AddAliasIfAbsent(ino, permissionTestPath, "", 2, false, 0, time.Time{}) {
			t.Fatal("missing workspace alias")
		}
	}
	entry := lookupForTest(t, f, permissionTestPath)
	f.inodes.UpdateOwner(entry.NodeId, old.uid, old.gid, old.hasUID, old.hasGID)
	f.Ctx.DirCache.Upsert(permissionTestRoot, fs.DirEntryInfo{
		Name: "tool", Mode: mode, HasMode: true,
		Uid: old.uid, Gid: old.gid, HasUID: old.hasUID, HasGID: old.hasGID,
	})
	return accessPermissionFixture{
		fs: f, callbacks: &viewRequestFS{inner: f}, ino: entry.NodeId, backing: backing,
		mode: func() uint32 {
			if !overlay {
				terminal.mu.Lock()
				defer terminal.mu.Unlock()
				return terminal.paths[permissionTestPath].mode
			}
			info, err := backing.Lstat(permissionTestPath)
			if err != nil {
				t.Fatal(err)
			}
			mode := uint32(info.Mode().Perm())
			if info.Mode()&os.ModeSetuid != 0 {
				mode |= 0o4000
			}
			return mode
		},
	}
}

func (f accessPermissionFixture) setAttr(cancel <-chan struct{}, valid, uid, gid, mode uint32) (gofuse.AttrOut, gofuse.Status) {
	in := &gofuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Uid, in.Gid, in.Mode = f.ino, valid, uid, gid, mode
	var out gofuse.AttrOut
	status := f.callbacks.SetAttr(cancel, in, &out)
	return out, status
}

func (f accessPermissionFixture) access(t *testing.T, uid, gid uint32, want gofuse.Status) {
	t.Helper()
	in := &gofuse.AccessIn{
		InHeader: gofuse.InHeader{NodeId: f.ino, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: uid, Gid: gid}}},
		Mask:     0b100,
	}
	if got := f.callbacks.Access(nil, in); got != want {
		t.Fatalf("ACCESS as %d:%d = %v, want %v", uid, gid, got, want)
	}
}

func (f accessPermissionFixture) checkSettled(t *testing.T, want permissionOwner, mode uint32, cacheRequired bool) {
	t.Helper()
	entry, ok := f.fs.inodes.GetEntry(f.ino)
	if !ok || entry.PermissionSeq == 0 || entry.PermissionSeq%2 != 0 || ownerOfPermissionEntry(entry) != want {
		t.Fatalf("settled inode = %+v, want even permission sequence and owner %+v", entry, want)
	}
	if got := f.mode(); got != mode {
		t.Fatalf("actual mode = %#o, want %#o", got, mode)
	}
	f.checkCached(t, want, mode, cacheRequired)
}

func (f accessPermissionFixture) checkCached(t *testing.T, want permissionOwner, mode uint32, cacheRequired bool) {
	t.Helper()
	row, kind := f.fs.Ctx.DirCache.(core.NamespaceCache).LookupNamespace(permissionTestRoot, "tool")
	if kind != fs.LookupPositive {
		if cacheRequired {
			t.Fatalf("owner and mode cache row missing, lookup kind = %v", kind)
		}
		return
	}
	if !row.HasMode || row.Mode&0o7777 != mode || row.HasUID != want.hasUID ||
		row.HasGID != want.hasGID || (row.HasUID && row.Uid != want.uid) || (row.HasGID && row.Gid != want.gid) {
		t.Fatalf("cached permissions = %+v, want owner %+v and mode %#o", row, want, mode)
	}
}

func TestPublishedAccessPermissionOwnerOnly(t *testing.T) {
	for _, tc := range []struct {
		name      string
		valid     uint32
		startMode uint32
		inputMode uint32
		old, want permissionOwner
	}{
		{
			name: "uid preserves gid", valid: gofuse.FATTR_UID, startMode: 0o440,
			old:  permissionOwner{gid: 5102, hasGID: true},
			want: permissionOwner{permissionNewUID, 5102, true, true},
		},
		{
			name: "gid preserves uid", valid: gofuse.FATTR_GID, startMode: 0o440,
			old:  permissionOwner{uid: 4102, hasUID: true},
			want: permissionOwner{4102, permissionNewGID, true, true},
		},
		{
			name: "root chown with suppressed killpriv mode", valid: gofuse.FATTR_UID | gofuse.FATTR_MODE,
			startMode: 0o4740, inputMode: 0o740,
			want: permissionOwner{uid: permissionNewUID, hasUID: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				if op.Kind == fs.OpSetAttr && op.Path == permissionTestPath {
					calls++
					if op.HasMode {
						t.Errorf("chown-only operation tried to apply mode %#o", op.Mode)
					}
				}
				return next(ctx, op)
			})
			f := newAccessPermissionFixture(t, true, tc.startMode, tc.old, gate)
			reply, status := f.setAttr(nil, tc.valid, permissionNewUID, permissionNewGID, tc.inputMode)
			if status != gofuse.OK || calls != 1 {
				t.Fatalf("owner-only SETATTR = %v after %d dispatches", status, calls)
			}
			gid := tc.want.gid
			if !tc.want.hasGID {
				gid = permissionMountGID
			}
			if reply.Uid != tc.want.uid || reply.Gid != gid || reply.Mode&0o7777 != tc.startMode {
				t.Fatalf("SETATTR reply = uid %d gid %d mode %#o, want %d:%d and %#o",
					reply.Uid, reply.Gid, reply.Mode&0o7777, tc.want.uid, gid, tc.startMode)
			}
			f.checkSettled(t, tc.want, tc.startMode, true)
			f.access(t, tc.want.uid, 5999, gofuse.OK)
			f.access(t, 4999, gid, gofuse.OK)
			f.access(t, 4999, 5999, gofuse.EACCES)
		})
	}
}

func TestPublishedAccessPermissionWriteWindow(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cancel       bool
		afterChmod   bool
		withoutClaim bool
	}{
		{name: "writer still pending"},
		{name: "cancel before chmod", cancel: true},
		{name: "cancel after chmod", cancel: true, afterChmod: true},
		{name: "unclaimed path retains existing behavior", cancel: true, withoutClaim: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reached := make(chan struct{})
			resume := make(chan struct{})
			cancel := make(chan struct{})
			releaseWriter := sync.OnceFunc(func() { close(resume) })
			cancelWriter := sync.OnceFunc(func() { close(cancel) })
			var first atomic.Bool
			first.Store(true)
			gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				if op.Kind != fs.OpSetAttr || op.Path != permissionTestPath || !first.Swap(false) {
					return next(ctx, op)
				}
				if tc.afterChmod {
					res, err := next(ctx, op)
					if err != nil {
						t.Errorf("actual Localize SETATTR before cancellation failed: %v", err)
						close(reached)
						return res, err
					}
				}
				close(reached)
				if tc.cancel {
					<-ctx.Done()
					if tc.afterChmod || tc.withoutClaim {
						// The caller sees cancellation even if an inner
						// handler already committed a real chmod.
						return fs.Result{}, ctx.Err()
					}
				} else {
					<-resume
				}
				return next(ctx, op)
			})
			old := permissionOwner{gid: 5102, hasGID: true}
			current := permissionOwner{permissionNewUID, permissionNewGID, true, true}
			f := newAccessPermissionFixture(t, !tc.withoutClaim, 0o400, old, gate)
			checkVisibility := tc.cancel && !tc.withoutClaim
			if checkVisibility {
				f.fs.Ctx.DirCache.Put(permissionTestRoot, []fs.DirEntryInfo{{
					Name: "tool", Mode: 0o400, HasMode: true, Gid: old.gid, HasGID: true,
				}})
				if rows, complete := f.fs.Ctx.DirCache.Get(permissionTestRoot); !complete || len(rows) != 1 {
					t.Fatalf("could not seed complete parent listing: %v, complete=%v", rows, complete)
				}
			}
			result := make(chan gofuse.Status, 1)
			t.Cleanup(cancelWriter)
			t.Cleanup(releaseWriter)
			beforeEpoch := f.fs.epoch.Epoch(permissionTestPath)
			go func() {
				_, status := f.setAttr(cancel, gofuse.FATTR_UID|gofuse.FATTR_GID|gofuse.FATTR_MODE,
					current.uid, current.gid, 0)
				result <- status
			}()
			select {
			case <-reached:
			case returned := <-result:
				t.Fatalf("SETATTR returned %v before entering the test gate", returned)
			case <-time.After(5 * time.Second):
				t.Fatal("SETATTR did not reach the test gate")
			}

			pending, ok := f.fs.inodes.GetEntry(f.ino)
			if !ok || pending.PermissionSeq%2 != 1 || ownerOfPermissionEntry(pending) != current {
				t.Fatalf("at the gate inode = %+v, want provisional owner %+v and odd permission sequence", pending, current)
			}
			gateMode := uint32(0o400)
			if tc.afterChmod {
				gateMode = 0
			}
			if got := f.mode(); got != gateMode {
				t.Fatalf("backing mode at gate = %#o, want %#o", got, gateMode)
			}
			// The early inode owner may be provisional, but no cache row
			// may publish that owner with the preceding mode.
			f.checkCached(t, old, 0o400, false)
			if !tc.cancel {
				f.access(t, permissionNewUID, 5999, gofuse.EAGAIN)
				after, ok := f.fs.inodes.GetEntry(f.ino)
				if !ok || ownerOfPermissionEntry(after) != ownerOfPermissionEntry(pending) ||
					after.PermissionSeq != pending.PermissionSeq || f.fs.epoch.Epoch(permissionTestPath) != beforeEpoch {
					t.Fatalf("unchanged in-flight fixture advanced: inode %+v, epoch %d (want %d)", after,
						f.fs.epoch.Epoch(permissionTestPath), beforeEpoch)
				}
			}

			wantStatus := gofuse.OK
			if tc.cancel {
				cancelWriter()
				wantStatus = gofuse.EAGAIN
			} else {
				releaseWriter()
			}
			select {
			case status := <-result:
				if status != wantStatus {
					t.Fatalf("SETATTR returned %v, want %v", status, wantStatus)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("SETATTR did not settle after leaving the gate")
			}
			want, wantMode, wantUID := current, uint32(0), uint32(permissionNewUID)
			if tc.cancel && !tc.afterChmod {
				wantMode = 0o400
				if !tc.withoutClaim {
					want, wantUID = old, permissionMountUID
				}
			}
			f.checkSettled(t, want, wantMode, !tc.cancel)
			if checkVisibility {
				f.checkVisibleAfterCancellation(t, wantMode, wantUID, want.gid)
			}
			if wantMode == 0 {
				f.access(t, permissionNewUID, 5999, gofuse.EACCES)
			} else {
				f.access(t, wantUID, 5999, gofuse.OK)
			}
			if tc.cancel && !tc.afterChmod && !tc.withoutClaim {
				f.access(t, permissionNewUID, 5999, gofuse.EACCES)
			}

			if _, status := f.setAttr(nil, gofuse.FATTR_MODE, 0, 0, 0o440); status != gofuse.OK {
				t.Fatalf("next SETATTR = %v, want OK", status)
			}
			f.checkSettled(t, want, 0o440, true)
			f.access(t, wantUID, 5999, gofuse.OK)
		})
	}
}

func (f accessPermissionFixture) checkVisibleAfterCancellation(t *testing.T, wantMode, wantUID, wantGID uint32) {
	t.Helper()
	_, kind := f.fs.Ctx.DirCache.(core.NamespaceCache).LookupNamespace(permissionTestRoot, "tool")
	if kind == fs.LookupCompleteMiss {
		t.Error("permission invalidation declared a live name missing")
	}
	ino, ok := f.fs.inodes.GetInode(permissionTestRoot)
	if !ok {
		t.Fatal("parent directory inode missing")
	}
	header := gofuse.InHeader{NodeId: ino}
	var opened gofuse.OpenOut
	if status := f.callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: header}, &opened); status != gofuse.OK {
		t.Fatalf("OPENDIR after cancelled SETATTR = %v", status)
	}
	defer f.callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: header, Fh: opened.Fh})
	buf := make([]byte, 4096)
	if st := f.callbacks.ReadDir(nil, &gofuse.ReadIn{InHeader: header, Fh: opened.Fh}, gofuse.NewDirEntryList(buf, 0)); st != gofuse.OK {
		t.Fatalf("READDIR after cancelled SETATTR = %v", st)
	}
	if names := parseDirentNames(buf); !slices.Contains(names, "tool") {
		t.Fatalf("READDIR after permission invalidation = %v, missing live tool", names)
	}
	var entry gofuse.EntryOut
	if st := f.callbacks.Lookup(nil, &header, "tool", &entry); st != gofuse.OK || entry.NodeId != f.ino ||
		entry.Mode&0o7777 != wantMode || entry.Uid != wantUID || entry.Gid != wantGID {
		t.Fatalf("LOOKUP = %v, ino %d mode %#o owner %d:%d, want ino %d mode %#o owner %d:%d",
			st, entry.NodeId, entry.Mode&0o7777, entry.Uid, entry.Gid, f.ino, wantMode, wantUID, wantGID)
	}
}

func TestPublishedAccessRejectsAttributesRacingBindingRefresh(t *testing.T) {
	var changed atomic.Bool
	entered, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	handler := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Path != permissionTestPath || op.Kind != fs.OpGetAttr {
			return next(ctx, op)
		}
		attr := &fs.Attr{Kind: fs.KindFile, HasMode: true, Mode: 0o400, ResourceID: "published_l1", PublishedFSID: fixtureFSID}
		if changed.Load() {
			attr.Mode, attr.ResourceID = 0, "published_l2"
		} else {
			close(entered)
			select {
			case <-released:
			case <-ctx.Done():
				return fs.Result{}, ctx.Err()
			}
		}
		return fs.Result{Attr: attr}, nil
	})
	f := newTestFS(t, newMemCore(), handler)
	f.rootTag = "/"
	f.publishedOpens = &publishedOpenCache{now: time.Now}
	f.bindings = testBindingMap(t, nil, permissionTestRoot, fixtureFSID)
	f.publishedOverlayRoutes = true
	f.publishedBatch = &publishedSmallBatch{overlay: true}
	cb := &viewRequestFS{inner: f}
	access := func(ctx context.Context, ino uint64) gofuse.Status {
		in := &gofuse.AccessIn{InHeader: gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: f.uid, Gid: f.gid}}}, Mask: 0b100}
		return cb.Access(ctx.Done(), in)
	}
	f.inodes.Lookup("/deps", true, 0, time.Time{})
	f.inodes.Lookup(permissionTestRoot, true, 0, time.Time{})
	old := f.inodes.LookupWithIdentity(permissionTestPath, "published_l1", 1, false, 0, time.Time{})
	f.inodes.SetPublishedFSID(old, fixtureFSID)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	reply := make(chan gofuse.Status, 1)
	go func() { reply <- access(ctx, old) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("ACCESS did not reach the paused L1 GetAttr")
	}
	changed.Store(true)
	_, retired := f.preparePathRefresh(permissionTestRoot, permissionTestRoot)
	f.bindings.Store(testBindingMap(t, nil, permissionTestRoot, secondFSID).Load())
	f.refreshPathCaches(permissionTestRoot, permissionTestRoot, retired)
	release()
	select {
	case st := <-reply:
		// Local cutover detaches the old node completely, like unbinding.
		if st != gofuse.ENOENT {
			t.Fatalf("ACCESS on detached node = %v, want ENOENT", st)
		}
	case <-ctx.Done():
		t.Fatal("old ACCESS did not return")
	}
	fresh := f.inodes.LookupWithIdentity(permissionTestPath, "published_l2", 1, false, 0, time.Time{})
	f.inodes.SetPublishedFSID(fresh, fixtureFSID)
	if st := access(ctx, fresh); fresh == old || st != gofuse.EACCES {
		t.Fatalf("new L2 ACCESS inode %d, old %d, status %v", fresh, old, st)
	}
}

func TestPublishedAccessRejectsPublishedFSIDChange(t *testing.T) {
	handler := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Path != permissionTestPath || op.Kind != fs.OpGetAttr {
			return next(ctx, op)
		}
		return fs.Result{Attr: &fs.Attr{
			Kind: fs.KindFile, HasMode: true, Mode: 0o400,
			ResourceID: "opaque-res-1", PublishedFSID: secondFSID,
		}}, nil
	})
	f := newTestFS(t, newMemCore(), handler)
	f.rootTag = "/"
	f.publishedOpens = &publishedOpenCache{now: time.Now}
	f.bindings = testBindingMap(t, nil, permissionTestRoot, fixtureFSID)
	f.publishedOverlayRoutes = true
	f.publishedBatch = &publishedSmallBatch{overlay: true}
	f.inodes.Lookup("/deps", true, 0, time.Time{})
	f.inodes.Lookup(permissionTestRoot, true, 0, time.Time{})
	old := f.inodes.LookupWithIdentity(permissionTestPath, "opaque-res-1", 1, false, 0, time.Time{})
	f.inodes.SetPublishedFSID(old, fixtureFSID)
	st, handled := f.tryPublishedAccess(context.Background(), &gofuse.AccessIn{
		InHeader: gofuse.InHeader{
			NodeId: old,
			Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: f.uid, Gid: f.gid}},
		},
		Mask: 0b100,
	})
	if st != gofuse.Status(syscall.ESTALE) || !handled {
		t.Fatalf("ACCESS for same ResourceID on different PublishedFSID = %v handled=%v, want ESTALE", st, handled)
	}
}

func TestScopedSetAttrRestoresOwnerWhenLocalTimeUpdateFails(t *testing.T) {
	old := permissionOwner{gid: 5102, hasGID: true}
	var fixture accessPermissionFixture
	gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Kind == fs.OpSetAttr {
			if err := fixture.backing.Remove(permissionTestPath); err != nil {
				t.Fatal(err)
			}
		}
		return next(ctx, op)
	})
	fixture = newAccessPermissionFixture(t, true, 0o400, old, gate)
	var notifications int
	fixture.fs.onInvalidateAttr = func(ino uint64) {
		notifications++
		entry, ok := fixture.fs.inodes.GetEntry(ino)
		if ino != fixture.ino || !ok || ownerOfPermissionEntry(entry) != old || entry.PermissionSeq%2 != 0 {
			t.Errorf("invalidated inode %d before owner rollback settled: %+v", ino, entry)
		}
	}
	in := &gofuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Uid, in.Mtime = fixture.ino, gofuse.FATTR_UID|gofuse.FATTR_MTIME, permissionNewUID, 42
	if st := fixture.callbacks.SetAttr(nil, in, &gofuse.AttrOut{}); st != gofuse.ENOENT {
		t.Fatalf("failed timestamp SETATTR = %v, want ENOENT", st)
	}
	entry, ok := fixture.fs.inodes.GetEntry(fixture.ino)
	if !ok || ownerOfPermissionEntry(entry) != old || entry.PermissionSeq%2 != 0 {
		t.Fatalf("owner rollback failed: %+v", entry)
	}
	if notifications != 1 {
		t.Fatalf("owner rollback issued %d kernel attribute invalidations, want one", notifications)
	}
}

func TestAppliedScopedChmodInvalidatesModeAfterUnrelatedOverlayChange(t *testing.T) {
	old := permissionOwner{uid: permissionNewUID, hasUID: true}
	var fixture accessPermissionFixture
	gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		res, err := next(ctx, op)
		if op.Kind == fs.OpSetAttr && err == nil {
			const other = permissionTestRoot + "/other"
			f := fixture.fs
			otherInode := f.inodes.LookupWithIdentity(other, "published_other", 1, false, 1, time.Now())
			f.inodes.SetPublishedFSID(otherInode, fixtureFSID)
			f.viewMu.Lock()
			f.retireOverlayLocked(other, f.boundInodeAt(other))
			f.viewMu.Unlock()
		}
		return res, err
	})
	fixture = newAccessPermissionFixture(t, true, 0o400, old, gate)
	if _, st := fixture.setAttr(nil, gofuse.FATTR_MODE, 0, 0, 0); st != gofuse.Status(syscall.ESTALE) {
		t.Fatalf("SETATTR raced with a new view = %v, want ESTALE", st)
	}
	entry, _ := fixture.fs.inodes.GetEntry(fixture.ino)
	if entry == nil || entry.HasMode || entry.PermissionSeq%2 != 0 || fixture.mode() != 0 {
		t.Fatalf("applied chmod left stale attributes: %+v", entry)
	}
	if _, k := fixture.fs.Ctx.DirCache.(core.NamespaceCache).LookupNamespace(permissionTestRoot, "tool"); k == fs.LookupPositive {
		t.Fatal("an unsettled chmod retained a cached permission row")
	}
	fixture.access(t, permissionNewUID, permissionMountGID, gofuse.EACCES)
}
