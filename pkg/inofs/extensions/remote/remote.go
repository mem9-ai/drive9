package remote

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Remote /v2/meta/* Filesystem Implementation */

const maxMetaRetries = 5

// FS implements inofs.Filesystem, BatchCreator, BatchWriter, BatchReader, and
// EventSource over the drive9 /v2/meta/* API using pure inode-to-node_id
// mapping with zero path reconstruction.
type FS struct {
	rootSeeded    bool // set during construction, before Start
	cfg           Config
	nodes         *nodeTable
	hub           *inofs.EventHub
	readPlans     *readPlanCache
	blockCache    *blockCache
	presignedHTTP *http.Client

	capsMu sync.RWMutex
	caps   client.V2MetaCapabilities
	rootID string
	hasCap bool

	// testReqTimeout optionally bounds individual remote HTTP write attempts
	// in package-local unit tests without growing the public pkg/client API.
	testReqTimeout time.Duration

	publishedVerified atomic.Bool

	startMu   sync.Mutex
	lifeMu    sync.Mutex
	started   bool
	stopped   bool
	sseCancel context.CancelFunc
	sseWG     sync.WaitGroup
}

var (
	_ inofs.Filesystem     = (*FS)(nil)
	_ inofs.BatchCreator   = (*FS)(nil)
	_ inofs.BatchWriter    = (*FS)(nil)
	_ inofs.BatchReader    = (*FS)(nil)
	_ inofs.EventSource    = (*FS)(nil)
	_ inofs.NodeIDResolver = (*FS)(nil)
	_ inofs.InodePinner    = (*FS)(nil)
	_ inofs.TryInodePinner = (*FS)(nil)
	_ inofs.LseekFS        = (*FS)(nil)
	_ inofs.DirStreamFS    = (*FS)(nil)
	_ inofs.CopyRangeFS    = (*FS)(nil)
)

// New constructs a /v2/meta/* remote filesystem. Call Start before issuing
// requests when Capabilities or a non-root RemoteRoot must be resolved online.
func New(cfg Config) (*FS, error) {
	if cfg.Client == nil {
		return nil, errors.New("remote: nil client")
	}
	cfg = cfg.withDefaults()
	if cfg.View.Kind == client.V2MetaViewPublished {
		if cfg.View.DriveID == "" {
			return nil, errors.New("remote: published view requires drive_id")
		}
		if cfg.View.LayerID != "" {
			return nil, errors.New("remote: published view does not accept layer_id")
		}
		if cfg.RemoteRoot != "/" {
			return nil, errors.New("remote: published view requires RemoteRoot /")
		}
		cfg.ReadOnly = true
		cfg.Exclusive = true
	}
	var rpCache *readPlanCache
	if cfg.ReadPlanCacheEntries > 0 {
		rpCache = newReadPlanCache(cfg.ReadPlanCacheEntries)
	}
	var (
		blkCache      *blockCache
		presignedHTTP *http.Client
	)
	if len(cfg.BlockCacheDirs) > 0 && cfg.BlockCacheMaxBytes > 0 {
		bc, err := openBlockCacheWithOptions(blockCacheOptions{
			dirs:        cfg.BlockCacheDirs,
			maxBytes:    cfg.BlockCacheMaxBytes,
			freeRatio:   cfg.BlockCacheFreeRatio,
			maxOpenFDs:  cfg.BlockCacheMaxOpenFDs,
			verifyCRC:   cfg.BlockCacheVerifyCRC,
			freeRatioFn: blockCacheFreeRatioFn,
		})
		if err != nil {
			cfg.Logger.Warn("failed to initialize L2 block cache, continuing without disk cache",
				zap.Strings("dirs", cfg.BlockCacheDirs), zap.Error(err))
		} else {
			blkCache = bc
			presignedHTTP = newPresignedHTTPClient()
		}
	}
	f := &FS{
		cfg:           cfg,
		nodes:         newNodeTable(cfg.MaxNodes, *cfg.DefaultUID, *cfg.DefaultGID),
		hub:           inofs.NewEventHub(),
		readPlans:     rpCache,
		blockCache:    blkCache,
		presignedHTTP: presignedHTTP,
		caps:          defaultCapabilities(),
		rootID:        "root",
	}
	f.nodes.published = f.isPublishedView()
	if cfg.Capabilities != nil {
		f.applyCapabilities(cfg.Capabilities)
	}
	if cfg.RemoteRoot == "/" {
		f.nodes.pinRoot(f.rootID, client.V2MetaAttr{
			NodeID:   f.rootID,
			Kind:     client.V2MetaKindDir,
			Mode:     0o755,
			Nlink:    2,
			Revision: 1,
		})
	}
	return f, nil
}

func (f *FS) applyCapabilities(resp *client.V2MetaCapabilitiesResponse) {
	if resp == nil {
		return
	}
	f.capsMu.Lock()
	f.caps = mergeCapabilities(resp.Capabilities)
	if resp.RootID != "" {
		f.rootID = resp.RootID
	}
	f.hasCap = true
	f.capsMu.Unlock()
}

func (f *FS) currentCaps() client.V2MetaCapabilities {
	f.capsMu.RLock()
	defer f.capsMu.RUnlock()
	return f.caps
}

func (f *FS) commitWriteMtimeSupported() bool {
	f.capsMu.RLock()
	ok := f.hasCap && f.caps.CommitWriteMtime
	f.capsMu.RUnlock()
	return ok
}

func (f *FS) disableCommitWriteMtime() {
	f.capsMu.Lock()
	f.caps.CommitWriteMtime = false
	f.capsMu.Unlock()
}

func (f *FS) attemptCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if f.testReqTimeout > 0 {
		return context.WithTimeout(ctx, f.testReqTimeout)
	}
	return ctx, func() {}
}

func (f *FS) recordOp(name string, err error, start time.Time, n uint64) {
	if f.cfg.OnRemoteOp != nil {
		f.cfg.OnRemoteOp(name, err, time.Since(start), n)
	}
}

// Subscribe registers an inode cache invalidation subscriber on the SSE EventHub.
func (f *FS) Subscribe(fn func(inofs.CacheEvent)) func() {
	return f.hub.Subscribe(fn)
}

// EventHub returns the filesystem's invalidation hub.
func (f *FS) EventHub() *inofs.EventHub {
	return f.hub
}

func (f *FS) invalidateReadPlans(ino uint64) {
	if f.readPlans != nil {
		f.readPlans.invalidateIno(ino)
	}
}

func (f *FS) invalidateReadPlansOlderThan(ino uint64, rev int64) {
	if f.readPlans != nil && rev > 0 {
		f.readPlans.invalidateOlderRevision(ino, rev)
	}
}

func (f *FS) clearReadPlans() {
	if f.readPlans != nil {
		f.readPlans.clearAll()
	}
}

func (f *FS) internObserved(v2attr client.V2MetaAttr, parentHint uint64) inofs.Attr {
	return f.internObservedMode(v2attr, parentHint, false)
}

func (f *FS) internObservedMode(v2attr client.V2MetaAttr, parentHint uint64, expectZeroMode bool) inofs.Attr {
	return f.internObservedOptions(v2attr, parentHint, expectZeroMode, false)
}

func (f *FS) internObservedOptions(v2attr client.V2MetaAttr, parentHint uint64, expectZeroMode, pin bool) inofs.Attr {
	pins := 0
	if pin {
		pins = 1
	}
	return f.internObservedWithPins(v2attr, parentHint, expectZeroMode, pins)
}

func (f *FS) internObservedWithPins(v2attr client.V2MetaAttr, parentHint uint64, expectZeroMode bool, pins int) inofs.Attr {
	attr, prevRev := f.nodes.internWithPins(v2attr, parentHint, expectZeroMode, pins)
	f.observeRevision(attr, prevRev)
	return attr
}

func (f *FS) observeRevision(attr inofs.Attr, prevRev int64) {
	if attr.Revision > 0 {
		if prevRev > 0 && attr.Revision > prevRev {
			f.invalidateReadPlans(attr.Ino)
		} else {
			f.invalidateReadPlansOlderThan(attr.Ino, attr.Revision)
		}
	}
}

// PinIno implements inofs.InodePinner, incrementing the pin count on ino so
// LRU eviction cannot drop its local inode-to-node_id mapping while live
// references exist.
func (f *FS) PinIno(ino uint64) {
	f.nodes.pinIno(ino)
}

// TryPinIno implements inofs.TryInodePinner, atomically pinning ino only when
// its local inode-to-node_id mapping is currently live in the node table.
func (f *FS) TryPinIno(ino uint64) bool {
	return f.nodes.tryPinIno(ino)
}

// UnpinIno implements inofs.InodePinner, decrementing the pin count on ino and
// returning it to LRU eviction eligibility once no pins remain.
func (f *FS) UnpinIno(ino uint64) {
	f.nodes.unpinIno(ino)
}

type remoteFile struct {
	fs          *FS
	ino         uint64
	writable    bool
	releaseOnce sync.Once
}

func (h *remoteFile) Ino() uint64 { return h.ino }

func (h *remoteFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return h.fs.ReadAt(ctx, h.ino, off, dst)
}

func (h *remoteFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !h.writable {
		return 0, inofs.ErrAccess
	}
	return h.fs.WriteAt(ctx, h.ino, off, data)
}

func (h *remoteFile) Flush(ctx context.Context) error {
	return h.fs.Flush(ctx, h.ino)
}

func (h *remoteFile) Fsync(ctx context.Context, dataSync bool) error {
	return h.fs.Fsync(ctx, h.ino, dataSync)
}

func (h *remoteFile) Release(context.Context) error {
	h.releaseOnce.Do(func() {
		h.fs.UnpinIno(h.ino)
	})
	return nil
}

// ForgetIno drops a non-root inode mapping from the bijective node table.
func (f *FS) ForgetIno(ino uint64) {
	f.invalidateReadPlans(ino)
	f.nodes.forgetIno(ino)
}

// SnapshotInos returns a sorted snapshot of all tracked inode numbers.
func (f *FS) SnapshotInos() []uint64 {
	return f.nodes.snapshotInos()
}

/* Lifecycle */

func (f *FS) Start(ctx context.Context) error {
	f.startMu.Lock()
	defer f.startMu.Unlock()

	f.lifeMu.Lock()
	if f.started || f.stopped {
		f.lifeMu.Unlock()
		return nil
	}
	f.lifeMu.Unlock()

	if f.isPublishedView() {
		if err := f.startPublished(ctx); err != nil {
			return err
		}
	} else if !f.rootSeeded {
		f.capsMu.RLock()
		hasCap := f.hasCap
		baseRootID := f.rootID
		f.capsMu.RUnlock()

		if !hasCap {
			start := time.Now()
			resp, err := f.cfg.Client.V2MetaCapabilities(ctx, f.cfg.View)
			if err != nil {
				mapped := f.mapError(err)
				f.recordOp("stat", err, start, 0)
				return mapped
			}
			f.recordOp("stat", nil, start, 0)
			f.applyCapabilities(resp)
			f.capsMu.RLock()
			baseRootID = f.rootID
			f.capsMu.RUnlock()
		}

		if f.cfg.RemoteRoot == "/" {
			start := time.Now()
			resp, err := f.cfg.Client.V2MetaGetAttr(ctx, client.V2MetaGetAttrRequest{
				View:   f.cfg.View,
				NodeID: baseRootID,
			})
			if err != nil {
				mapped := f.mapError(err)
				f.recordOp("stat", err, start, 0)
				return mapped
			}
			f.recordOp("stat", nil, start, 0)
			f.nodes.pinRoot(resp.Attr.NodeID, resp.Attr)
		} else {
			rel := strings.TrimPrefix(f.cfg.RemoteRoot, "/")
			start := time.Now()
			resp, err := f.cfg.Client.V2MetaLookup(ctx, client.V2MetaLookupRequest{
				View:     f.cfg.View,
				ParentID: baseRootID,
				RelPath:  rel,
			})
			if err != nil {
				mapped := f.mapError(err)
				f.recordOp("stat", err, start, 0)
				return mapped
			}
			f.recordOp("stat", nil, start, 0)
			if resp.Attr.Kind != client.V2MetaKindDir {
				return fmt.Errorf("remote root %q: %w", f.cfg.RemoteRoot, inofs.ErrNotDir)
			}
			f.nodes.pinRoot(resp.Attr.NodeID, resp.Attr)
		}
	}

	f.lifeMu.Lock()
	if f.stopped {
		f.lifeMu.Unlock()
		return nil
	}
	if !f.started {
		f.started = true
		if f.isPublishedView() {
			f.publishedVerified.Store(true)
		} else if !f.cfg.Exclusive {
			f.startSSELocked()
		}
	}
	f.lifeMu.Unlock()
	return nil
}

func (f *FS) startPublished(ctx context.Context) error {
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaCapabilities(ctx, f.cfg.View)
	if err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return mapped
	}
	if err := client.ValidateV2MetaPublishedCapabilities(resp, f.cfg.View.DriveID); err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return mapped
	}
	f.recordOp("stat", nil, start, 0)
	f.applyCapabilities(resp)

	start = time.Now()
	rootResp, err := f.cfg.Client.V2MetaGetAttr(ctx, client.V2MetaGetAttrRequest{
		View:   f.cfg.View,
		NodeID: resp.RootID,
	})
	if err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return mapped
	}
	if err := client.ValidateV2MetaPublishedRoot(rootResp, f.cfg.View.DriveID); err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return mapped
	}
	if err := validatePublishedV2Attr(rootResp.Attr); err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return mapped
	}
	// The transport may deliver a complete response concurrently with cancellation.
	if err := ctx.Err(); err != nil {
		f.recordOp("stat", err, start, 0)
		return f.mapError(err)
	}
	f.recordOp("stat", nil, start, 0)
	root := f.nodes.pinRoot(rootResp.Attr.NodeID, rootResp.Attr)
	if f.cfg.OnPublishedRoot != nil {
		f.cfg.OnPublishedRoot(root, start)
	}
	return nil
}

func (f *FS) Drain(context.Context) error { return nil }

func (f *FS) Stop(context.Context) error {
	f.lifeMu.Lock()
	if f.stopped {
		f.lifeMu.Unlock()
		return nil
	}
	f.stopped = true
	cancel := f.sseCancel
	f.sseCancel = nil
	f.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	f.sseWG.Wait()
	if f.presignedHTTP != nil {
		f.presignedHTTP.CloseIdleConnections()
	}
	if f.blockCache != nil {
		f.blockCache.Close()
	}
	return nil
}

/* Metadata and Namespace Operations */

func (f *FS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	receipt := inofs.LookupPinFrom(ctx)
	switch name {
	case ".":
		return f.getAttrWithPin(ctx, parent, receipt)
	case "..":
		return f.getAttrWithPin(ctx, f.nodes.parentOf(parent), receipt)
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	parentID, ok := f.nodes.nodeID(parent)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaLookup(ctx, client.V2MetaLookupRequest{
		View:     f.cfg.View,
		ParentID: parentID,
		Name:     name,
	})
	if err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return inofs.Attr{}, mapped
	}
	if err := f.validatePublishedLookupResponse(resp); err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return inofs.Attr{}, mapped
	}
	f.recordOp("stat", nil, start, 0)
	attr := f.internObservedOptions(resp.Attr, parent, false, receipt != nil)
	if receipt != nil && attr.Ino > inofs.RootIno {
		receipt.RecordPinned(attr.Ino)
	}
	f.nodes.setDentryHint(parent, name, attr.Ino)
	return attr, nil
}

func (f *FS) getAttrWithPin(ctx context.Context, ino uint64, receipt *inofs.LookupPinReceipt) (inofs.Attr, error) {
	nodeID, ok := f.nodes.nodeID(ino)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaGetAttr(ctx, client.V2MetaGetAttrRequest{
		View:   f.cfg.View,
		NodeID: nodeID,
	})
	if err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return inofs.Attr{}, mapped
	}
	if err := f.validatePublishedGetAttrResponse(resp, nodeID); err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return inofs.Attr{}, mapped
	}
	f.recordOp("stat", nil, start, 0)
	attr := f.internObservedOptions(resp.Attr, 0, false, receipt != nil)
	if receipt != nil && attr.Ino > inofs.RootIno {
		receipt.RecordPinned(attr.Ino)
	}
	return attr, nil
}

func (f *FS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	return f.getAttrWithPin(ctx, ino, nil)
}

func (f *FS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if f.cfg.ReadOnly {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if req.Size != nil && *req.Size < 0 {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	casOpts, _ := inofs.WriteCASFrom(ctx)
	if req.ExpectedRevision == 0 && casOpts.Strict && casOpts.ExpectedRevision > 0 {
		req.ExpectedRevision = casOpts.ExpectedRevision
	}
	meta, ok := f.nodes.metaOf(ino)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}

	var modePtr *uint32
	if req.Mode != nil {
		m := *req.Mode & 0o7777
		if req.KillSUIDGID {
			m &^= 0o6000
		}
		modePtr = &m
	} else if req.KillSUIDGID {
		curMode := meta.mode
		if curMode == 0 && !meta.explicitZeroMode {
			curAttr, gerr := f.GetAttr(ctx, ino)
			if gerr != nil {
				return inofs.Attr{}, gerr
			}
			curMode = curAttr.Mode
		}
		cleared := curMode &^ 0o4000
		if cleared&0o0010 != 0 {
			cleared &^= 0o2000
		}
		if cleared != curMode {
			modePtr = &cleared
		}
	}

	var mtimePtr *int64
	if req.Mtime != nil {
		ms := req.Mtime.UnixMilli()
		mtimePtr = &ms
	}

	if modePtr == nil && req.Size == nil && mtimePtr == nil {
		attr, err := f.GetAttr(ctx, ino)
		if err != nil {
			return inofs.Attr{}, err
		}
		if req.ExpectedRevision != 0 && attr.Revision != req.ExpectedRevision {
			return inofs.Attr{}, inofs.ErrConflictRevision
		}
		return attr, nil
	}

	explicitRev := req.ExpectedRevision
	rev := explicitRev
	if rev == 0 && req.Size != nil {
		rev = meta.revision
	}

	attempts := maxMetaRetries
	if explicitRev != 0 {
		attempts = 1
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if rev == 0 && req.Size != nil {
			fresh, gerr := f.GetAttr(ctx, ino)
			if gerr != nil {
				return inofs.Attr{}, gerr
			}
			rev = fresh.Revision
		}

		wireReq := client.V2MetaSetAttrRequest{
			View:             f.cfg.View,
			NodeID:           meta.nodeID,
			ExpectedRevision: rev,
			Mode:             modePtr,
			Size:             req.Size,
			MtimeMs:          mtimePtr,
		}
		if req.Size != nil {
			f.invalidateReadPlans(ino)
		}
		start := time.Now()
		resp, err := f.cfg.Client.V2MetaSetAttr(ctx, wireReq)
		f.recordOp("mutation", err, start, 0)
		if err == nil {
			f.invalidateReadPlans(ino)
			return f.internObservedMode(resp.Attr, 0, modePtr != nil && *modePtr == 0), nil
		}
		if req.Size != nil {
			// A size-changing SetAttr (including Create/Open O_TRUNC) may have
			// committed on the server even when the response is lost or fails.
			// Invalidate cached read plans before returning or retrying so a
			// subsequent ReadAt before GetAttr never serves stale inline bytes.
			f.invalidateReadPlans(ino)
		}
		lastErr = err
		if explicitRev == 0 && (f.isRevisionConflict(err) || isExtentTransientRetryable(err)) {
			if attempt+1 < attempts {
				if isExtentTransientRetryable(err) {
					if berr := waitBackoff(ctx, retryDelay(attempt, err)); berr != nil {
						return inofs.Attr{}, berr
					}
				}
				fresh, gerr := f.GetAttr(ctx, ino)
				if gerr != nil {
					return inofs.Attr{}, gerr
				}
				rev = fresh.Revision
				continue
			}
		}
		return inofs.Attr{}, f.mutationError(err)
	}
	return inofs.Attr{}, f.mutationError(lastErr)
}

// ErrPublishedCursor marks a protocol violation that must stop this traversal.
var ErrPublishedCursor = publishedProtocolError("published readdir repeated a cursor")

func (f *FS) fetchDirPage(ctx context.Context, ino uint64, cursor string, limit int, names map[string]bool) (*client.V2MetaReadDirResponse, error) {
	if limit < 0 {
		return nil, inofs.ErrInvalid
	}
	dirID, ok := f.nodes.nodeID(ino)
	if !ok {
		return nil, inofs.ErrStale
	}
	if limit == 0 {
		limit = defaultReadDirPageLimit
	}
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaReadDir(ctx, client.V2MetaReadDirRequest{
		View:         f.cfg.View,
		DirID:        dirID,
		Cursor:       cursor,
		Limit:        limit,
		IncludeAttrs: true,
	})
	if err != nil {
		mapped := f.mapError(err)
		f.recordOp("list", err, start, 0)
		return nil, mapped
	}
	if err := f.validatePublishedReadDirResponse(resp, names); err != nil {
		mapped := f.mapError(err)
		f.recordOp("list", err, start, 0)
		return nil, mapped
	}
	if f.isPublishedView() {
		if _, err := f.publishedDirPage(ino, resp, false); err != nil {
			f.recordOp("list", err, start, 0)
			return nil, err
		}
	}
	if resp.NextCursor != "" && resp.NextCursor == cursor {
		if f.isPublishedView() {
			f.recordOp("list", ErrPublishedCursor, start, 0)
			return nil, ErrPublishedCursor
		}
		resp.NextCursor = ""
	}
	f.recordOp("list", nil, start, 0)
	return resp, nil
}

func (f *FS) publishedDirPage(ino uint64, resp *client.V2MetaReadDirResponse, commit bool) (inofs.DirPage, error) {
	// Check and intern under the same lock. A competing stream may have
	// committed a different identity since the page was fetched.
	t := f.nodes
	var entries []inofs.DirEntry
	var prev []int64
	if commit {
		entries = make([]inofs.DirEntry, len(resp.Entries))
		prev = make([]int64, len(entries))
	}
	apply := func(matches inofs.PublishedNameCheck) error {
		if matches != nil {
			for _, e := range resp.Entries {
				if !matches(e.Name, e.NodeID, publishedEntryAttr(e)) {
					return inofs.ErrAgain
				}
			}
		}

		t.mu.Lock()
		defer t.mu.Unlock()
		if err := t.checkPublishedNamesLocked(ino, resp.Entries); err != nil || !commit {
			return err
		}
		for i, item := range resp.Entries {
			e := &entries[i]
			e.Name, e.Kind = item.Name, v2KindToInofs(item.Kind)
			if item.Attr == nil {
				// A name alone cannot renew permissions or prefetch content.
				e.Ino = t.internNameLocked(client.V2MetaAttr{NodeID: item.NodeID, Kind: item.Kind}, ino)
			} else {
				a, old := t.internWithPinsLocked(*item.Attr, ino, false, 0)
				if item.Attr.Revision == 0 {
					a.Revision = 0
				}
				e.Ino, e.Attr, prev[i] = a.Ino, &a, old
			}
			t.setDentryHintLocked(ino, item.Name, e.Ino)
		}

		return nil
	}
	var err error
	if guard := f.cfg.WithPublishedPage; guard != nil {
		err = guard(ino, apply)
	} else {
		err = apply(nil)
	}
	if err != nil {
		return inofs.DirPage{}, err
	}
	for i, e := range entries {
		if e.Attr != nil {
			f.observeRevision(*e.Attr, prev[i])
		}
	}
	return inofs.DirPage{Entries: entries, NextCursor: resp.NextCursor}, nil
}

// PreparePublishedPage delays interning until a traversal accepts the cursor.
func (f *FS) PreparePublishedPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, inofs.PublishedPageAction, error) {
	resp, err := f.fetchDirPage(ctx, ino, cursor, limit, nil)
	if err != nil {
		return inofs.DirPage{}, nil, err
	}
	preview := inofs.DirPage{NextCursor: resp.NextCursor, Entries: make([]inofs.DirEntry, len(resp.Entries))}
	for i, e := range resp.Entries {
		preview.Entries[i].Name = e.Name
	}
	return preview, func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
		page, err := f.publishedDirPage(ino, resp, commit)
		if err != nil || commit {
			return page, err
		}
		if aliases != nil {
			err = checkPublishedAliases(resp.Entries, aliases)
		}
		return preview, err
	}, nil
}

// ReadDirPage implements inofs.DirStreamFS for cursor-paginated directory reads.
func (f *FS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	resp, err := f.fetchDirPage(ctx, ino, cursor, limit, nil)
	if err != nil {
		return inofs.DirPage{}, err
	}
	if f.isPublishedView() {
		if ctx.Err() != nil {
			return inofs.DirPage{}, ctx.Err()
		}
		return f.publishedDirPage(ino, resp, true)
	}
	return f.internDirPage(ino, resp), nil
}

// SeedMountRoot installs a validated main-root snapshot before Start.
func (f *FS) SeedMountRoot(root client.V2MetaAttr, page *client.V2MetaReadDirResponse) (inofs.Attr, inofs.DirPage) {
	attr := f.nodes.pinRoot(root.NodeID, root)
	f.rootSeeded = true
	return attr, f.internDirPage(attr.Ino, page)
}

func (f *FS) internDirPage(ino uint64, resp *client.V2MetaReadDirResponse) inofs.DirPage {
	entries := make([]inofs.DirEntry, 0, len(resp.Entries))
	for _, item := range resp.Entries {
		var v2attr client.V2MetaAttr
		if item.Attr != nil {
			v2attr = *item.Attr
			if v2attr.NodeID == "" {
				v2attr.NodeID = item.NodeID
			}
			if v2attr.Kind == "" {
				v2attr.Kind = item.Kind
			}
		} else {
			v2attr = client.V2MetaAttr{
				NodeID:  item.NodeID,
				Kind:    item.Kind,
				Virtual: item.Virtual,
			}
		}
		attr := f.internObserved(v2attr, ino)
		f.nodes.setDentryHint(ino, item.Name, attr.Ino)
		attrCopy := attr
		entries = append(entries, inofs.DirEntry{
			Ino:  attr.Ino,
			Name: item.Name,
			Kind: attr.Kind,
			Attr: &attrCopy,
		})
	}
	return inofs.DirPage{Entries: entries, NextCursor: resp.NextCursor}
}

func (f *FS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if f.isPublishedView() {
		var all client.V2MetaReadDirResponse
		seen := make(map[string]bool)
		names := make(map[string]bool)
		for cursor := ""; ; {
			page, err := f.fetchDirPage(ctx, ino, cursor, defaultReadDirPageLimit, names)
			if err != nil {
				return nil, err
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cursor = page.NextCursor
			if seen[cursor] {
				return nil, ErrPublishedCursor
			}
			all.Entries = append(all.Entries, page.Entries...)
			if cursor == "" {
				if err := checkPublishedAliases(all.Entries, make(map[string]inofs.Attr)); err != nil {
					return nil, err
				}
				accepted, err := f.publishedDirPage(ino, &all, true)
				return accepted.Entries, err
			}
			seen[cursor] = true
		}
	}
	var (
		entries []inofs.DirEntry
		cursor  string
	)
	for {
		page, err := f.ReadDirPage(ctx, ino, cursor, defaultReadDirPageLimit)
		if err != nil {
			return nil, err
		}
		entries = append(entries, page.Entries...)
		if page.NextCursor == "" || page.NextCursor == cursor {
			break
		}
		cursor = page.NextCursor
	}
	return entries, nil
}

func (f *FS) ReadLink(ctx context.Context, ino uint64) (string, error) {
	nodeID, ok := f.nodes.nodeID(ino)
	if !ok {
		return "", inofs.ErrStale
	}
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaReadLink(ctx, client.V2MetaReadLinkRequest{
		View:   f.cfg.View,
		NodeID: nodeID,
	})
	if err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return "", mapped
	}
	if err := f.validatePublishedReadLinkResponse(resp); err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return "", mapped
	}
	f.recordOp("stat", nil, start, 0)
	return resp.Target, nil
}

func (f *FS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	if f.cfg.ReadOnly {
		return inofs.Attr{}, nil, inofs.ErrReadOnly
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}
	parentID, ok := f.nodes.nodeID(parent)
	if !ok {
		return inofs.Attr{}, nil, inofs.ErrStale
	}
	perm := mode & 0o7777
	exclusive := int(flags)&os.O_EXCL != 0
	layout := f.cfg.DefaultLayout

	start := time.Now()
	resp, err := f.cfg.Client.V2MetaCreate(ctx, client.V2MetaCreateRequest{
		View:      f.cfg.View,
		ParentID:  parentID,
		Name:      name,
		Mode:      &perm,
		Layout:    layout,
		Exclusive: exclusive,
	})
	f.recordOp("write", err, start, 0)
	if err != nil && !exclusive && client.IsV2MetaLayoutConflict(err) {
		altLayout := "extent"
		if layout == "extent" {
			altLayout = "single"
		}
		start = time.Now()
		resp, err = f.cfg.Client.V2MetaCreate(ctx, client.V2MetaCreateRequest{
			View:      f.cfg.View,
			ParentID:  parentID,
			Name:      name,
			Mode:      &perm,
			Layout:    altLayout,
			Exclusive: false,
		})
		f.recordOp("write", err, start, 0)
	}
	if err != nil {
		return inofs.Attr{}, nil, f.mutationError(err)
	}

	receipt := inofs.LookupPinFrom(ctx)
	pins := 1 // pin owned by the returned remoteFile handle
	if receipt != nil {
		pins++ // additional lookup pin handed off via receipt
	}
	attr := f.internObservedWithPins(resp.Attr, parent, perm == 0, pins)
	f.nodes.setDentryHint(parent, name, attr.Ino)
	if int(flags)&os.O_TRUNC != 0 && attr.Size > 0 {
		var zero int64
		if truncated, terr := f.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Size: &zero}); terr != nil {
			for range pins {
				f.UnpinIno(attr.Ino)
			}
			return inofs.Attr{}, nil, terr
		} else {
			attr = truncated
		}
	}
	if receipt != nil && attr.Ino > inofs.RootIno {
		receipt.RecordPinned(attr.Ino)
	}
	return attr, &remoteFile{
		fs:       f,
		ino:      attr.Ino,
		writable: inofs.IsWriteFlags(flags | uint32(os.O_RDWR)),
	}, nil
}

func (f *FS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	writable := inofs.IsWriteFlags(flags)
	if f.cfg.ReadOnly && writable {
		return nil, inofs.ErrReadOnly
	}
	meta, ok := f.nodes.pinMetaOf(ino)
	if !ok {
		return nil, inofs.ErrStale
	}
	if meta.kind == inofs.KindDir && writable {
		f.UnpinIno(ino)
		return nil, inofs.ErrIsDir
	}
	if writable && int(flags)&os.O_TRUNC != 0 && meta.kind == inofs.KindRegular {
		var zero int64
		attr, err := f.SetAttr(ctx, ino, inofs.SetAttrRequest{Size: &zero})
		if err != nil {
			f.UnpinIno(ino)
			return nil, err
		}
		if receipt := inofs.OpenAttrReceiptFrom(ctx); receipt != nil {
			receipt.RecordAttr(attr)
		}
	}
	return &remoteFile{
		fs:       f,
		ino:      ino,
		writable: writable,
	}, nil
}

func (f *FS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	if f.cfg.ReadOnly {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	parentID, ok := f.nodes.nodeID(parent)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	perm := mode & 0o7777
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaMkdir(ctx, client.V2MetaMkdirRequest{
		View:     f.cfg.View,
		ParentID: parentID,
		Name:     name,
		Mode:     &perm,
	})
	f.recordOp("mutation", err, start, 0)
	if err != nil {
		return inofs.Attr{}, f.mutationError(err)
	}
	receipt := inofs.LookupPinFrom(ctx)
	attr := f.internObservedOptions(resp.Attr, parent, perm == 0, receipt != nil)
	if receipt != nil && attr.Ino > inofs.RootIno {
		receipt.RecordPinned(attr.Ino)
	}
	f.nodes.setDentryHint(parent, name, attr.Ino)
	return attr, nil
}

func (f *FS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	if f.cfg.ReadOnly {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, err
	}
	if target == "" {
		return inofs.Attr{}, inofs.ErrInvalid
	}
	if len(target) > inofs.MaxPathLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}
	parentID, ok := f.nodes.nodeID(parent)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaSymlink(ctx, client.V2MetaSymlinkRequest{
		View:     f.cfg.View,
		ParentID: parentID,
		Name:     name,
		Target:   target,
	})
	f.recordOp("mutation", err, start, 0)
	if err != nil {
		return inofs.Attr{}, f.mutationError(err)
	}
	receipt := inofs.LookupPinFrom(ctx)
	attr := f.internObservedOptions(resp.Attr, parent, false, receipt != nil)
	if receipt != nil && attr.Ino > inofs.RootIno {
		receipt.RecordPinned(attr.Ino)
	}
	f.nodes.setDentryHint(parent, name, attr.Ino)
	return attr, nil
}

func (f *FS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if f.cfg.ReadOnly {
		return inofs.Attr{}, inofs.ErrReadOnly
	}
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	srcNodeID, ok := f.nodes.nodeID(ino)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	dstParentID, ok := f.nodes.nodeID(newParent)
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaLink(ctx, client.V2MetaLinkRequest{
		View:        f.cfg.View,
		SrcNodeID:   srcNodeID,
		DstParentID: dstParentID,
		DstName:     newName,
	})
	f.recordOp("mutation", err, start, 0)
	if err != nil {
		return inofs.Attr{}, f.mutationError(err)
	}
	receipt := inofs.LookupPinFrom(ctx)
	attr := f.internObservedOptions(resp.Attr, 0, false, receipt != nil)
	if receipt != nil && attr.Ino > inofs.RootIno {
		receipt.RecordPinned(attr.Ino)
	}
	f.nodes.setDentryHint(newParent, newName, attr.Ino)
	return attr, nil
}

func (f *FS) Unlink(ctx context.Context, parent uint64, name string) error {
	if f.cfg.ReadOnly {
		return inofs.ErrReadOnly
	}
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	parentID, ok := f.nodes.nodeID(parent)
	if !ok {
		return inofs.ErrStale
	}
	start := time.Now()
	_, err := f.cfg.Client.V2MetaUnlink(ctx, client.V2MetaUnlinkRequest{
		View:     f.cfg.View,
		ParentID: parentID,
		Name:     name,
	})
	f.recordOp("mutation", err, start, 0)
	if err != nil {
		return f.mutationError(err)
	}
	if childIno, ok := f.nodes.takeDentryHint(parent, name); ok {
		f.invalidateReadPlans(childIno)
	}
	return nil
}

func (f *FS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if f.cfg.ReadOnly {
		return inofs.ErrReadOnly
	}
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	parentID, ok := f.nodes.nodeID(parent)
	if !ok {
		return inofs.ErrStale
	}
	start := time.Now()
	_, err := f.cfg.Client.V2MetaRmdir(ctx, client.V2MetaRmdirRequest{
		View:     f.cfg.View,
		ParentID: parentID,
		Name:     name,
	})
	f.recordOp("mutation", err, start, 0)
	if err != nil {
		return f.mutationError(err)
	}
	_, _ = f.nodes.takeDentryHint(parent, name)
	return nil
}

func (f *FS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if f.cfg.ReadOnly {
		return inofs.ErrReadOnly
	}
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	if flags&(inofs.RenameExchange|inofs.RenameWhiteout) != 0 {
		return inofs.ErrInvalid
	}
	if flags&^inofs.RenameNoReplace != 0 {
		return inofs.ErrInvalid
	}
	oldParentID, ok := f.nodes.nodeID(oldParent)
	if !ok {
		return inofs.ErrStale
	}
	newParentID, ok := f.nodes.nodeID(newParent)
	if !ok {
		return inofs.ErrStale
	}

	// Inspect the source kind authoritatively via /v2/meta/lookup so rename
	// routes cleanly to rename-dir vs rename-file.
	srcLookupStart := time.Now()
	srcResp, err := f.cfg.Client.V2MetaLookup(ctx, client.V2MetaLookupRequest{
		View:     f.cfg.View,
		ParentID: oldParentID,
		Name:     oldName,
	})
	f.recordOp("stat", err, srcLookupStart, 0)
	if err != nil {
		return f.mapError(err)
	}
	srcAttr := f.nodes.intern(srcResp.Attr, oldParent)
	noReplace := flags&inofs.RenameNoReplace != 0

	start := time.Now()
	if srcResp.Attr.Kind == client.V2MetaKindDir {
		if noReplace {
			if oldParent == newParent && oldName == newName {
				return inofs.ErrExist
			}
			_, dstErr := f.cfg.Client.V2MetaLookup(ctx, client.V2MetaLookupRequest{
				View:     f.cfg.View,
				ParentID: newParentID,
				Name:     newName,
			})
			if dstErr == nil {
				return inofs.ErrExist
			}
			if !client.IsV2MetaNotFound(dstErr) {
				return f.mapError(dstErr)
			}
		}
		_, err = f.cfg.Client.V2MetaRenameDir(ctx, client.V2MetaRenameDirRequest{
			View:              f.cfg.View,
			SrcParentID:       oldParentID,
			SrcName:           oldName,
			DstParentID:       newParentID,
			DstName:           newName,
			ExpectedSrcNodeID: srcResp.Attr.NodeID,
			ReplaceEmptyDest:  !noReplace,
		})
	} else {
		_, err = f.cfg.Client.V2MetaRenameFile(ctx, client.V2MetaRenameFileRequest{
			View:              f.cfg.View,
			SrcParentID:       oldParentID,
			SrcName:           oldName,
			DstParentID:       newParentID,
			DstName:           newName,
			ExpectedSrcNodeID: srcResp.Attr.NodeID,
			NoReplace:         noReplace,
		})
	}
	f.recordOp("mutation", err, start, 0)
	if err != nil {
		return f.mutationError(err)
	}
	f.nodes.setParentHint(srcAttr.Ino, newParent)
	_, _ = f.nodes.takeDentryHint(oldParent, oldName)
	if replacedIno, ok := f.nodes.takeDentryHint(newParent, newName); ok && replacedIno != srcAttr.Ino {
		f.invalidateReadPlans(replacedIno)
	}
	f.nodes.setDentryHint(newParent, newName, srcAttr.Ino)
	f.invalidateReadPlans(srcAttr.Ino)
	return nil
}

func (f *FS) Fsync(context.Context, uint64, bool) error { return nil }
func (f *FS) FsyncDir(context.Context, uint64) error    { return nil }
func (f *FS) Flush(context.Context, uint64) error       { return nil }

func (f *FS) StatFS(context.Context) (inofs.StatFS, error) {
	return inofs.DefaultStatFS(), nil
}

/* Batch Operations */

func (f *FS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	if f.cfg.ReadOnly {
		return nil, inofs.ErrReadOnly
	}
	results := make([]inofs.BatchCreateResult, len(items))
	if len(items) == 0 {
		return results, nil
	}

	caps := f.currentCaps()
	maxItems := caps.MaxBatchCreateItems
	if maxItems <= 0 || maxItems > defaultMaxBatchCreateItems {
		maxItems = defaultMaxBatchCreateItems
	}
	maxBytes := caps.MaxBatchCreateBytes
	if maxBytes <= 0 || maxBytes > defaultMaxBatchCreateBytes {
		maxBytes = defaultMaxBatchCreateBytes
	}
	inlineLimit := f.effectiveInlineThreshold(caps)

	type pendingEntry struct {
		origIdx             int
		parentIno           uint64
		item                inofs.BatchCreateItem
		wire                client.V2MetaBatchCreateItem
		encodedBytes        int64
		deferredData        []byte
		deferredMtime       *time.Time
		optimisticExclusive bool
	}

	var batch []pendingEntry
	var batchBytes int64

	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		wireItems := make([]client.V2MetaBatchCreateItem, len(batch))
		opName := "mutation"
		for i, p := range batch {
			wireItems[i] = p.wire
			if p.item.Kind == "" || p.item.Kind == inofs.KindRegular {
				opName = "write"
			}
		}
		start := time.Now()
		resp, err := f.cfg.Client.V2MetaBatchCreate(ctx, client.V2MetaBatchCreateRequest{
			View:  f.cfg.View,
			Items: wireItems,
		})
		f.recordOp(opName, err, start, uint64(batchBytes))
		if err != nil {
			mapped := f.mutationError(err)
			for _, p := range batch {
				results[p.origIdx] = inofs.BatchCreateResult{Err: mapped}
			}
			batch = batch[:0]
			batchBytes = 0
			return mapped
		}
		for i, p := range batch {
			if i >= len(resp.Items) {
				results[p.origIdx] = inofs.BatchCreateResult{Err: inofs.ErrInvalid}
				continue
			}
			res := resp.Items[i]
			if res.Error != nil {
				rawErr := res.Error.ToError(0)
				if !p.item.Exclusive && ((p.optimisticExclusive && client.IsV2MetaAlreadyExists(rawErr)) || client.IsV2MetaLayoutConflict(rawErr)) {
					attr, ferr := f.fallbackBatchCreateItem(ctx, p.item)
					if ferr != nil {
						results[p.origIdx] = inofs.BatchCreateResult{Err: ferr}
					} else {
						results[p.origIdx] = inofs.BatchCreateResult{Attr: attr}
					}
					continue
				}
				results[p.origIdx] = inofs.BatchCreateResult{Err: f.mutationError(rawErr)}
				continue
			}
			if res.Attr == nil {
				results[p.origIdx] = inofs.BatchCreateResult{Err: inofs.ErrInvalid}
				continue
			}
			expectZero := p.wire.Mode != nil && *p.wire.Mode == 0
			receipt := inofs.LookupPinFrom(ctx)
			attr := f.internObservedOptions(*res.Attr, p.parentIno, expectZero, receipt != nil)
			if receipt != nil {
				receipt.RecordPinned(attr.Ino)
			}
			f.nodes.setDentryHint(p.parentIno, p.wire.Name, attr.Ino)
			if len(p.deferredData) > 0 {
				sz := int64(len(p.deferredData))
				writeCtx := ctx
				if p.deferredMtime != nil {
					writeCtx = inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: p.deferredMtime})
				}
				updated, werr := f.WriteSegments(writeCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: p.deferredData}}, &sz)
				if werr != nil {
					results[p.origIdx] = inofs.BatchCreateResult{Err: werr}
					continue
				}
				attr = updated
				if p.deferredMtime != nil && !attr.Mtime.Truncate(time.Millisecond).Equal(p.deferredMtime.Truncate(time.Millisecond)) {
					if mAttr, merr := f.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mtime: p.deferredMtime}); merr == nil {
						attr = mAttr
					}
				}
			}
			results[p.origIdx] = inofs.BatchCreateResult{Attr: attr}
		}
		batch = batch[:0]
		batchBytes = 0
		return nil
	}

	for idx, item := range items {
		if err := inofs.ValidateName(item.Name); err != nil {
			results[idx] = inofs.BatchCreateResult{Err: err}
			continue
		}
		parentID, ok := f.nodes.nodeID(item.ParentIno)
		if !ok {
			results[idx] = inofs.BatchCreateResult{Err: inofs.ErrStale}
			continue
		}

		kind := item.Kind
		if kind == "" {
			kind = inofs.KindRegular
		}
		wire := client.V2MetaBatchCreateItem{
			ParentID:  parentID,
			Name:      item.Name,
			Kind:      inofsKindToV2(kind),
			Exclusive: item.Exclusive,
		}
		if item.Mtime != nil {
			ms := item.Mtime.UnixMilli()
			wire.MtimeMs = &ms
		}

		var (
			encodedBytes        int64
			deferredData        []byte
			deferredMtime       *time.Time
			optimisticExclusive bool
		)
		switch kind {
		case inofs.KindDir:
			perm := item.Mode & 0o7777
			wire.Mode = &perm
		case inofs.KindSymlink:
			if item.Target == "" {
				results[idx] = inofs.BatchCreateResult{Err: inofs.ErrInvalid}
				continue
			}
			if len(item.Target) > inofs.MaxPathLen {
				results[idx] = inofs.BatchCreateResult{Err: inofs.ErrNameTooLong}
				continue
			}
			wire.Target = item.Target
		default:
			perm := item.Mode & 0o7777
			wire.Mode = &perm
			encLen := int64(base64.StdEncoding.EncodedLen(len(item.Data)))
			if int64(len(item.Data)) > inlineLimit || encLen > maxBytes {
				wire.Layout = "extent"
				deferredData = item.Data
				if item.MtimeExplicit {
					deferredMtime = item.Mtime
				}
			} else {
				wire.Layout = f.cfg.DefaultLayout
				if len(item.Data) > 0 {
					wire.Layout = "single"
					wire.InitialInlineDataBase64 = base64.StdEncoding.EncodeToString(item.Data)
					encodedBytes = encLen
					// V2MetaBatchCreate requires Exclusive=true whenever InitialInlineData
					// is provided. Use optimistic Exclusive=true for 1-RTT creation of new
					// files and fall back cleanly on AlreadyExists when !item.Exclusive.
					if !item.Exclusive {
						wire.Exclusive = true
						optimisticExclusive = true
					}
				}
			}
		}

		if len(batch) >= maxItems || (len(batch) > 0 && batchBytes+encodedBytes > maxBytes) {
			if err := flushBatch(); err != nil {
				return results, err
			}
		}
		batch = append(batch, pendingEntry{
			origIdx:             idx,
			parentIno:           item.ParentIno,
			item:                item,
			wire:                wire,
			encodedBytes:        encodedBytes,
			deferredData:        deferredData,
			deferredMtime:       deferredMtime,
			optimisticExclusive: optimisticExclusive,
		})
		batchBytes += encodedBytes
	}

	if err := flushBatch(); err != nil {
		return results, err
	}
	return results, nil
}

func (f *FS) fallbackBatchCreateItem(ctx context.Context, item inofs.BatchCreateItem) (inofs.Attr, error) {
	attr, fh, err := f.Create(ctx, item.ParentIno, item.Name, item.Mode, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		return inofs.Attr{}, err
	}
	if fh != nil {
		defer func() { _ = fh.Release(ctx) }()
	}
	var mtimeFolded bool
	if len(item.Data) > 0 {
		sz := int64(len(item.Data))
		writeCtx := ctx
		if item.Mtime != nil && item.MtimeExplicit {
			writeCtx = inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{Mtime: item.Mtime})
		}
		updated, werr := f.WriteSegments(writeCtx, attr.Ino, []inofs.WriteSegment{{Offset: 0, Data: item.Data}}, &sz)
		if werr != nil {
			return inofs.Attr{}, werr
		}
		attr = updated
		if item.Mtime != nil && item.MtimeExplicit && attr.Mtime.Truncate(time.Millisecond).Equal(item.Mtime.Truncate(time.Millisecond)) {
			mtimeFolded = true
		}
	}
	if item.Mtime != nil && item.MtimeExplicit && !mtimeFolded {
		if mAttr, merr := f.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mtime: item.Mtime}); merr == nil {
			attr = mAttr
		}
	}
	return attr, nil
}

func (f *FS) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	out := make(map[uint64][]byte, len(inos))
	files := make([]inofs.PublishedRead, 0, len(inos))
	seen := make(map[uint64]struct{}, len(inos))
	for _, ino := range inos {
		if _, dup := seen[ino]; dup {
			continue
		}
		seen[ino] = struct{}{}
		nodeID, ok := f.nodes.nodeID(ino)
		if !ok {
			continue
		}
		files = append(files, inofs.PublishedRead{Ino: ino, NodeID: nodeID})
	}

	return out, f.batchRead(ctx, files, false, nil, out)
}

// PublishedBatchRead delivers each proven shard before issuing the next RPC.
// Skipped and unrequested files cannot acquire a negative result.
func (f *FS) PublishedBatchRead(ctx context.Context, files []inofs.PublishedRead, demand bool, deliver func([]inofs.PublishedResult)) error {
	if !f.isPublishedView() || !f.publishedVerified.Load() || deliver == nil {
		return publishedProtocolError("unverified published batch")
	}
	return f.batchRead(ctx, files, demand, deliver, nil)
}

func (f *FS) batchRead(ctx context.Context, files []inofs.PublishedRead, demand bool, deliver func([]inofs.PublishedResult), out map[uint64][]byte) error {
	strict := deliver != nil
	var partialErr error
	caps := f.currentCaps()
	maxItems := caps.MaxBatchReadItems
	if maxItems <= 0 || maxItems > defaultMaxBatchReadItems {
		maxItems = defaultMaxBatchReadItems
	}

	maxBytes := int64(caps.MaxBatchReadBytes)
	if maxBytes <= 0 {
		maxBytes = defaultMaxBatchReadBytes
	}
	for offset := 0; offset < len(files); {
		n := min(maxItems, len(files)-offset)
		ids := make([]string, 0, n)
		byID := make(map[string]int, n)
		left := maxBytes
		for offset < len(files) && len(ids) < maxItems {
			i := offset
			p := files[i]
			if strict {
				id, a, ok := f.PublishedSnapshot(p.Ino)
				if !ok || p.NodeID != id || p.Revision <= 0 || p.Revision != a.Revision || a.Kind != inofs.KindRegular || p.Size < 0 || p.Size != a.Size || p.Size > maxBytes {
					offset++
					continue
				}
				if p.Size > left {
					break
				}
				left -= p.Size
			}
			ids = append(ids, p.NodeID)
			byID[p.NodeID] = i
			offset++
		}
		if len(ids) == 0 || (strict && left == maxBytes) {
			continue
		}
		start := time.Now()
		req := client.V2MetaBatchReadRequest{View: f.cfg.View, NodeIDs: ids}
		var resp *client.V2MetaBatchReadResponse
		var err error
		if strict {
			resp, err = f.cfg.Client.V2MetaPublishedBatchRead(ctx, req, demand)
		} else {
			resp, err = f.cfg.Client.V2MetaBatchRead(ctx, req)
		}
		var totalBytes uint64
		if err == nil && f.isPublishedView() {
			totalBytes, err = f.acceptPublishedBatch(resp, byID, files, deliver, out)
		} else if err == nil {
			for _, item := range resp.Items {
				if item.Status != client.V2MetaBatchStatusOK {
					continue
				}
				index, ok := byID[item.NodeID]
				if !ok {
					continue
				}
				data, decErr := base64.StdEncoding.DecodeString(item.InlineDataBase64)
				if decErr != nil {
					continue
				}
				ino := files[index].Ino
				out[ino] = data
				totalBytes += uint64(len(data))
				if item.Revision > 0 {
					f.invalidateReadPlansOlderThan(ino, item.Revision)
					f.nodes.updateRevision(ino, item.Revision, int64(len(data)))
				}
			}
		}

		f.recordOp("read", err, start, totalBytes)
		if err != nil {
			mapped := f.mapError(err)
			if strict && ctx.Err() == nil && client.CanFallbackPublishedBatch(mapped) {
				// Only undelivered members fall back. Other shards still have a chance.
				partialErr = mapped
				continue
			}
			return mapped
		}
	}
	return partialErr
}

func (f *FS) acceptPublishedBatch(resp *client.V2MetaBatchReadResponse, byID map[string]int, files []inofs.PublishedRead, deliver func([]inofs.PublishedResult), out map[uint64][]byte) (uint64, error) {
	if err := f.validatePublishedBatchReadResponse(resp); err != nil {
		return 0, err
	}
	decoded := make([][]byte, len(resp.Items))
	var seen map[string]bool
	if deliver == nil {
		seen = make(map[string]bool, len(byID))
	}
	for i, item := range resp.Items {
		index, requested := byID[item.NodeID]
		if deliver == nil && requested {
			if seen[item.NodeID] {
				return 0, publishedProtocolError("duplicate published batch member")
			}
			seen[item.NodeID] = true
		}
		if item.Status != client.V2MetaBatchStatusOK {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(item.InlineDataBase64)
		if err != nil {
			return 0, publishedProtocolError("decode published batch-read inline data")
		}
		// Explicit calls update node attributes. Validate the entire response
		// before a malformed length can become cached EOF.
		if deliver == nil && requested {
			size, rev := int64(len(raw)), item.Revision
			if a := item.Attr; a != nil {
				if a.Size != size || a.Kind != client.V2MetaKindFile || (rev > 0 && a.Revision > 0 && a.Revision != rev) {
					return 0, publishedProtocolError("invalid published batch-read attributes")
				}
				rev = max(rev, a.Revision)
			}
			if live, ok := f.nodes.attrOf(files[index].Ino); ok && rev > 0 && live.Revision == rev && live.Size != size {
				return 0, publishedProtocolError("published batch-read changed size at the same revision")
			}
		}
		decoded[i] = raw
	}
	var totalBytes uint64
	if deliver != nil {
		if len(resp.Items) != len(byID) {
			return 0, publishedProtocolError("incomplete published batch")
		}
		results := make([]inofs.PublishedResult, len(resp.Items))
		for i, item := range resp.Items {
			index, ok := byID[item.NodeID]
			if !ok {
				return 0, publishedProtocolError("unexpected or duplicate published batch member")
			}
			delete(byID, item.NodeID)
			a := item.Attr
			if a != nil && (a.NodeID != item.NodeID || a.Kind != client.V2MetaKindFile) || item.Status != client.V2MetaBatchStatusOK && item.InlineDataBase64 != "" {
				return 0, publishedProtocolError("invalid published batch member")
			}
			r := &results[i]
			r.PublishedRead = files[index]
			switch item.Status {
			case client.V2MetaBatchStatusNotFound:
				r.Err = inofs.ErrNotFound
			case client.V2MetaBatchStatusAccessDenied:
				r.Err = inofs.ErrAccess
			case client.V2MetaBatchStatusOK:
				totalBytes += uint64(len(decoded[i]))
				if item.Revision != r.Revision || int64(len(decoded[i])) != r.Size || a != nil && (a.Size != r.Size || a.Revision != r.Revision) {
					r.Err = inofs.ErrAgain
				} else {
					r.Data = decoded[i]
				}
			default:
				r.Err = inofs.ErrAgain
			}
		}
		deliver(results)
		return totalBytes, nil
	}
	for i, item := range resp.Items {
		index, ok := byID[item.NodeID]
		if !ok {
			continue
		}
		ino := files[index].Ino
		if item.Attr != nil {
			attr := *item.Attr
			if attr.Revision == 0 && item.Revision > 0 {
				attr.Revision = item.Revision
			}
			updated, prior, accepted := f.nodes.updateExistingV2Attr(ino, attr)
			if !accepted {
				continue
			}
			f.observeRevision(updated, prior.Revision)
			if notify := f.cfg.OnPublishedRevision; notify != nil && (updated.Revision != prior.Revision || updated.Mode != prior.Mode) {
				notify(updated)
			}
		}
		if item.Status != client.V2MetaBatchStatusOK {
			continue
		}
		data := decoded[i]
		if item.Attr == nil && item.Revision > 0 {
			accepted, advanced := f.nodes.updateRevision(ino, item.Revision, int64(len(data)))
			if !accepted {
				continue
			}
			f.invalidateReadPlansOlderThan(ino, item.Revision)
			if advanced && f.cfg.OnPublishedRevision != nil {
				if a, ok := f.nodes.attrOf(ino); ok {
					f.cfg.OnPublishedRevision(a)
				}
			}
		}
		out[ino] = data
		totalBytes += uint64(len(data))
	}

	return totalBytes, nil
}

// PublishedSnapshot reads the local identity and content metadata without an RPC.
func (f *FS) PublishedSnapshot(ino uint64) (string, inofs.Attr, bool) {
	if !f.isPublishedView() || !f.publishedVerified.Load() {
		return "", inofs.Attr{}, false
	}
	m, ok := f.nodes.metaOf(ino)
	return m.nodeID, inofs.Attr{Ino: ino, Kind: m.kind, Size: m.size, Mode: m.mode, Revision: m.revision, StorageType: m.storageType, ContentLayout: m.contentLayout}, ok
}

// ResolveNodeID implements inofs.NodeIDResolver, exposing the persistent server
// node_id for a locally interned inode so writeback crash-recovery WAL entries
// survive process restarts.
func (f *FS) ResolveNodeID(ino uint64) (string, bool) {
	return f.nodes.nodeID(ino)
}

// InternNodeID implements inofs.NodeIDResolver, resolving a persisted server
// node_id back into a live local inode on mount startup recovery.
func (f *FS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	if nodeID == "" {
		return 0, inofs.ErrInvalid
	}
	if existing, ok := f.nodes.inoOf(nodeID); ok {
		return existing, nil
	}
	rootID, _ := f.nodes.nodeID(inofs.RootIno)
	if nodeID == rootID {
		return inofs.RootIno, nil
	}
	start := time.Now()
	resp, err := f.cfg.Client.V2MetaGetAttr(ctx, client.V2MetaGetAttrRequest{
		View:   f.cfg.View,
		NodeID: nodeID,
	})
	if err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return 0, mapped
	}
	if err := f.validatePublishedGetAttrResponse(resp, nodeID); err != nil {
		mapped := f.mapError(err)
		f.recordOp("stat", err, start, 0)
		return 0, mapped
	}
	f.recordOp("stat", nil, start, 0)
	attr := f.internObserved(resp.Attr, 0)
	return attr.Ino, nil
}
