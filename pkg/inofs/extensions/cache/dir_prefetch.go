package cache

import (
	"context"
	"sync"
	"time"
)

/* Directory-Neighborhood Lookup-Miss Prefetcher */

const (
	lookupPrefetchWindow         = time.Second
	lookupPrefetchCooldown       = time.Second
	lookupPrefetchThreshold      = 2
	lookupPrefetchMaxTrackedDirs = 1024
	lookupPrefetchConcurrency    = 4
	lookupPrefetchTimeout        = 5 * time.Second
)

type lookupDirState struct {
	misses      map[string]struct{}
	windowFrom  time.Time
	nextAllowed time.Time
}

type lookupDirPrefetcher struct {
	mu       sync.Mutex
	dirs     map[uint64]*lookupDirState
	inflight map[uint64]struct{}
	sem      chan struct{}
}

func newLookupDirPrefetcher() *lookupDirPrefetcher {
	return &lookupDirPrefetcher{
		dirs:     make(map[uint64]*lookupDirState),
		inflight: make(map[uint64]struct{}),
		sem:      make(chan struct{}, lookupPrefetchConcurrency),
	}
}

func (p *lookupDirPrefetcher) recordAndSchedule(parentIno uint64, name string, now time.Time) (bool, time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, busy := p.inflight[parentIno]; busy {
		return false, time.Time{}
	}

	st := p.dirs[parentIno]
	if st == nil {
		if len(p.dirs) >= lookupPrefetchMaxTrackedDirs {
			var oldestIno uint64
			var oldestAt time.Time
			first := true
			for ino, s := range p.dirs {
				if first || s.windowFrom.Before(oldestAt) {
					oldestIno, oldestAt, first = ino, s.windowFrom, false
				}
			}
			if !first {
				delete(p.dirs, oldestIno)
			}
		}
		st = &lookupDirState{
			misses:     make(map[string]struct{}, lookupPrefetchThreshold),
			windowFrom: now,
		}
		p.dirs[parentIno] = st
	}

	if now.Sub(st.windowFrom) > lookupPrefetchWindow {
		clear(st.misses)
		st.windowFrom = now
	}
	if len(st.misses) < lookupPrefetchThreshold {
		st.misses[name] = struct{}{}
	}
	if len(st.misses) < lookupPrefetchThreshold || now.Before(st.nextAllowed) {
		return false, time.Time{}
	}

	prevNext := st.nextAllowed
	st.nextAllowed = now.Add(lookupPrefetchCooldown)
	clear(st.misses)
	st.windowFrom = now
	p.inflight[parentIno] = struct{}{}
	return true, prevNext
}

func (p *lookupDirPrefetcher) abortSchedule(parentIno uint64, name string, prevNext time.Time) {
	p.mu.Lock()
	delete(p.inflight, parentIno)
	if st := p.dirs[parentIno]; st != nil {
		st.nextAllowed = prevNext
		if len(st.misses) < lookupPrefetchThreshold {
			st.misses[name] = struct{}{}
		}
	}
	p.mu.Unlock()
}

func (p *lookupDirPrefetcher) finish(parentIno uint64) {
	p.mu.Lock()
	delete(p.inflight, parentIno)
	p.mu.Unlock()
}

func (p *lookupDirPrefetcher) reset() {
	p.mu.Lock()
	clear(p.dirs)
	p.mu.Unlock()
}

func (c *FS) noteLookupMiss(parentIno uint64, name string) {
	if c.dirPrefetch == nil || c.cfg.DisableLookupDirPrefetch || !c.meta.dirEnabled() {
		return
	}
	if parentIno == 0 || name == "" || name == "." || name == ".." || isLockFileName(name) {
		return
	}
	now := time.Now()
	if c.meta.hasFreshDir(parentIno, now) {
		return
	}
	ok, prevNext := c.dirPrefetch.recordAndSchedule(parentIno, name, now)
	if !ok {
		return
	}
	spawned := c.spawnBGWithSem(c.dirPrefetch.sem, func(ctx context.Context) {
		defer c.dirPrefetch.finish(parentIno)
		if ctx.Err() != nil || c.meta.hasFreshDir(parentIno, time.Now()) {
			return
		}
		gen := c.cacheGen.Load()
		fence := c.meta.dirPrefetchSnapshot(parentIno)
		parentSnap := c.snapshotDirParentFor(parentIno)
		pctx, cancel := context.WithTimeout(ctx, lookupPrefetchTimeout)
		entries, err := c.Inner.ReadDir(pctx, parentIno)
		cancel()
		if err != nil || ctx.Err() != nil {
			return
		}
		if overlapped, _ := c.checkDirRenameOverlap(parentIno, parentSnap.renameSeq, parentSnap.affectingBefore); overlapped {
			return
		}
		activeWrites := c.snapshotActiveWrites()
		revAdvanced, installed := c.meta.putDirIfUnchangedWithActiveWrites(parentIno, entries, fence, activeWrites, time.Now(), true)
		if !installed {
			return
		}
		c.recordDirChildrenParentsIfUnchanged(parentIno, entries, parentSnap)
		for _, changedIno := range revAdvanced {
			c.data.invalidateInode(changedIno)
		}
		c.rememberPublished(entries, gen)
	})
	if !spawned {
		c.dirPrefetch.abortSchedule(parentIno, name, prevNext)
	}
}
