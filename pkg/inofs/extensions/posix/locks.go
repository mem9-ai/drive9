package posix

import (
	"context"
	"sort"
	"sync"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Mount-Local POSIX Byte-Range Lock Manager */

type heldLock struct {
	owner uint64
	pid   uint32
	start uint64
	end   uint64
	typ   inofs.LockType
}

func (l heldLock) overlaps(start, end uint64) bool {
	return l.start <= end && start <= l.end
}

func (l heldLock) conflicts(owner uint64, start, end uint64, typ inofs.LockType) bool {
	if l.owner == owner || !l.overlaps(start, end) {
		return false
	}
	return l.typ == inofs.LockWrite || typ == inofs.LockWrite
}

type lockWaiter struct {
	id    uint64
	ino   uint64
	start uint64
	end   uint64
	typ   inofs.LockType
}

// LockTable implements POSIX advisory byte-range locking (fcntl F_GETLK /
// F_SETLK / F_SETLKW) with interval splitting, coalescing, context
// cancellation, and wait-for-graph deadlock detection.
type LockTable struct {
	mu           sync.Mutex
	locks        map[uint64][]heldLock
	waiters      map[uint64][]lockWaiter
	nextWaiterID uint64
	changed      chan struct{}
}

// NewLockTable initializes an empty mount-local byte-range lock table.
func NewLockTable() *LockTable {
	return &LockTable{
		locks:   make(map[uint64][]heldLock),
		waiters: make(map[uint64][]lockWaiter),
		changed: make(chan struct{}),
	}
}

// Count returns the total number of currently held advisory byte-range locks.
func (t *LockTable) Count() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for _, list := range t.locks {
		total += len(list)
	}
	return total
}

// GetLk checks whether acquiring lk on ino would conflict with an existing lock.
func (t *LockTable) GetLk(_ context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	if lk.Start > lk.End {
		return inofs.FileLock{}, false, inofs.ErrInvalid
	}
	switch lk.Type {
	case inofs.LockUnlock:
		return inofs.FileLock{}, false, nil
	case inofs.LockRead, inofs.LockWrite:
	default:
		return inofs.FileLock{}, false, inofs.ErrInvalid
	}

	owner := lk.EffectiveOwner()
	t.mu.Lock()
	defer t.mu.Unlock()

	for _, held := range t.locks[ino] {
		if held.conflicts(owner, lk.Start, lk.End, lk.Type) {
			return inofs.FileLock{
				Start: held.start,
				End:   held.end,
				Type:  held.typ,
				PID:   held.pid,
				Owner: held.owner,
			}, true, nil
		}
	}
	return inofs.FileLock{}, false, nil
}

// SetLk acquires, upgrades, downgrades, or releases a POSIX byte-range lock.
func (t *LockTable) SetLk(ctx context.Context, ino uint64, lk inofs.FileLock, blocking bool) error {
	if lk.Start > lk.End {
		return inofs.ErrInvalid
	}
	switch lk.Type {
	case inofs.LockRead, inofs.LockWrite, inofs.LockUnlock:
	default:
		return inofs.ErrInvalid
	}

	owner := lk.EffectiveOwner()
	if lk.Type == inofs.LockUnlock {
		t.mu.Lock()
		t.removeRangeLocked(ino, owner, lk.Start, lk.End)
		t.notifyLocked()
		t.mu.Unlock()
		return nil
	}

	var waiterID uint64
	registered := false
	defer func() {
		if registered {
			t.mu.Lock()
			t.removeWaiterLocked(owner, waiterID)
			t.mu.Unlock()
		}
	}()

	for {
		t.mu.Lock()
		if t.tryAcquireLocked(ino, owner, lk.PID, lk.Start, lk.End, lk.Type) {
			if registered {
				t.removeWaiterLocked(owner, waiterID)
				registered = false
			}
			t.mu.Unlock()
			return nil
		}
		if !blocking {
			t.mu.Unlock()
			return inofs.ErrAgain
		}
		if t.wouldDeadlockLocked(owner, ino, lk.Start, lk.End, lk.Type) {
			t.mu.Unlock()
			return inofs.ErrDeadlock
		}
		if !registered {
			t.nextWaiterID++
			waiterID = t.nextWaiterID
			t.waiters[owner] = append(t.waiters[owner], lockWaiter{
				id:    waiterID,
				ino:   ino,
				start: lk.Start,
				end:   lk.End,
				typ:   lk.Type,
			})
			registered = true
		}
		ch := t.changed
		t.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (t *LockTable) tryAcquireLocked(ino uint64, owner uint64, pid uint32, start, end uint64, typ inofs.LockType) bool {
	for _, held := range t.locks[ino] {
		if held.conflicts(owner, start, end, typ) {
			return false
		}
	}
	downgraded := false
	existing := t.locks[ino]
	updated := make([]heldLock, 0, len(existing)+2)
	for _, held := range existing {
		if held.owner != owner || !held.overlaps(start, end) {
			updated = append(updated, held)
			continue
		}
		if held.typ == inofs.LockWrite && typ == inofs.LockRead {
			downgraded = true
		}
		if held.start < start {
			left := held
			left.end = start - 1
			updated = append(updated, left)
		}
		if held.end > end {
			right := held
			right.start = end + 1
			updated = append(updated, right)
		}
	}
	updated = append(updated, heldLock{
		owner: owner,
		pid:   pid,
		start: start,
		end:   end,
		typ:   typ,
	})
	t.locks[ino] = normalizeLocks(updated)
	if downgraded {
		t.notifyLocked()
	}
	return true
}

func (t *LockTable) removeRangeLocked(ino uint64, owner uint64, start, end uint64) {
	existing := t.locks[ino]
	if len(existing) == 0 {
		return
	}
	updated := make([]heldLock, 0, len(existing)+1)
	for _, held := range existing {
		if held.owner != owner || !held.overlaps(start, end) {
			updated = append(updated, held)
			continue
		}
		if held.start < start {
			left := held
			left.end = start - 1
			updated = append(updated, left)
		}
		if held.end > end {
			right := held
			right.start = end + 1
			updated = append(updated, right)
		}
	}
	if len(updated) == 0 {
		delete(t.locks, ino)
		return
	}
	t.locks[ino] = normalizeLocks(updated)
}

func (t *LockTable) removeWaiterLocked(owner uint64, waiterID uint64) {
	list := t.waiters[owner]
	for i, w := range list {
		if w.id == waiterID {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(t.waiters, owner)
	} else {
		t.waiters[owner] = list
	}
}

func (t *LockTable) wouldDeadlockLocked(waiter uint64, ino uint64, start, end uint64, typ inofs.LockType) bool {
	visited := make(map[uint64]struct{})
	var queue []uint64
	for _, held := range t.locks[ino] {
		if held.conflicts(waiter, start, end, typ) {
			if _, seen := visited[held.owner]; !seen {
				visited[held.owner] = struct{}{}
				queue = append(queue, held.owner)
			}
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur == waiter {
			return true
		}
		for _, w := range t.waiters[cur] {
			for _, held := range t.locks[w.ino] {
				if !held.conflicts(cur, w.start, w.end, w.typ) {
					continue
				}
				if held.owner == waiter {
					return true
				}
				if _, seen := visited[held.owner]; !seen {
					visited[held.owner] = struct{}{}
					queue = append(queue, held.owner)
				}
			}
		}
	}
	return false
}

func (t *LockTable) notifyLocked() {
	close(t.changed)
	t.changed = make(chan struct{})
}

func normalizeLocks(locks []heldLock) []heldLock {
	sort.Slice(locks, func(i, j int) bool {
		if locks[i].owner != locks[j].owner {
			return locks[i].owner < locks[j].owner
		}
		if locks[i].start != locks[j].start {
			return locks[i].start < locks[j].start
		}
		return locks[i].end < locks[j].end
	})
	merged := make([]heldLock, 0, len(locks))
	for _, lk := range locks {
		if n := len(merged); n > 0 {
			prev := &merged[n-1]
			if prev.owner == lk.owner && prev.typ == lk.typ &&
				(prev.end == ^uint64(0) || lk.start <= prev.end+1) {
				if lk.end > prev.end {
					prev.end = lk.end
				}
				prev.pid = lk.pid
				continue
			}
		}
		merged = append(merged, lk)
	}
	sort.Slice(merged, func(i, j int) bool {
		if merged[i].start != merged[j].start {
			return merged[i].start < merged[j].start
		}
		if merged[i].end != merged[j].end {
			return merged[i].end < merged[j].end
		}
		return merged[i].owner < merged[j].owner
	})
	return merged
}
