package inofs

import (
	"sync"
	"sync/atomic"
)

/* Inode Cache Invalidation Events */

// EventKind categorizes an inode-keyed cache invalidation notification.
type EventKind string

const (
	EventAttrChanged  EventKind = "attr_changed"
	EventDataChanged  EventKind = "data_changed"
	EventEntryChanged EventKind = "entry_changed"
	EventDirChanged   EventKind = "dir_changed"
	EventInodeRemoved EventKind = "inode_removed"
	EventResetAll     EventKind = "reset_all"
)

// CacheEvent carries an inode-based cache invalidation signal.
type CacheEvent struct {
	Kind             EventKind
	Ino              uint64
	ParentIno        uint64
	Name             string
	KernelInvalidate bool
}

// EventSource delivers inode-based cache invalidation events to subscribers.
type EventSource interface {
	Subscribe(fn func(CacheEvent)) func()
}

type eventSub struct {
	id uint64
	fn func(CacheEvent)
}

// EventHub is a thread-safe fan-out bus implementing EventSource.
type EventHub struct {
	epoch  atomic.Uint64
	mu     sync.RWMutex
	nextID uint64
	subs   []eventSub
}

// NewEventHub creates a ready-to-use EventHub.
func NewEventHub() *EventHub {
	h := &EventHub{}
	h.epoch.Store(1)
	return h
}

// Epoch returns the monotonically increasing event counter, bumped on every
// Publish call before listeners run.
func (h *EventHub) Epoch() uint64 {
	if h == nil {
		return 0
	}
	return h.epoch.Load()
}

// Subscribe registers fn to receive published CacheEvents and returns an
// idempotent unsubscribe function.
func (h *EventHub) Subscribe(fn func(CacheEvent)) func() {
	if h == nil || fn == nil {
		return func() {}
	}
	h.mu.Lock()
	h.nextID++
	id := h.nextID
	h.subs = append(h.subs, eventSub{id: id, fn: fn})
	h.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			for i, s := range h.subs {
				if s.id == id {
					h.subs = append(h.subs[:i], h.subs[i+1:]...)
					return
				}
			}
		})
	}
}

// Publish bumps the hub epoch and delivers ev synchronously to all current
// subscribers. Snapshots the subscriber slice without holding the lock so
// listeners may safely subscribe or unsubscribe.
func (h *EventHub) Publish(ev CacheEvent) {
	if h == nil {
		return
	}
	h.epoch.Add(1)
	h.mu.RLock()
	if len(h.subs) == 0 {
		h.mu.RUnlock()
		return
	}
	snapshot := make([]func(CacheEvent), len(h.subs))
	for i, s := range h.subs {
		snapshot[i] = s.fn
	}
	h.mu.RUnlock()

	for _, fn := range snapshot {
		fn(ev)
	}
}

// SubscriberCount reports the number of active subscribers.
func (h *EventHub) SubscriberCount() int {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs)
}
