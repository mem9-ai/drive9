package adapter

import (
	"context"
	"sync"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Asynchronous Kernel Cache Invalidation Dispatcher */

// kernelNotifier abstracts the three go-fuse Server notification methods so
// unit tests can verify exact kernel invalidation calls without mounting FUSE.
type kernelNotifier interface {
	InodeNotify(node uint64, off int64, length int64) gofuse.Status
	EntryNotify(parent uint64, name string) gofuse.Status
	DeleteNotify(parent uint64, child uint64, name string) gofuse.Status
}

type notifyTracker struct {
	mu     sync.Mutex
	active int
	idle   chan struct{}
}

func (n *notifyTracker) run(fn func()) {
	n.mu.Lock()
	if n.active == 0 {
		n.idle = make(chan struct{})
	}
	n.active++
	n.mu.Unlock()

	go func() {
		defer func() {
			n.mu.Lock()
			n.active--
			if n.active == 0 {
				close(n.idle)
			}
			n.mu.Unlock()
		}()
		fn()
	}()
}

func (n *notifyTracker) wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n.mu.Lock()
		if n.active == 0 {
			n.mu.Unlock()
			return nil
		}
		idle := n.idle
		n.mu.Unlock()

		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (a *Adapter) currentNotifier() kernelNotifier {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.notifier != nil {
		return a.notifier
	}
	if a.server != nil {
		return a.server
	}
	return nil
}

func (a *Adapter) onCacheEvent(ev inofs.CacheEvent) {
	switch ev.Kind {
	case inofs.EventAttrChanged, inofs.EventDataChanged:
		a.bumpInoWrite(ev.Ino)
	case inofs.EventEntryChanged, inofs.EventInodeRemoved:
		a.bumpDirMut(ev.ParentIno)
		if ev.Ino != 0 {
			a.bumpInoWrite(ev.Ino)
		}
	case inofs.EventDirChanged:
		if ev.ParentIno != 0 {
			a.bumpDirMut(ev.ParentIno)
		} else {
			a.bumpDirMut(ev.Ino)
		}
	case inofs.EventResetAll:
		a.dirResetGen.Add(1)
		a.resetInoWrites()
	}
	if !ev.KernelInvalidate {
		return
	}
	notifier := a.currentNotifier()
	if notifier == nil {
		return
	}
	a.notifies.run(func() {
		dispatchKernelEvent(notifier, ev)
	})
}

func dispatchKernelEvent(n kernelNotifier, ev inofs.CacheEvent) {
	switch ev.Kind {
	case inofs.EventAttrChanged:
		if ev.Ino != 0 {
			_ = n.InodeNotify(ev.Ino, 0, 0)
		}
	case inofs.EventDataChanged:
		if ev.Ino != 0 {
			_ = n.InodeNotify(ev.Ino, 0, -1)
		}
	case inofs.EventEntryChanged:
		if ev.ParentIno != 0 && ev.Name != "" {
			_ = n.EntryNotify(ev.ParentIno, ev.Name)
		} else if ev.ParentIno != 0 {
			_ = n.InodeNotify(ev.ParentIno, 0, 0)
		}
	case inofs.EventDirChanged:
		dirIno := ev.ParentIno
		if dirIno == 0 {
			dirIno = ev.Ino
		}
		if dirIno != 0 {
			_ = n.InodeNotify(dirIno, 0, 0)
		}
	case inofs.EventInodeRemoved:
		if ev.ParentIno != 0 && ev.Name != "" {
			_ = n.DeleteNotify(ev.ParentIno, ev.Ino, ev.Name)
		} else if ev.Ino != 0 {
			_ = n.InodeNotify(ev.Ino, 0, -1)
		}
	case inofs.EventResetAll:
		_ = n.InodeNotify(inofs.RootIno, 0, 0)
	}
}
