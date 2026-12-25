package writeback

import (
	"errors"
	"sync/atomic"

	"github.com/mem9-ai/drive9/pkg/client"
)

// One refusal is shared by the writeback workers of this mount. A fresh
// FS_READ_ONLY refusal is terminal for this mount: local work is retained,
// and recovery requires a remount instead of polling status or retrying.
type publishedRefusal struct {
	last atomic.Pointer[client.StatusError]
}

func (p *publishedRefusal) note(err error, notify func(error)) {
	var refusal *client.StatusError
	if !isFSReadOnlyError(err) || !errors.As(err, &refusal) {
		return
	}
	if p == nil {
		if notify != nil {
			notify(err)
		}
		return
	}
	if p.last.CompareAndSwap(nil, refusal) && notify != nil {
		notify(err)
	}
}

func (p *publishedRefusal) blocked() error {
	if p == nil {
		return nil
	}
	if err := p.last.Load(); err != nil {
		return err
	}
	return nil
}

// NotePublishedReadOnly joins a terminal refusal already observed by the FUSE
// facade to the gate shared by foreground and background writeback submissions.
func (w *Writeback) NotePublishedReadOnly(err error) {
	if w == nil {
		return
	}
	w.refusal.note(err, nil)
}
