package writeback

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

const publishedStatusTimeout = 5 * time.Second

var publishedReadOnlyRetryDelay = 5 * time.Second

// One refusal is shared by the writeback workers of this mount. A fresh
// active response can retire only the refusal that preceded its request.
type publishedRefusal struct {
	last atomic.Pointer[client.StatusError]
}

var permanentlyPublished = &client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY", Message: "tenant is published"}

func (p *publishedRefusal) note(err error, notify func(error)) {
	var refusal *client.StatusError
	if !isFSReadOnlyError(err) || !errors.As(err, &refusal) {
		return
	}
	if p != nil {
		for {
			old := p.last.Load()
			if old == refusal || old == permanentlyPublished {
				return
			}
			if p.last.CompareAndSwap(old, refusal) {
				break
			}
		}
	}
	if notify != nil {
		notify(err)
	}
}

func (p *publishedRefusal) check(ctx context.Context, cl *client.Client) error {
	if p == nil {
		return nil
	}
	old := p.last.Load()
	if old == nil {
		return nil
	}
	if old != permanentlyPublished && cl != nil {
		probe, cancel := context.WithTimeout(ctx, publishedStatusTimeout)
		defer cancel()
		if status, err := cl.GetTenantStatus(probe); err == nil {
			switch status {
			case "active":
				p.last.CompareAndSwap(old, nil)
			case "published":
				p.last.Store(permanentlyPublished)
			}
		}
	}
	if blocked := p.last.Load(); blocked != nil {
		return blocked
	}
	return nil
}
