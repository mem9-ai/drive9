package fuse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
)

const (
	publishedExtentWindow     = 4 << 20
	publishedExtentPageLimit  = 1 << 20
	publishedExtentMemoBudget = 8 << 20
	publishedURLSafetyMargin  = 5 * time.Second
)

var errPublishedExtentUncached = errors.New("published extent page cannot be reused")

type publishedExtentPage struct {
	plan    *client.ExtentReadPlan
	expires time.Time
	cost    int64
}

type publishedExtentBlock struct {
	block   client.ExtentReadPlanBlock
	serial  uint64
	expires time.Time
}

func (h *publishedFileHandle) canReusePlan(now time.Time) bool {
	return h.fs != nil && h.readDeadline.After(now) &&
		h.readDeadline.Round(0).After(now.Round(0))
}

func publishedURLDeadline(raw string) time.Time {
	expires, _ := time.Parse(time.RFC3339, raw)
	return expires.Add(-publishedURLSafetyMargin)
}

func extentBlockAt(plan *client.ExtentReadPlan, off int64) (client.ExtentReadPlanBlock, bool) {
	i := sort.Search(len(plan.Blocks), func(i int) bool {
		b := plan.Blocks[i]
		return b.FileOffset+b.Length > off
	})
	if i == len(plan.Blocks) || plan.Blocks[i].FileOffset > off {
		return client.ExtentReadPlanBlock{}, false
	}
	return plan.Blocks[i], true
}

func (h *publishedFileHandle) discardExtentPageLocked() {
	if h.page != nil {
		h.fs.publishedBatch.planBytes -= h.page.cost
		h.fs.budget.Release(membudget.ClassReadCache, h.page.cost)
		h.page = nil
	}
}

func (h *publishedFileHandle) cacheExtentPage(plan *client.ExtentReadPlan, off int64) (publishedExtentBlock, error) {
	b, ok := extentBlockAt(plan, off)
	expires := publishedURLDeadline(plan.URLExpiresAt)
	now := h.fs.publishedOpens.now()
	if !ok || plan.Size != h.size || !h.canReusePlan(now) || !expires.After(now) {
		return publishedExtentBlock{}, errPublishedExtentUncached
	}
	cost := int64(128 + cap(plan.Blocks)*96)
	for _, b := range plan.Blocks {
		cost += int64(len(b.URL) + len(b.BlockKey))
	}
	h.fs.viewMu.Lock()
	defer h.fs.viewMu.Unlock()
	if h.released {
		return publishedExtentBlock{}, errPublishedExtentUncached
	}
	h.discardExtentPageLocked()
	if cost > publishedExtentPageLimit || cost > publishedExtentMemoBudget-h.fs.publishedBatch.planBytes ||
		h.fs.budget.Charge(membudget.ClassReadCache, cost) != nil {
		return publishedExtentBlock{}, errPublishedExtentUncached
	}
	h.page = &publishedExtentPage{plan: plan, expires: expires, cost: cost}
	h.fs.publishedBatch.planBytes += cost
	h.pageSerial++
	return publishedExtentBlock{block: b, serial: h.pageSerial, expires: expires}, nil
}

func (h *publishedFileHandle) cachedExtentBlock(off int64, now time.Time) (publishedExtentBlock, bool) {
	h.fs.viewMu.RLock()
	defer h.fs.viewMu.RUnlock()
	if h.page != nil && h.page.expires.After(now) {
		if b, ok := extentBlockAt(h.page.plan, off); ok {
			return publishedExtentBlock{block: b, serial: h.pageSerial, expires: h.page.expires}, true
		}
	}
	return publishedExtentBlock{}, false
}

func (h *publishedFileHandle) loadExtentBlock(ctx context.Context, off, window int64) (publishedExtentBlock, error) {
	if now := h.fs.publishedOpens.now(); !h.canReusePlan(now) {
		return publishedExtentBlock{}, errPublishedExtentUncached
	} else if block, ok := h.cachedExtentBlock(off, now); ok {
		return block, nil
	}
	// Start at the first uncovered byte, including an exact server page boundary.
	end := off + min(window, h.size-off) - 1
	key := fmt.Sprintf("extent:%p:%d:%d", h, off, end)
	for attempt := 0; ; attempt++ {
		select {
		case <-ctx.Done():
			return publishedExtentBlock{}, ctx.Err()
		case result := <-h.fs.publishedBatch.flight.DoChan(key, func() (any, error) {
			if block, ok := h.cachedExtentBlock(off, h.fs.publishedOpens.now()); ok {
				return block, nil
			}
			plan, err := h.read.GetExtentReadPlanBounded(ctx, off, end)
			if err != nil {
				return nil, err
			}
			return h.cacheExtentPage(plan, off)
		}):
			if result.Err == nil {
				return result.Val.(publishedExtentBlock), nil
			}
			if attempt == 0 && ctx.Err() == nil &&
				(errors.Is(result.Err, context.Canceled) || errors.Is(result.Err, context.DeadlineExceeded)) {
				// A canceled leader must not prevent an independent READ from proceeding.
				continue
			}
			return publishedExtentBlock{}, result.Err
		}
	}
}

func (h *publishedFileHandle) readWithPlan(ctx context.Context, off int64, dst []byte) (int, error) {
	if len(dst) == 0 || h.fs == nil {
		return h.read.ReadAt(ctx, dst, off)
	}
	if !h.read.IsExtent() {
		h.fs.viewMu.RLock()
		redirect := h.redirect
		h.fs.viewMu.RUnlock()
		now := h.fs.publishedOpens.now()
		if redirect != nil && h.canReusePlan(now) && publishedURLDeadline(redirect.URLExpiresAt).After(now) {
			n, err := h.read.ReadAtRedirect(ctx, dst, off, redirect)
			if !client.IsPresignExpired(err) {
				return n, err
			}
			h.fs.viewMu.Lock()
			h.redirect = nil
			h.fs.viewMu.Unlock()
		}
		return h.read.ReadAt(ctx, dst, off)
	}
	total := 0
	window := int64(publishedExtentWindow)
	refreshed := false
	for len(dst) > 0 {
		piece, err := h.loadExtentBlock(ctx, off, window)
		now := h.fs.publishedOpens.now()
		if errors.Is(err, errPublishedExtentUncached) || errors.Is(err, client.ErrExtentNotServed) ||
			errors.Is(err, client.ErrExtentReadPlanTooLarge) ||
			(err == nil && (!h.canReusePlan(now) || !piece.expires.After(now))) {
			n, err := h.read.ReadAt(ctx, dst, off)
			return total + n, err
		}
		if err != nil {
			return total, err
		}
		b := piece.block
		delta := off - b.FileOffset
		size := min(int64(len(dst)), b.Length-delta)
		if b.Zero {
			clear(dst[:size])
		} else {
			body, err := h.fs.publishedReadClient.FetchExtentBlockRange(ctx, b.URL, b.BlockOffset+delta, size)
			if !refreshed && client.IsPresignExpired(err) {
				h.fs.viewMu.Lock()
				if h.pageSerial == piece.serial {
					h.discardExtentPageLocked()
				}
				h.fs.viewMu.Unlock()
				// Refresh just the failed slice, with the original pin.
				window, refreshed = size, true
				continue
			}
			if err != nil {
				return total, err
			}
			n, err := io.ReadFull(body, dst[:size])
			_ = body.Close()
			if err != nil {
				return total + n, err
			}
		}
		dst, off, total = dst[size:], off+size, total+int(size)
		window, refreshed = publishedExtentWindow, false
	}
	return total, nil
}
