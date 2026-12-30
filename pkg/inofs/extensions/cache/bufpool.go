package cache

import (
	"sync"
	"sync/atomic"
)

/* Graded Refcounted Block Buffer Pool */

// bufPoolClasses defines the power-of-two size classes pooled for L1 data
// blocks, covering small partial tail blocks up to 4 MiB blocks.
var bufPoolClasses = [...]int{
	4 * 1024,
	16 * 1024,
	64 * 1024,
	256 * 1024,
	1024 * 1024,
	4 * 1024 * 1024,
}

type blockBufPool struct {
	pools [len(bufPoolClasses)]sync.Pool
}

func newBlockBufPool() *blockBufPool {
	return &blockBufPool{}
}

func classForSize(n int) int {
	if n <= 0 {
		return -1
	}
	for i, sz := range bufPoolClasses {
		if n <= sz {
			return i
		}
	}
	return -1
}

// blockBuf wraps a pooled byte slice with atomic reference counting so a
// backing buffer is never returned to sync.Pool while any concurrent reader
// still holds a reference to it. Once published into the cache or an inflight
// fetch, its byte contents and slice length are immutable.
type blockBuf struct {
	data     []byte
	backing  *[]byte
	classIdx int
	pool     *blockBufPool
	refs     atomic.Int32
}

// get leases a refcounted buffer of length n with unspecified initial contents.
// The caller owns one reference and must call Release when done.
func (p *blockBufPool) get(n int) *blockBuf {
	if n <= 0 {
		return nil
	}
	idx := classForSize(n)
	if idx < 0 || p == nil {
		b := &blockBuf{
			data:     make([]byte, n),
			classIdx: -1,
		}
		b.refs.Store(1)
		return b
	}
	var bp *[]byte
	if v := p.pools[idx].Get(); v != nil {
		bp = v.(*[]byte)
	} else {
		raw := make([]byte, bufPoolClasses[idx])
		bp = &raw
	}
	b := &blockBuf{
		data:     (*bp)[:n:n],
		backing:  bp,
		classIdx: idx,
		pool:     p,
	}
	b.refs.Store(1)
	return b
}

// getZeroed leases a refcounted buffer of length n with all bytes zeroed.
func (p *blockBufPool) getZeroed(n int) *blockBuf {
	b := p.get(n)
	if b != nil {
		clear(b.data)
	}
	return b
}

// copyFrom leases a right-sized refcounted buffer and copies src into it.
func (p *blockBufPool) copyFrom(src []byte) *blockBuf {
	if len(src) == 0 {
		return nil
	}
	b := p.get(len(src))
	copy(b.data, src)
	return b
}

func (p *blockBufPool) putBacking(classIdx int, bp *[]byte) {
	if p == nil || bp == nil || classIdx < 0 || classIdx >= len(bufPoolClasses) {
		return
	}
	if len(*bp) != bufPoolClasses[classIdx] {
		return
	}
	p.pools[classIdx].Put(bp)
}

// Bytes returns the valid byte slice of b, or nil when b is nil.
// Callers must hold a reference for the lifetime of any read from the slice.
func (b *blockBuf) Bytes() []byte {
	if b == nil {
		return nil
	}
	return b.data
}

// Len returns the number of valid bytes in b.
func (b *blockBuf) Len() int {
	if b == nil {
		return 0
	}
	return len(b.data)
}

// Retain increments the reference count and returns b.
// Must only be called while the caller already holds a valid reference.
func (b *blockBuf) Retain() *blockBuf {
	if b == nil {
		return nil
	}
	b.refs.Add(1)
	return b
}

// Release decrements the reference count and returns the backing slice to the
// pool once the last reference is dropped.
func (b *blockBuf) Release() {
	if b == nil {
		return
	}
	if b.refs.Add(-1) == 0 && b.backing != nil && b.pool != nil && b.classIdx >= 0 {
		bp := b.backing
		b.backing = nil
		b.data = nil
		b.pool.putBacking(b.classIdx, bp)
	}
}
