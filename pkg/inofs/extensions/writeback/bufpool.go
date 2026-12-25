package writeback

import "sync"

/* Graded Buffer Pool for Segment Extraction and WAL I/O */

var bufPoolSizes = [...]int{
	4 * 1024,
	16 * 1024,
	64 * 1024,
	256 * 1024,
	1024 * 1024,
	4 * 1024 * 1024,
}

type gradedBufPool struct {
	pools [len(bufPoolSizes)]sync.Pool
}

var ioBufPool = newGradedBufPool()

func newGradedBufPool() *gradedBufPool {
	p := &gradedBufPool{}
	for i, sz := range bufPoolSizes {
		classSize := sz
		p.pools[i].New = func() any {
			b := make([]byte, classSize)
			return &b
		}
	}
	return p
}

// pooledBuf tracks a rented backing slice so it is returned to its matching
// sync.Pool size class at most once.
type pooledBuf struct {
	bp    *[]byte
	class int
}

// get rents a byte slice of length n (capacity equal to its graded size class)
// or allocates directly when n exceeds the largest pool class.
func (p *gradedBufPool) get(n int) (pooledBuf, []byte) {
	if n <= 0 {
		return pooledBuf{class: -1}, nil
	}
	for i, sz := range bufPoolSizes {
		if n <= sz {
			bp := p.pools[i].Get().(*[]byte)
			return pooledBuf{bp: bp, class: i}, (*bp)[:n]
		}
	}
	return pooledBuf{class: -1}, make([]byte, n)
}

// put recycles pb back to its originating pool class.
func (p *gradedBufPool) put(pb pooledBuf) {
	if pb.class < 0 || pb.bp == nil {
		return
	}
	if cap(*pb.bp) != bufPoolSizes[pb.class] {
		return
	}
	*pb.bp = (*pb.bp)[:cap(*pb.bp)]
	p.pools[pb.class].Put(pb.bp)
}

func releasePooledBufs(bufs []pooledBuf) {
	for i := range bufs {
		ioBufPool.put(bufs[i])
		bufs[i] = pooledBuf{class: -1}
	}
}
