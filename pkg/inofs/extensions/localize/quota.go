package localize

import (
	"errors"
	"fmt"
	iofs "io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/internal/diskutil"
	"github.com/mem9-ai/drive9/pkg/logger"
)

/* Overlay Byte Quota and Host Disk Free-Space Guard */

const overlayDiskCheckInterval = 5 * time.Second

type overlayQuota struct {
	root      string
	limit     int64
	freeRatio float64
	log       *zap.Logger

	sizeFunc func(root, rel string) (int64, error)
	statfs   func(root string) (total, free int64, err error)

	mu          sync.Mutex
	used        int64
	nextSeq     uint64
	lastCheck   int64
	cachedFree  int64
	cachedTotal int64
	refusals    int64
	reserved    map[string]*pendingReservation
	byPath      map[string]map[*pendingReservation]struct{}
	paid        map[string]paidMark
	unlanded    int64
}

func newOverlayQuota(root string, limit int64, freeRatio float64, log *zap.Logger) (*overlayQuota, error) {
	if math.IsNaN(freeRatio) || math.IsInf(freeRatio, 0) || freeRatio >= 1 {
		return nil, fmt.Errorf("localize: overlay free-space ratio must be a finite value in [0,1), got %v", freeRatio)
	}
	if freeRatio < 0 {
		freeRatio = 0
	}
	if strings.TrimSpace(root) == "" || (limit <= 0 && freeRatio <= 0) {
		return nil, nil
	}
	if log == nil {
		log = logger.L()
	}
	q := &overlayQuota{
		root:      root,
		limit:     limit,
		freeRatio: freeRatio,
		log:       log,
		sizeFunc:  statBackingSize,
		statfs:    statfsCapacity,
	}
	if limit <= 0 {
		return q, nil
	}
	used, err := q.measure()
	if err != nil {
		q.log.Warn("localize_quota_seed_failed", zap.String("root", root), zap.Error(err))
		return q, nil
	}
	q.used = used
	return q, nil
}

func (q *overlayQuota) Used() int64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used
}

func (q *overlayQuota) Refusals() int64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.refusals
}

func (q *overlayQuota) SnapshotSeq() uint64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.nextSeq++
	return q.nextSeq
}

type pendingReservation struct {
	key           string
	paths         []string
	startSize     int64
	end           int64
	admittedTotal int64
	bookings      int
	createdSeq    uint64
	retired       bool
	poolResolved  bool
}

type paidMark struct {
	size  int64
	owner *pendingReservation
	seq   uint64
}

type writeReservation struct {
	key      string
	booking  *pendingReservation
	admitted int64
	preSize  int64
	file     *os.File
}

type resizeReservation struct {
	admitted int64
	released int64
	preSize  int64
	charge   chargeToken
}

type chargeToken struct {
	amount int64
}

func (q *overlayQuota) charge(growth int64) (chargeToken, error) {
	if q == nil || growth <= 0 {
		return chargeToken{}, nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.admitGrowthLocked(growth, growth); err != nil {
		return chargeToken{}, err
	}
	q.used += growth
	q.chargeFreeEstimateLocked(growth)
	return chargeToken{amount: growth}, nil
}

func (q *overlayQuota) resolveCharge(tok chargeToken, landed int64) {
	if q == nil || tok.amount <= 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if landed < 0 {
		landed = 0
	}
	if landed > tok.amount {
		landed = tok.amount
	}
	if unused := tok.amount - landed; unused > 0 {
		q.used -= unused
		if q.used < 0 {
			q.used = 0
		}
		if q.cachedTotal > 0 {
			q.cachedFree += unused
		}
	}
	q.resolvePoolLocked(tok.amount)
}

func (q *overlayQuota) resolvePoolLocked(n int64) {
	q.unlanded -= n
	if q.unlanded < 0 {
		q.unlanded = 0
	}
}

func (q *overlayQuota) admitFileWrite(f *os.File, rel string, end, writeLen int64) (writeReservation, error) {
	if q == nil {
		return writeReservation{}, nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	info, err := f.Stat()
	if err != nil {
		return writeReservation{}, err
	}
	key := "path:" + rel
	if id, ok := fileReservationKey(info); ok {
		key = id
	}
	res, aerr := q.admitLocked(key, rel, info.Size(), end, writeLen)
	res.file = f
	return res, aerr
}

func (q *overlayQuota) admitLocked(key, rel string, cur, end, writeLen int64) (writeReservation, error) {
	booking := q.reserved[key]
	if booking != nil {
		if booking.end > cur {
			cur = booking.end
		} else {
			q.detachLocked(booking)
			booking = nil
		}
	}
	res := writeReservation{key: key, preSize: cur}
	growth := int64(0)
	if end > cur {
		growth = end - cur
	}
	required := growth
	if required <= 0 {
		required = writeLen
	}
	if err := q.admitGrowthLocked(growth, required); err != nil {
		return writeReservation{}, err
	}
	res.admitted = growth
	if growth > 0 {
		q.used += growth
		q.chargeFreeEstimateLocked(growth)
	}
	if q.reserved == nil {
		q.reserved = make(map[string]*pendingReservation)
	}
	if booking == nil {
		q.nextSeq++
		booking = &pendingReservation{key: key, startSize: res.preSize, createdSeq: q.nextSeq}
		q.reserved[key] = booking
	}
	q.indexLocked(booking, rel)
	if end > booking.end {
		booking.end = end
	}
	booking.admittedTotal += growth
	q.raisePaidLocked(key, end, booking)
	booking.bookings++
	res.booking = booking
	return res, nil
}

func (q *overlayQuota) detachLocked(booking *pendingReservation) {
	if booking == nil {
		return
	}
	if q.reserved[booking.key] == booking {
		delete(q.reserved, booking.key)
	}
	for _, rel := range booking.paths {
		if set := q.byPath[rel]; set != nil {
			delete(set, booking)
			if len(set) == 0 {
				delete(q.byPath, rel)
			}
		}
	}
}

func (q *overlayQuota) indexLocked(booking *pendingReservation, rel string) {
	if booking == nil || rel == "" || booking.indexedUnder(rel) {
		return
	}
	if q.byPath == nil {
		q.byPath = make(map[string]map[*pendingReservation]struct{})
	}
	set := q.byPath[rel]
	if set == nil {
		set = make(map[*pendingReservation]struct{})
		q.byPath[rel] = set
	}
	set[booking] = struct{}{}
	booking.paths = append(booking.paths, rel)
}

func (q *overlayQuota) paidLocked(key string) int64 {
	return q.paid[key].size
}

func (q *overlayQuota) raisePaidLocked(key string, size int64, booking *pendingReservation) {
	if size <= 0 || size <= q.paidLocked(key) {
		return
	}
	q.setPaidLocked(key, size, booking)
}

func (q *overlayQuota) setPaidLocked(key string, size int64, booking *pendingReservation) {
	if key == "" {
		return
	}
	if size <= 0 {
		delete(q.paid, key)
		return
	}
	if q.paid == nil {
		q.paid = make(map[string]paidMark)
	}
	q.nextSeq++
	q.paid[key] = paidMark{size: size, owner: booking, seq: q.nextSeq}
}

func (q *overlayQuota) settlePaidLocked(booking *pendingReservation, charged int64) {
	if booking == nil {
		return
	}
	if mark, ok := q.paid[booking.key]; ok && mark.owner == booking {
		q.setPaidLocked(booking.key, charged, nil)
	}
}

func (b *pendingReservation) indexedUnder(rel string) bool {
	for _, p := range b.paths {
		if p == rel {
			return true
		}
	}
	return false
}

func (q *overlayQuota) retireLocked(booking *pendingReservation, size int64) {
	if booking == nil || booking.retired || booking.poolResolved {
		return
	}
	q.detachLocked(booking)
	landed := int64(0)
	if size > booking.startSize {
		landed = size - booking.startSize
	}
	if landed > booking.admittedTotal {
		landed = booking.admittedTotal
	}
	unused := booking.admittedTotal - landed
	if unused > 0 {
		q.used -= unused
		if q.used < 0 {
			q.used = 0
		}
	}
	q.retireFreeEstimateLocked(booking.admittedTotal, unused)
	booking.poolResolved = true
	booking.retired = true
	q.settlePaidLocked(booking, booking.startSize+landed)
}

func (q *overlayQuota) settleWrite(res writeReservation) {
	if q == nil || res.booking == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	booking := res.booking
	size, err := q.resultingSize(res)
	if err != nil {
		q.detachLocked(booking)
		if !booking.poolResolved {
			booking.poolResolved = true
			q.resolvePoolLocked(booking.admittedTotal)
		}
		return
	}
	if booking.retired {
		from := q.paidLocked(booking.key)
		to := size
		if to > booking.end {
			to = booking.end
		}
		if extra := to - from; extra > 0 {
			q.setPaidLocked(booking.key, to, nil)
			q.used += extra
			q.drainFreeEstimateLocked(extra)
		}
		return
	}
	booking.bookings--
	if booking.bookings > 0 {
		return
	}
	q.retireLocked(booking, size)
}

func (q *overlayQuota) resultingSize(res writeReservation) (int64, error) {
	if res.file != nil {
		info, err := res.file.Stat()
		if err != nil {
			return 0, err
		}
		return info.Size(), nil
	}
	return q.sizeFunc(q.root, strings.TrimPrefix(res.key, "path:"))
}

func (q *overlayQuota) resize(rel string, newSize int64) (resizeReservation, error) {
	if q == nil {
		return resizeReservation{}, nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	cur, err := q.sizeFunc(q.root, rel)
	if err != nil {
		return resizeReservation{}, err
	}
	return q.resizeLocked(cur, newSize)
}

func (q *overlayQuota) resizeFile(f *os.File, newSize int64) (resizeReservation, error) {
	if q == nil {
		return resizeReservation{}, nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	info, err := f.Stat()
	if err != nil {
		return resizeReservation{}, err
	}
	return q.resizeLocked(info.Size(), newSize)
}

func (q *overlayQuota) resizeLocked(cur, newSize int64) (resizeReservation, error) {
	var out resizeReservation
	if newSize > cur {
		growth := newSize - cur
		if err := q.admitGrowthLocked(growth, growth); err != nil {
			return resizeReservation{}, err
		}
		out.admitted = growth
		out.preSize = cur
		out.charge = chargeToken{amount: growth}
		q.used += growth
		q.chargeFreeEstimateLocked(growth)
		return out, nil
	}
	out.released = cur - newSize
	out.preSize = cur
	q.used -= out.released
	if q.used < 0 {
		q.used = 0
	}
	return out, nil
}

func (q *overlayQuota) retirePathLocked(rel string, size, baseline int64, cutoffSeq uint64) {
	keys := make([]string, 0, len(q.byPath[rel]))
	for booking := range q.byPath[rel] {
		if cutoffSeq > 0 && booking.createdSeq > cutoffSeq {
			continue
		}
		keys = append(keys, booking.key)
		q.retireLocked(booking, size)
	}
	for _, key := range keys {
		q.setPaidBeforeLocked(key, baseline, cutoffSeq)
	}
	if rel != "" {
		q.setPaidBeforeLocked("path:"+rel, baseline, cutoffSeq)
	}
}

func (q *overlayQuota) setPaidBeforeLocked(key string, baseline int64, cutoffSeq uint64) {
	if key == "" {
		return
	}
	if cutoffSeq > 0 {
		if mark, ok := q.paid[key]; ok && mark.seq > cutoffSeq {
			return
		}
	}
	q.setPaidLocked(key, baseline, nil)
}

func (q *overlayQuota) retireIdentityBefore(key, rel string, size, baseline int64, cutoffSeq uint64) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if key != "" {
		if booking := q.reserved[key]; booking != nil && (cutoffSeq == 0 || booking.createdSeq <= cutoffSeq) {
			q.retireLocked(booking, size)
		}
		q.setPaidBeforeLocked(key, baseline, cutoffSeq)
	}
	q.retirePathLocked(rel, size, baseline, cutoffSeq)
	if key != "" && rel != "" {
		if mark, ok := q.paid["path:"+rel]; ok && mark.owner == nil && (cutoffSeq == 0 || mark.seq <= cutoffSeq) {
			delete(q.paid, "path:"+rel)
		}
	}
}

func (q *overlayQuota) retirePath(rel string, size, baseline int64) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.retirePathLocked(rel, size, baseline, 0)
}

func (q *overlayQuota) admitGrowthLocked(growth, required int64) error {
	if growth < 0 {
		growth = 0
	}
	if required <= 0 {
		required = 0
	}
	if q.limit > 0 && growth > 0 && q.used+growth > q.limit {
		q.refuse("reason=byte_quota_exceeded",
			zap.Int64("runtime_used_bytes", q.used),
			zap.Int64("required_bytes", growth),
			zap.Int64("quota_bytes", q.limit))
		return inofs.ErrNoSpace
	}
	return q.checkFreeRatioLocked(required)
}

func (q *overlayQuota) chargeFreeEstimateLocked(n int64) {
	if n <= 0 {
		return
	}
	q.unlanded += n
	q.drainFreeEstimateLocked(n)
}

func (q *overlayQuota) drainFreeEstimateLocked(n int64) {
	if n <= 0 {
		return
	}
	if q.cachedTotal > 0 {
		q.cachedFree -= n
	}
}

func (q *overlayQuota) refundFreeEstimateLocked(n int64) {
	if n <= 0 {
		return
	}
	if q.cachedTotal > 0 {
		q.cachedFree += n
	}
}

func (q *overlayQuota) retireFreeEstimateLocked(admittedTotal, unused int64) {
	q.resolvePoolLocked(admittedTotal)
	if unused > 0 && q.cachedTotal > 0 {
		q.cachedFree += unused
	}
}

func (q *overlayQuota) release(n int64) {
	if q == nil || n <= 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used -= n
	if q.used < 0 {
		q.used = 0
	}
	q.refundFreeEstimateLocked(n)
}

func (q *overlayQuota) forceAdmit(n int64) {
	if q == nil || n <= 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used += n
	q.drainFreeEstimateLocked(n)
}

func (q *overlayQuota) checkFreeRatioLocked(required int64) error {
	if q.freeRatio <= 0 {
		return nil
	}
	now := time.Now().UnixNano()
	if q.cachedTotal <= 0 || now-q.lastCheck >= int64(overlayDiskCheckInterval) {
		total, free, err := q.statfs(q.root)
		if err != nil {
			return nil
		}
		q.cachedTotal, q.cachedFree, q.lastCheck = total, free-q.unlanded, now
	}
	total, free := q.cachedTotal, q.cachedFree
	if total <= 0 {
		return nil
	}
	freeAfter := free - required
	ratioAfter := float64(freeAfter) / float64(total)
	if ratioAfter < q.freeRatio {
		q.refuse("reason=free_ratio_exceeded",
			zap.Int64("free_bytes", free),
			zap.Int64("required_bytes", required),
			zap.Float64("free_ratio", ratioAfter),
			zap.Float64("threshold", q.freeRatio))
		return inofs.ErrNoSpace
	}
	return nil
}

func (q *overlayQuota) refuse(reason string, fields ...zap.Field) {
	q.refusals++
	fields = append(fields, zap.String("root", q.root), zap.String("localize_quota", reason))
	q.log.Warn("localize overlay write refused", fields...)
}

func (q *overlayQuota) measure() (int64, error) {
	var total int64
	var seen map[fileIdentity]struct{}
	err := filepath.WalkDir(q.root, func(_ string, d iofs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, iofs.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			if errors.Is(ierr, iofs.ErrNotExist) {
				return nil
			}
			return ierr
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if id, ok := linkedFileIdentity(info); ok {
			if seen == nil {
				seen = make(map[fileIdentity]struct{})
			}
			if _, dup := seen[id]; dup {
				return nil
			}
			seen[id] = struct{}{}
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func statfsCapacity(root string) (total, free int64, err error) {
	avail, totalBytes, err := diskutil.SpaceStats(root)
	return totalBytes, avail, err
}

func statBackingSize(root, rel string) (int64, error) {
	info, err := os.Lstat(filepath.Join(root, rel))
	if err != nil {
		if errors.Is(err, iofs.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, nil
	}
	return info.Size(), nil
}
