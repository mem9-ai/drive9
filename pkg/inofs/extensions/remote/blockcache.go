package remote

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

/* Immutable Content-Addressed BlockKey L2 Disk Cache */

const (
	blockFreeCheckInterval   = time.Second
	blockFreeCheckEveryPut   = 16
	maxPresignedErrBodyBytes = 64 << 10
)

var (
	// blockCacheFreeRatioFn probes host free-space ratio for blockCache.
	// Tests may replace this hook before constructing FS to simulate low disk space.
	blockCacheFreeRatioFn = hostDiskFreeRatio

	errBlockTooLarge = errors.New("remote: presigned block exceeds max block size")
)

type blockCacheEntry struct {
	hash    string
	relPath string
	size    int64
	elem    *list.Element
}

type blockFlight struct {
	done chan struct{}
	data []byte
	err  error
}

type blockCache struct {
	dir         string
	maxBytes    int64
	freeRatio   float64
	freeRatioFn func(string) (float64, bool)
	tmpSeq      atomic.Uint64

	mu               sync.Mutex
	entries          map[string]*blockCacheEntry
	order            *list.List
	total            int64
	putsSinceCheck   int
	lastFreeCheck    time.Time
	lastFreeRatio    float64
	lastFreeRatioOK  bool
	lastCheckedTotal int64

	inflightMu sync.Mutex
	inflight   map[string]*blockFlight
}

func openBlockCache(dir string, maxBytes int64, freeRatio float64) (*blockCache, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if freeRatio < 0 {
		freeRatio = 0
	}
	bc := &blockCache{
		dir:         dir,
		maxBytes:    maxBytes,
		freeRatio:   freeRatio,
		freeRatioFn: blockCacheFreeRatioFn,
		entries:     make(map[string]*blockCacheEntry),
		order:       list.New(),
		inflight:    make(map[string]*blockFlight),
	}

	type recoveredBlock struct {
		hash    string
		relPath string
		size    int64
		mtime   time.Time
	}
	var recovered []recoveredBlock
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.Contains(name, ".tmp.") {
			_ = os.Remove(path)
			return nil
		}
		if !strings.HasSuffix(name, ".blk") {
			return nil
		}
		hash := strings.TrimSuffix(name, ".blk")
		if !isHexSHA256(hash) {
			return nil
		}
		rel, rerr := filepath.Rel(dir, path)
		if rerr != nil || rel != blockCacheRelPath(hash) {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		recovered = append(recovered, recoveredBlock{
			hash:    hash,
			relPath: rel,
			size:    info.Size(),
			mtime:   info.ModTime(),
		})
		return nil
	})

	sort.Slice(recovered, func(i, j int) bool {
		if recovered[i].mtime.Equal(recovered[j].mtime) {
			return recovered[i].hash < recovered[j].hash
		}
		return recovered[i].mtime.Before(recovered[j].mtime)
	})

	bc.mu.Lock()
	for _, item := range recovered {
		entry := &blockCacheEntry{
			hash:    item.hash,
			relPath: item.relPath,
			size:    item.size,
		}
		entry.elem = bc.order.PushFront(entry)
		bc.entries[item.hash] = entry
		bc.total += item.size
	}
	bc.evictToMaxLocked()
	if bc.freeRatio > 0 && bc.freeRatioFn != nil {
		ratio, ok := bc.freeRatioFn(bc.dir)
		bc.lastFreeCheck = time.Now()
		bc.lastFreeRatio = ratio
		bc.lastFreeRatioOK = ok
		if ok && ratio < bc.freeRatio {
			bc.evictForFreeSpaceLocked()
		}
	}
	bc.lastCheckedTotal = bc.total
	bc.mu.Unlock()
	return bc, nil
}

func blockCacheHash(blockKey string) string {
	sum := sha256.Sum256([]byte(blockKey))
	return hex.EncodeToString(sum[:])
}

func blockCacheRelPath(hash string) string {
	return filepath.Join(hash[:2], hash[2:4], hash+".blk")
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (bc *blockCache) Has(blockKey string) bool {
	if bc == nil || blockKey == "" {
		return false
	}
	hash := blockCacheHash(blockKey)
	bc.mu.Lock()
	defer bc.mu.Unlock()
	_, ok := bc.entries[hash]
	return ok
}

func (bc *blockCache) ReadRange(blockKey string, objOff, length int64, dst []byte) bool {
	if bc == nil || blockKey == "" || objOff < 0 || length < 0 || int64(len(dst)) < length {
		return false
	}
	if length == 0 {
		return bc.Has(blockKey)
	}
	hash := blockCacheHash(blockKey)

	bc.mu.Lock()
	entry, ok := bc.entries[hash]
	if !ok || objOff+length > entry.size {
		bc.mu.Unlock()
		return false
	}
	bc.order.MoveToFront(entry.elem)
	fullPath := filepath.Join(bc.dir, entry.relPath)
	bc.mu.Unlock()

	f, err := os.Open(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			bc.dropMissing(hash, entry)
		}
		return false
	}
	defer func() { _ = f.Close() }()

	n, err := f.ReadAt(dst[:length], objOff)
	if err != nil || int64(n) != length {
		return false
	}
	return true
}

func (bc *blockCache) readFull(blockKey string) ([]byte, bool) {
	if bc == nil || blockKey == "" {
		return nil, false
	}
	hash := blockCacheHash(blockKey)

	bc.mu.Lock()
	entry, ok := bc.entries[hash]
	if !ok {
		bc.mu.Unlock()
		return nil, false
	}
	bc.order.MoveToFront(entry.elem)
	fullPath := filepath.Join(bc.dir, entry.relPath)
	expectedSize := entry.size
	bc.mu.Unlock()

	data, err := os.ReadFile(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			bc.dropMissing(hash, entry)
		}
		return nil, false
	}
	if int64(len(data)) != expectedSize {
		return nil, false
	}
	return data, true
}

func (bc *blockCache) dropMissing(hash string, expected *blockCacheEntry) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if cur, ok := bc.entries[hash]; ok && cur == expected {
		delete(bc.entries, hash)
		if cur.elem != nil {
			bc.order.Remove(cur.elem)
			cur.elem = nil
		}
		bc.total -= cur.size
		if bc.total < 0 {
			bc.total = 0
		}
		if bc.total < bc.lastCheckedTotal {
			bc.lastCheckedTotal = bc.total
		}
	}
}

func (bc *blockCache) Put(blockKey string, data []byte) bool {
	if bc == nil || blockKey == "" {
		return false
	}
	sz := int64(len(data))
	if sz == 0 || sz > bc.maxBytes {
		return false
	}
	hash := blockCacheHash(blockKey)
	relPath := blockCacheRelPath(hash)
	now := time.Now()

	bc.mu.Lock()
	if existing, ok := bc.entries[hash]; ok && existing.size == sz {
		bc.order.MoveToFront(existing.elem)
		bc.mu.Unlock()
		return true
	}
	if bc.freeRatio > 0 && bc.freeRatioFn != nil {
		var prevSize int64
		if existing, ok := bc.entries[hash]; ok {
			prevSize = existing.size
		}
		projectedTotal := min(bc.total-prevSize+sz, bc.maxBytes)
		needCheck := bc.lastFreeCheck.IsZero() ||
			projectedTotal > bc.lastCheckedTotal ||
			bc.putsSinceCheck >= blockFreeCheckEveryPut ||
			now.Sub(bc.lastFreeCheck) >= blockFreeCheckInterval ||
			(bc.lastFreeRatioOK && bc.lastFreeRatio < bc.freeRatio)
		if needCheck {
			ratio, ok := bc.freeRatioFn(bc.dir)
			bc.lastFreeCheck = now
			bc.putsSinceCheck = 0
			bc.lastFreeRatio = ratio
			bc.lastFreeRatioOK = ok
			if ok && ratio < bc.freeRatio {
				bc.evictForFreeSpaceLocked()
				bc.lastCheckedTotal = bc.total
				bc.mu.Unlock()
				return false
			}
			bc.lastCheckedTotal = projectedTotal
		} else {
			bc.putsSinceCheck++
		}
	}
	bc.mu.Unlock()

	dstPath := filepath.Join(bc.dir, relPath)
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return false
	}
	tmpPath := fmt.Sprintf("%s.tmp.%d", dstPath, bc.tmpSeq.Add(1))
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		_ = os.Remove(tmpPath)
		return false
	}

	bc.mu.Lock()
	defer bc.mu.Unlock()
	if bc.freeRatio > 0 && bc.lastFreeRatioOK && bc.lastFreeRatio < bc.freeRatio {
		_ = os.Remove(tmpPath)
		return false
	}
	if existing, ok := bc.entries[hash]; ok && existing.size == sz {
		_ = os.Remove(tmpPath)
		bc.order.MoveToFront(existing.elem)
		return true
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return false
	}
	if existing, ok := bc.entries[hash]; ok {
		bc.total -= existing.size
		existing.size = sz
		bc.total += sz
		bc.order.MoveToFront(existing.elem)
	} else {
		entry := &blockCacheEntry{
			hash:    hash,
			relPath: relPath,
			size:    sz,
		}
		entry.elem = bc.order.PushFront(entry)
		bc.entries[hash] = entry
		bc.total += sz
	}
	bc.evictToMaxLocked()
	return true
}

func (bc *blockCache) fetchSingleflight(
	ctx context.Context,
	blockKey string,
	fetch func(ctx context.Context) ([]byte, error),
) ([]byte, error) {
	for {
		bc.inflightMu.Lock()
		if existing, ok := bc.inflight[blockKey]; ok {
			bc.inflightMu.Unlock()
			select {
			case <-existing.done:
				if existing.err != nil && ctx.Err() == nil &&
					(errors.Is(existing.err, context.Canceled) || errors.Is(existing.err, context.DeadlineExceeded)) {
					continue
				}
				return existing.data, existing.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		flight := &blockFlight{done: make(chan struct{})}
		bc.inflight[blockKey] = flight
		bc.inflightMu.Unlock()

		data, err := func() ([]byte, error) {
			defer func() {
				bc.inflightMu.Lock()
				delete(bc.inflight, blockKey)
				bc.inflightMu.Unlock()
				close(flight.done)
			}()
			if cached, ok := bc.readFull(blockKey); ok {
				flight.data = cached
				return cached, nil
			}
			d, ferr := fetch(ctx)
			if ferr == nil && len(d) > 0 {
				bc.Put(blockKey, d)
			}
			flight.data = d
			flight.err = ferr
			return d, ferr
		}()
		return data, err
	}
}

func (bc *blockCache) evictToMaxLocked() {
	for bc.total > bc.maxBytes && bc.order.Len() > 0 {
		back := bc.order.Back()
		if back == nil {
			break
		}
		bc.removeEntryLocked(back.Value.(*blockCacheEntry))
	}
}

func (bc *blockCache) evictForFreeSpaceLocked() {
	for bc.order.Len() > 0 {
		back := bc.order.Back()
		if back == nil {
			break
		}
		bc.removeEntryLocked(back.Value.(*blockCacheEntry))
		ratio, ok := bc.freeRatioFn(bc.dir)
		bc.lastFreeRatio = ratio
		bc.lastFreeRatioOK = ok
		bc.lastFreeCheck = time.Now()
		if !ok || ratio >= bc.freeRatio {
			break
		}
	}
}

func (bc *blockCache) removeEntryLocked(entry *blockCacheEntry) {
	if entry == nil {
		return
	}
	delete(bc.entries, entry.hash)
	if entry.elem != nil {
		bc.order.Remove(entry.elem)
		entry.elem = nil
	}
	bc.total -= entry.size
	if bc.total < 0 {
		bc.total = 0
	}
	_ = os.Remove(filepath.Join(bc.dir, entry.relPath))
}

func (bc *blockCache) stats() (count int, totalBytes int64) {
	if bc == nil {
		return 0, 0
	}
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return len(bc.entries), bc.total
}

/* Direct Presigned Full-Block HTTP Fetcher */

func newPresignedHTTPClient() *http.Client {
	var transport *http.Transport
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = t.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 64
	transport.TLSHandshakeTimeout = 15 * time.Second
	transport.ResponseHeaderTimeout = 60 * time.Second
	transport.IdleConnTimeout = 90 * time.Second
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 0 && (req.URL.Scheme != via[0].URL.Scheme || req.URL.Host != via[0].URL.Host) {
				req.Header.Del("Authorization")
				req.Header.Del("X-Dat9-Actor")
			}
			if len(via) >= 10 {
				return errors.New("too many redirects")
			}
			return nil
		},
	}
}

func (f *FS) fetchPresignedBlock(
	ctx context.Context,
	presignedURL string,
	headers map[string]string,
	maxBytes int64,
) ([]byte, error) {
	if presignedURL == "" {
		return nil, errors.New("v2/meta presigned block GET: URL is required")
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxBlockSize
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, presignedURL, nil)
	if err != nil {
		return nil, fmt.Errorf("v2/meta presigned block GET: create request: %w", redactPresignedErr(err))
	}
	for k, v := range headers {
		if isForbiddenBlockHeader(k) {
			continue
		}
		req.Header.Set(k, v)
	}

	httpClient := f.presignedHTTP
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("v2/meta presigned block GET: %w", redactPresignedErr(err))
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
		if rerr != nil {
			return nil, fmt.Errorf("v2/meta presigned block GET read: %w", rerr)
		}
		if int64(len(data)) > maxBytes {
			return nil, errBlockTooLarge
		}
		return data, nil
	case http.StatusForbidden:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxPresignedErrBodyBytes))
		return nil, fmt.Errorf("v2/meta presigned block GET: HTTP 403: %s (presign expired)", string(body))
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxPresignedErrBodyBytes))
		return nil, fmt.Errorf("v2/meta presigned block GET: HTTP %d: %s", resp.StatusCode, string(body))
	}
}

func isForbiddenBlockHeader(key string) bool {
	return strings.EqualFold(key, "host") ||
		strings.EqualFold(key, "authorization") ||
		strings.EqualFold(key, "x-dat9-actor") ||
		strings.EqualFold(key, "range")
}

func redactPresignedErr(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	cleanURL := urlErr.URL
	if i := strings.IndexByte(cleanURL, '?'); i >= 0 {
		cleanURL = cleanURL[:i] + "?[redacted]"
	}
	return &url.Error{Op: urlErr.Op, URL: cleanURL, Err: urlErr.Err}
}
