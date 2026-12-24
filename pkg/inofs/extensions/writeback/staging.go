package writeback

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Production Crash-Recovery WAL Staging Store */

var (
	// ErrRecoveryConflict is returned by Recover when a deferred-create WAL
	// record collides with an existing entry at the same parent/name or when a
	// node WAL's BaseRevision no longer matches the remote revision, refusing
	// to overwrite another writer's file.
	ErrRecoveryConflict = errors.New("writeback: recovery create conflict")

	walMagic             = [8]byte{'D', '9', 'W', 'B', 'W', 'A', 'L', 0}
	errCorruptWAL        = errors.New("writeback: corrupt staging WAL")
	walStreamChunk       = 256 * 1024
	stageOpIDFallbackSeq atomic.Uint64

	walBufWriterPool = sync.Pool{
		New: func() any {
			return bufio.NewWriterSize(io.Discard, walStreamChunk)
		},
	}
)

func newStageOpID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	seq := stageOpIDFallbackSeq.Add(1)
	return fmt.Sprintf("%016x%016x", uint64(time.Now().UnixNano()), seq)
}

const (
	walVersion      uint16 = 2
	walHeaderBytes         = 16
	walMaxSegBytes         = 4 * 1024 * 1024
	walMaxStringLen        = 64 * 1024

	stageKindNode   uint8 = 1
	stageKindCreate uint8 = 2

	stageFlagHasTruncate    uint32 = 1 << 0
	stageFlagHasPendingSize uint32 = 1 << 1
	stageFlagHasMode        uint32 = 1 << 2
	stageFlagHasUID         uint32 = 1 << 3
	stageFlagHasGID         uint32 = 1 << 4
	stageFlagHasAtime       uint32 = 1 << 5
	stageFlagHasMtime       uint32 = 1 << 6
	stageFlagHasCtime       uint32 = 1 << 7
	stageFlagKillSUIDGID    uint32 = 1 << 8
	stageFlagExclusive      uint32 = 1 << 9
	stageFlagHasBaseRev     uint32 = 1 << 10
)

// RecoveryStats summarizes the outcome of WAL crash-recovery replay.
type RecoveryStats struct {
	RecoveredNodes   int64
	RecoveredCreates int64
	StaleRemoved     int64
	CorruptFiles     int64
	TmpRemoved       int64
	FailedFiles      int64
	RecoveredBytes   int64
	LastError        error
}

type stageRecordMeta struct {
	Kind         uint8
	NodeID       string // stageKindNode
	ParentNodeID string // stageKindCreate
	Name         string // stageKindCreate
	Flags        uint32
	LogicalSize  int64
	TruncateSize int64
	Mode         uint32
	UID          uint32
	GID          uint32
	Atime        time.Time
	Mtime        time.Time
	Ctime        time.Time
	BaseRevision int64
	OpID         string
}

func (m stageRecordMeta) hasTruncate() bool    { return m.Flags&stageFlagHasTruncate != 0 }
func (m stageRecordMeta) hasPendingSize() bool { return m.Flags&stageFlagHasPendingSize != 0 }
func (m stageRecordMeta) hasBaseRevision() bool {
	return m.Flags&stageFlagHasBaseRev != 0 && m.BaseRevision > 0
}

func (m stageRecordMeta) setAttrRequest() (inofs.SetAttrRequest, bool) {
	var req inofs.SetAttrRequest
	var anyField bool
	if m.Flags&stageFlagHasMode != 0 {
		v := m.Mode
		req.Mode = &v
		anyField = true
	}
	if m.Flags&stageFlagHasUID != 0 {
		v := m.UID
		req.UID = &v
		anyField = true
	}
	if m.Flags&stageFlagHasGID != 0 {
		v := m.GID
		req.GID = &v
		anyField = true
	}
	if m.Flags&stageFlagHasAtime != 0 {
		v := m.Atime
		req.Atime = &v
		anyField = true
	}
	if m.Flags&stageFlagHasMtime != 0 {
		v := m.Mtime
		req.Mtime = &v
		anyField = true
	}
	if m.Flags&stageFlagHasCtime != 0 {
		v := m.Ctime
		req.Ctime = &v
		anyField = true
	}
	if m.Flags&stageFlagKillSUIDGID != 0 {
		req.KillSUIDGID = true
		anyField = true
	}
	return req, anyField
}

// stageStore persists framed, CRC32-protected WAL records to <CacheDir>/staging/
// with atomic file + directory fsync (or deferred background SyncPending when
// LazyStaging is enabled) so closed or fsynced dirty files survive process
// crashes (kill -9 / power loss) before background upload completes.
type stageStore struct {
	dir        string
	logger     *zap.Logger
	seq        atomic.Uint64
	syncMu     sync.Mutex
	mu         sync.Mutex
	dirtyFiles map[string]struct{}

	syncFileFn func(string) (bool, error)
	syncDirFn  func(string) error
	fileSyncs  atomic.Int64
	dirSyncs   atomic.Int64
}

func openStageStore(dir string, log *zap.Logger) (*stageStore, error) {
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create staging dir %s: %w", dir, err)
	}
	if log == nil {
		log = zap.NewNop()
	}
	return &stageStore{
		dir:        dir,
		logger:     log,
		dirtyFiles: make(map[string]struct{}),
		syncFileFn: syncExistingFile,
		syncDirFn:  syncDir,
	}, nil
}

// PersistStream atomically writes and fsyncs one WAL record, streaming payloads
// from RAM and/or spill files without loading large files into memory.
// Returns the basename of the newly committed .wal file.
func (s *stageStore) PersistStream(meta stageRecordMeta, refs []spanRef) (string, error) {
	return s.persistStream(meta, refs, true)
}

func (s *stageStore) persistStream(meta stageRecordMeta, refs []spanRef, syncNow bool) (string, error) {
	if s == nil {
		return "", nil
	}
	seq := s.seq.Add(1)
	name := fmt.Sprintf("%020d-%08d.wal", time.Now().UnixNano(), seq)
	dst := filepath.Join(s.dir, name)
	tmp := dst + ".tmp"

	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", fmt.Errorf("open stage temp %s: %w", tmp, err)
	}

	cleanupTmp := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}

	// Write 16-byte header with zero CRC placeholder; CRC covers bytes [12..EOF).
	var hdr [walHeaderBytes]byte
	copy(hdr[0:8], walMagic[:])
	binary.LittleEndian.PutUint16(hdr[12:14], walVersion)
	hdr[14] = meta.Kind
	hdr[15] = 0

	if _, err := f.Write(hdr[:]); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage header: %w", err)
	}

	hasher := crc32.NewIEEE()
	_, _ = hasher.Write(hdr[12:16])

	bw := walBufWriterPool.Get().(*bufio.Writer)
	bw.Reset(f)
	defer func() {
		bw.Reset(io.Discard)
		walBufWriterPool.Put(bw)
	}()
	mw := io.MultiWriter(bw, hasher)

	if err := writeStageMeta(mw, meta); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage metadata: %w", err)
	}

	// Count segments after splitting any span larger than walMaxSegBytes.
	var segCount uint64
	for _, r := range refs {
		if r.length <= 0 {
			continue
		}
		segCount += uint64((r.length + walMaxSegBytes - 1) / walMaxSegBytes)
	}
	if err := writeUint32(mw, uint32(segCount)); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage segment count: %w", err)
	}

	var (
		copyPB  = pooledBuf{class: -1}
		copyBuf []byte
	)
	defer func() {
		ioBufPool.put(copyPB)
	}()
	var segHdr [12]byte
	for _, r := range refs {
		pos := r.start
		rem := r.length
		srcOff := int64(0)
		for rem > 0 {
			step := min(rem, int64(walMaxSegBytes))
			binary.LittleEndian.PutUint64(segHdr[0:8], uint64(pos))
			binary.LittleEndian.PutUint32(segHdr[8:12], uint32(step))
			if _, err := mw.Write(segHdr[:]); err != nil {
				cleanupTmp()
				return "", fmt.Errorf("write stage segment header: %w", err)
			}
			if r.spill != nil {
				if copyBuf == nil {
					copyPB, copyBuf = ioBufPool.get(walStreamChunk)
				}
				chunkRem := step
				chunkOff := r.fileOff + srcOff
				for chunkRem > 0 {
					n := min(chunkRem, int64(len(copyBuf)))
					if err := r.spill.readAt(chunkOff, copyBuf[:n]); err != nil {
						cleanupTmp()
						return "", fmt.Errorf("read spill for stage: %w", err)
					}
					if _, err := mw.Write(copyBuf[:n]); err != nil {
						cleanupTmp()
						return "", fmt.Errorf("write spill stage payload: %w", err)
					}
					chunkOff += n
					chunkRem -= n
				}
			} else if step > 0 {
				if _, err := mw.Write(r.data[srcOff : srcOff+step]); err != nil {
					cleanupTmp()
					return "", fmt.Errorf("write ram stage payload: %w", err)
				}
			}
			pos += step
			srcOff += step
			rem -= step
		}
	}

	if err := bw.Flush(); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("flush stage buffer: %w", err)
	}

	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], hasher.Sum32())
	if _, err := f.WriteAt(crcBuf[:], 8); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage crc32: %w", err)
	}
	if syncNow {
		if err := f.Sync(); err != nil {
			cleanupTmp()
			return "", fmt.Errorf("sync stage file: %w", err)
		}
		s.fileSyncs.Add(1)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("close stage file: %w", err)
	}

	s.mu.Lock()
	renameErr := os.Rename(tmp, dst)
	if renameErr == nil && !syncNow {
		s.dirtyFiles[name] = struct{}{}
	}
	s.mu.Unlock()

	if renameErr != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("commit stage file: %w", renameErr)
	}
	if syncNow {
		if dirSyncErr := s.syncDirFn(s.dir); dirSyncErr != nil {
			s.logger.Warn("writeback staging directory fsync failed",
				zap.String("dir", s.dir),
				zap.Error(dirSyncErr),
			)
		} else {
			s.dirSyncs.Add(1)
		}
	}
	return name, nil
}

// SyncFile synchronously fsyncs a single lazily-staged WAL file and the staging
// directory, clearing it from dirtyFiles. Returns (false, nil) if the file was
// still marked dirty but no longer exists on disk.
func (s *stageStore) SyncFile(name string) (bool, error) {
	if s == nil || name == "" {
		return false, nil
	}
	s.mu.Lock()
	_, dirty := s.dirtyFiles[name]
	s.mu.Unlock()
	if !dirty {
		return true, nil
	}

	existed, err := s.syncFileFn(filepath.Join(s.dir, name))
	if err != nil {
		return false, err
	}
	if !existed {
		s.mu.Lock()
		delete(s.dirtyFiles, name)
		s.mu.Unlock()
		return false, nil
	}
	s.fileSyncs.Add(1)
	if dirSyncErr := s.syncDirFn(s.dir); dirSyncErr != nil {
		s.logger.Warn("writeback staging directory fsync failed",
			zap.String("dir", s.dir),
			zap.Error(dirSyncErr),
		)
		return true, dirSyncErr
	}
	s.dirSyncs.Add(1)
	s.mu.Lock()
	delete(s.dirtyFiles, name)
	s.mu.Unlock()
	return true, nil
}

// SyncPending fsyncs all lazily-staged WAL files still awaiting durability,
// followed by a single directory fsync. When no dirty WAL files are pending,
// SyncPending returns immediately with zero disk I/O.
func (s *stageStore) SyncPending() error {
	if s == nil {
		return nil
	}
	s.syncMu.Lock()
	defer s.syncMu.Unlock()

	s.mu.Lock()
	if len(s.dirtyFiles) == 0 {
		s.mu.Unlock()
		return nil
	}
	pending := make([]string, 0, len(s.dirtyFiles))
	for name := range s.dirtyFiles {
		pending = append(pending, name)
	}
	s.mu.Unlock()

	var (
		synced     []string
		gone       []string
		anyExisted bool
		firstErr   error
	)
	for _, name := range pending {
		existed, err := s.syncFileFn(filepath.Join(s.dir, name))
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if existed {
			s.fileSyncs.Add(1)
			anyExisted = true
			synced = append(synced, name)
		} else {
			gone = append(gone, name)
		}
	}

	var dirSyncErr error
	if anyExisted {
		dirSyncErr = s.syncDirFn(s.dir)
		if dirSyncErr != nil {
			s.logger.Warn("writeback staging directory fsync failed",
				zap.String("dir", s.dir),
				zap.Error(dirSyncErr),
			)
			if firstErr == nil {
				firstErr = dirSyncErr
			}
		} else {
			s.dirSyncs.Add(1)
		}
	}

	if len(gone) > 0 || (dirSyncErr == nil && len(synced) > 0) {
		s.mu.Lock()
		for _, name := range gone {
			delete(s.dirtyFiles, name)
		}
		if dirSyncErr == nil {
			for _, name := range synced {
				delete(s.dirtyFiles, name)
			}
		}
		s.mu.Unlock()
	}
	return firstErr
}

func (s *stageStore) pendingSyncCount() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.dirtyFiles)
}

// RemoveFile deletes a committed WAL file by basename and removes it from the
// pending-sync set so files uploaded before SyncWindow incur zero disk fsyncs.
func (s *stageStore) RemoveFile(name string) {
	if s == nil || name == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dirtyFiles, name)
	_ = os.Remove(filepath.Join(s.dir, name))
}

// ExistsFile reports whether the named WAL file currently exists on disk.
func (s *stageStore) ExistsFile(name string) bool {
	if s == nil || name == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := os.Stat(filepath.Join(s.dir, name))
	return err == nil
}

// Count reports the number of .wal files currently stored in the staging directory.
func (s *stageStore) Count() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0
	}
	n := 0
	for _, ent := range entries {
		if !ent.IsDir() && strings.HasSuffix(ent.Name(), ".wal") {
			n++
		}
	}
	return n
}

func (s *stageStore) scanForRecovery() (walFiles []string, tmpRemoved int64, err error) {
	if s == nil {
		return nil, 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if strings.HasSuffix(name, ".tmp") {
			if rmErr := os.Remove(filepath.Join(s.dir, name)); rmErr == nil {
				tmpRemoved++
			}
			continue
		}
		if strings.HasSuffix(name, ".wal") {
			walFiles = append(walFiles, name)
		}
	}
	sort.Strings(walFiles)
	return walFiles, tmpRemoved, nil
}

func (s *stageStore) quarantine(name string) {
	if s == nil || name == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dirtyFiles, name)
	src := filepath.Join(s.dir, name)
	dst := src + ".corrupt"
	if err := os.Rename(src, dst); err != nil {
		_ = os.Remove(src)
	}
}

/* Streaming WAL Reader and Validator */

type walReader struct {
	f             *os.File
	br            *bufio.Reader
	meta          stageRecordMeta
	segCount      uint32
	segsRead      uint32
	hasPendingHdr bool
	pendingOff    int64
	pendingLen    int
}

func (s *stageStore) verifyAndOpen(name string) (*walReader, error) {
	path := filepath.Join(s.dir, name)
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	closeOnErr := func(e error) (*walReader, error) {
		_ = f.Close()
		return nil, e
	}

	var hdr [walHeaderBytes]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return closeOnErr(fmt.Errorf("%w: short header: %v", errCorruptWAL, err))
	}
	if string(hdr[0:8]) != string(walMagic[:]) {
		return closeOnErr(fmt.Errorf("%w: invalid magic", errCorruptWAL))
	}
	expectedCRC := binary.LittleEndian.Uint32(hdr[8:12])
	ver := binary.LittleEndian.Uint16(hdr[12:14])
	kind := hdr[14]
	if ver == 0 || ver > walVersion {
		return closeOnErr(fmt.Errorf("%w: unsupported version %d", errCorruptWAL, ver))
	}
	if kind != stageKindNode && kind != stageKindCreate {
		return closeOnErr(fmt.Errorf("%w: unknown record kind %d", errCorruptWAL, kind))
	}

	hasher := crc32.NewIEEE()
	_, _ = hasher.Write(hdr[12:16])
	crcPB, buf := ioBufPool.get(walStreamChunk)
	_, copyErr := io.CopyBuffer(hasher, f, buf)
	ioBufPool.put(crcPB)
	if copyErr != nil {
		return closeOnErr(fmt.Errorf("%w: crc scan: %v", errCorruptWAL, copyErr))
	}
	if got := hasher.Sum32(); got != expectedCRC {
		return closeOnErr(fmt.Errorf("%w: crc32 mismatch got=0x%08x want=0x%08x", errCorruptWAL, got, expectedCRC))
	}

	if _, err := f.Seek(walHeaderBytes, io.SeekStart); err != nil {
		return closeOnErr(err)
	}
	br := bufio.NewReaderSize(f, walStreamChunk)
	meta, err := readStageMeta(br, kind, ver)
	if err != nil {
		return closeOnErr(fmt.Errorf("%w: metadata: %v", errCorruptWAL, err))
	}
	segCount, err := readUint32(br)
	if err != nil {
		return closeOnErr(fmt.Errorf("%w: segment count: %v", errCorruptWAL, err))
	}

	return &walReader{
		f:        f,
		br:       br,
		meta:     meta,
		segCount: segCount,
	}, nil
}

func (r *walReader) close() {
	if r != nil && r.f != nil {
		_ = r.f.Close()
		r.f = nil
	}
}

func (r *walReader) readNextBatch(maxBatchBytes int) ([]inofs.WriteSegment, []pooledBuf, int64, bool, error) {
	if maxBatchBytes < 4096 {
		maxBatchBytes = 4096
	}
	maxSegCoalesce := min(maxBatchBytes, walMaxSegBytes)
	var (
		batch      []inofs.WriteSegment
		rented     []pooledBuf
		batchBytes int
		segHdr     [12]byte
	)

	for r.segsRead < r.segCount {
		var (
			off    int64
			segLen int
		)
		if r.hasPendingHdr {
			off = r.pendingOff
			segLen = r.pendingLen
		} else {
			if _, err := io.ReadFull(r.br, segHdr[:]); err != nil {
				releasePooledBufs(rented)
				return nil, nil, 0, false, fmt.Errorf("%w: segment header: %v", errCorruptWAL, err)
			}
			off = int64(binary.LittleEndian.Uint64(segHdr[0:8]))
			segLen = int(binary.LittleEndian.Uint32(segHdr[8:12]))
			if off < 0 || segLen < 0 || segLen > walMaxSegBytes {
				releasePooledBufs(rented)
				return nil, nil, 0, false, fmt.Errorf("%w: invalid segment off=%d len=%d", errCorruptWAL, off, segLen)
			}
		}

		if batchBytes > 0 && batchBytes+segLen > maxBatchBytes {
			r.hasPendingHdr = true
			r.pendingOff = off
			r.pendingLen = segLen
			return batch, rented, int64(batchBytes), false, nil
		}
		r.hasPendingHdr = false

		if n := len(batch); n > 0 && batch[n-1].Offset+int64(len(batch[n-1].Data)) == off &&
			len(batch[n-1].Data)+segLen <= maxSegCoalesce {
			last := &batch[n-1]
			oldLen := len(last.Data)
			needLen := oldLen + segLen
			if needLen <= cap(last.Data) {
				dst := last.Data[:needLen]
				if segLen > 0 {
					if _, err := io.ReadFull(r.br, dst[oldLen:needLen]); err != nil {
						releasePooledBufs(rented)
						return nil, nil, 0, false, fmt.Errorf("%w: segment payload: %v", errCorruptWAL, err)
					}
				}
				last.Data = dst
			} else {
				pb, dst := ioBufPool.get(needLen)
				rented = append(rented, pb)
				copy(dst[:oldLen], last.Data)
				if segLen > 0 {
					if _, err := io.ReadFull(r.br, dst[oldLen:needLen]); err != nil {
						releasePooledBufs(rented)
						return nil, nil, 0, false, fmt.Errorf("%w: segment payload: %v", errCorruptWAL, err)
					}
				}
				last.Data = dst[:needLen]
			}
		} else {
			pb, data := ioBufPool.get(segLen)
			rented = append(rented, pb)
			if segLen > 0 {
				if _, err := io.ReadFull(r.br, data); err != nil {
					releasePooledBufs(rented)
					return nil, nil, 0, false, fmt.Errorf("%w: segment payload: %v", errCorruptWAL, err)
				}
			}
			batch = append(batch, inofs.WriteSegment{Offset: off, Data: data})
		}

		r.segsRead++
		batchBytes += segLen
	}

	// Ensure no trailing unparsed bytes remain after the last declared segment.
	var extra [1]byte
	if n, err := r.br.Read(extra[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		releasePooledBufs(rented)
		return nil, nil, 0, false, fmt.Errorf("%w: trailing bytes after segments", errCorruptWAL)
	}

	return batch, rented, int64(batchBytes), true, nil
}

// persistFromReader atomically writes and fsyncs a new WAL record with meta,
// streaming all remaining unread segments from rd directly to disk without
// buffering the full payload in RAM.
func (s *stageStore) persistFromReader(meta stageRecordMeta, rd *walReader, syncNow bool) (string, error) {
	if s == nil {
		return "", nil
	}
	seq := s.seq.Add(1)
	name := fmt.Sprintf("%020d-%08d.wal", time.Now().UnixNano(), seq)
	dst := filepath.Join(s.dir, name)
	tmp := dst + ".tmp"

	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", fmt.Errorf("open stage temp %s: %w", tmp, err)
	}
	cleanupTmp := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}

	var hdr [walHeaderBytes]byte
	copy(hdr[0:8], walMagic[:])
	binary.LittleEndian.PutUint16(hdr[12:14], walVersion)
	hdr[14] = meta.Kind
	hdr[15] = 0
	if _, err := f.Write(hdr[:]); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage header: %w", err)
	}

	hasher := crc32.NewIEEE()
	_, _ = hasher.Write(hdr[12:16])

	bw := walBufWriterPool.Get().(*bufio.Writer)
	bw.Reset(f)
	defer func() {
		bw.Reset(io.Discard)
		walBufWriterPool.Put(bw)
	}()
	mw := io.MultiWriter(bw, hasher)

	if err := writeStageMeta(mw, meta); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage metadata: %w", err)
	}

	var remCount uint32
	if rd != nil && rd.segsRead < rd.segCount {
		remCount = rd.segCount - rd.segsRead
	}
	if err := writeUint32(mw, remCount); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage segment count: %w", err)
	}

	if rd != nil {
		if remCount > 0 {
			copyPB, copyBuf := ioBufPool.get(walStreamChunk)
			defer ioBufPool.put(copyPB)
			var segHdr [12]byte
			for range remCount {
				var (
					off    int64
					segLen int
				)
				if rd.hasPendingHdr {
					off = rd.pendingOff
					segLen = rd.pendingLen
					rd.hasPendingHdr = false
				} else {
					if _, err := io.ReadFull(rd.br, segHdr[:]); err != nil {
						cleanupTmp()
						return "", fmt.Errorf("%w: segment header: %v", errCorruptWAL, err)
					}
					off = int64(binary.LittleEndian.Uint64(segHdr[0:8]))
					segLen = int(binary.LittleEndian.Uint32(segHdr[8:12]))
					if off < 0 || segLen < 0 || segLen > walMaxSegBytes {
						cleanupTmp()
						return "", fmt.Errorf("%w: invalid segment off=%d len=%d", errCorruptWAL, off, segLen)
					}
				}
				binary.LittleEndian.PutUint64(segHdr[0:8], uint64(off))
				binary.LittleEndian.PutUint32(segHdr[8:12], uint32(segLen))
				if _, err := mw.Write(segHdr[:]); err != nil {
					cleanupTmp()
					return "", fmt.Errorf("write stage segment header: %w", err)
				}
				rem := int64(segLen)
				for rem > 0 {
					n := min(rem, int64(len(copyBuf)))
					if _, err := io.ReadFull(rd.br, copyBuf[:n]); err != nil {
						cleanupTmp()
						return "", fmt.Errorf("%w: segment payload: %v", errCorruptWAL, err)
					}
					if _, err := mw.Write(copyBuf[:n]); err != nil {
						cleanupTmp()
						return "", fmt.Errorf("write stage segment payload: %w", err)
					}
					rem -= n
				}
				rd.segsRead++
			}
		}
		var extra [1]byte
		if n, err := rd.br.Read(extra[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
			cleanupTmp()
			return "", fmt.Errorf("%w: trailing bytes after segments", errCorruptWAL)
		}
	}

	if err := bw.Flush(); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("flush stage buffer: %w", err)
	}
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], hasher.Sum32())
	if _, err := f.WriteAt(crcBuf[:], 8); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write stage crc32: %w", err)
	}
	if syncNow {
		if err := f.Sync(); err != nil {
			cleanupTmp()
			return "", fmt.Errorf("sync stage file: %w", err)
		}
		s.fileSyncs.Add(1)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("close stage file: %w", err)
	}

	s.mu.Lock()
	renameErr := os.Rename(tmp, dst)
	if renameErr == nil && !syncNow {
		s.dirtyFiles[name] = struct{}{}
	}
	s.mu.Unlock()
	if renameErr != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("commit stage file: %w", renameErr)
	}
	if syncNow {
		if dirSyncErr := s.syncDirFn(s.dir); dirSyncErr != nil {
			s.logger.Warn("writeback staging directory fsync failed",
				zap.String("dir", s.dir),
				zap.Error(dirSyncErr),
			)
		} else {
			s.dirSyncs.Add(1)
		}
	}
	return name, nil
}

/* Binary Encoding Helpers */

func writeUint32(w io.Writer, v uint32) error {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], v)
	_, err := w.Write(b[:])
	return err
}

func readUint32(r io.Reader) (uint32, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b[:]), nil
}

func writeString(w io.Writer, s string) error {
	if len(s) > walMaxStringLen {
		return fmt.Errorf("string exceeds max length (%d)", len(s))
	}
	if err := writeUint32(w, uint32(len(s))); err != nil {
		return err
	}
	if len(s) == 0 {
		return nil
	}
	_, err := io.WriteString(w, s)
	return err
}

func readString(r io.Reader) (string, error) {
	n, err := readUint32(r)
	if err != nil {
		return "", err
	}
	if n > walMaxStringLen {
		return "", fmt.Errorf("string length %d exceeds max", n)
	}
	if n == 0 {
		return "", nil
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func writeStageMeta(w io.Writer, m stageRecordMeta) error {
	switch m.Kind {
	case stageKindNode:
		if err := writeString(w, m.NodeID); err != nil {
			return err
		}
		var fixed [56]byte
		binary.LittleEndian.PutUint64(fixed[0:8], uint64(m.LogicalSize))
		binary.LittleEndian.PutUint32(fixed[8:12], m.Flags)
		binary.LittleEndian.PutUint64(fixed[12:20], uint64(m.TruncateSize))
		binary.LittleEndian.PutUint32(fixed[20:24], m.Mode)
		binary.LittleEndian.PutUint32(fixed[24:28], m.UID)
		binary.LittleEndian.PutUint32(fixed[28:32], m.GID)
		binary.LittleEndian.PutUint64(fixed[32:40], uint64(m.Atime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[40:48], uint64(m.Mtime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[48:56], uint64(m.Ctime.UnixNano()))
		if _, err := w.Write(fixed[:]); err != nil {
			return err
		}
	case stageKindCreate:
		if err := writeString(w, m.ParentNodeID); err != nil {
			return err
		}
		if err := writeString(w, m.Name); err != nil {
			return err
		}
		var fixed [48]byte
		binary.LittleEndian.PutUint32(fixed[0:4], m.Flags)
		binary.LittleEndian.PutUint32(fixed[4:8], m.Mode)
		binary.LittleEndian.PutUint32(fixed[8:12], m.UID)
		binary.LittleEndian.PutUint32(fixed[12:16], m.GID)
		binary.LittleEndian.PutUint64(fixed[16:24], uint64(m.LogicalSize))
		binary.LittleEndian.PutUint64(fixed[24:32], uint64(m.Atime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[32:40], uint64(m.Mtime.UnixNano()))
		binary.LittleEndian.PutUint64(fixed[40:48], uint64(m.Ctime.UnixNano()))
		if _, err := w.Write(fixed[:]); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown stage record kind %d", m.Kind)
	}
	var revBuf [8]byte
	binary.LittleEndian.PutUint64(revBuf[:], uint64(m.BaseRevision))
	if _, err := w.Write(revBuf[:]); err != nil {
		return err
	}
	return writeString(w, m.OpID)
}

func readStageMeta(r io.Reader, kind uint8, version uint16) (stageRecordMeta, error) {
	m := stageRecordMeta{Kind: kind}
	switch kind {
	case stageKindNode:
		var err error
		if m.NodeID, err = readString(r); err != nil {
			return m, err
		}
		if m.NodeID == "" {
			return m, errors.New("empty node_id")
		}
		var fixed [56]byte
		if _, err := io.ReadFull(r, fixed[:]); err != nil {
			return m, err
		}
		m.LogicalSize = int64(binary.LittleEndian.Uint64(fixed[0:8]))
		m.Flags = binary.LittleEndian.Uint32(fixed[8:12])
		m.TruncateSize = int64(binary.LittleEndian.Uint64(fixed[12:20]))
		m.Mode = binary.LittleEndian.Uint32(fixed[20:24])
		m.UID = binary.LittleEndian.Uint32(fixed[24:28])
		m.GID = binary.LittleEndian.Uint32(fixed[28:32])
		m.Atime = time.Unix(0, int64(binary.LittleEndian.Uint64(fixed[32:40])))
		m.Mtime = time.Unix(0, int64(binary.LittleEndian.Uint64(fixed[40:48])))
		m.Ctime = time.Unix(0, int64(binary.LittleEndian.Uint64(fixed[48:56])))
		if m.LogicalSize < 0 || (m.hasTruncate() && m.TruncateSize < 0) {
			return m, errors.New("negative size in node WAL")
		}
	case stageKindCreate:
		var err error
		if m.ParentNodeID, err = readString(r); err != nil {
			return m, err
		}
		if m.Name, err = readString(r); err != nil {
			return m, err
		}
		if m.ParentNodeID == "" || m.Name == "" {
			return m, errors.New("empty parent_node_id or name")
		}
		var fixed [48]byte
		if _, err := io.ReadFull(r, fixed[:]); err != nil {
			return m, err
		}
		m.Flags = binary.LittleEndian.Uint32(fixed[0:4])
		m.Mode = binary.LittleEndian.Uint32(fixed[4:8])
		m.UID = binary.LittleEndian.Uint32(fixed[8:12])
		m.GID = binary.LittleEndian.Uint32(fixed[12:16])
		m.LogicalSize = int64(binary.LittleEndian.Uint64(fixed[16:24]))
		m.Atime = time.Unix(0, int64(binary.LittleEndian.Uint64(fixed[24:32])))
		m.Mtime = time.Unix(0, int64(binary.LittleEndian.Uint64(fixed[32:40])))
		m.Ctime = time.Unix(0, int64(binary.LittleEndian.Uint64(fixed[40:48])))
		if m.LogicalSize < 0 {
			return m, errors.New("negative size in create WAL")
		}
	default:
		return m, fmt.Errorf("unknown stage record kind %d", kind)
	}
	if version >= 2 {
		var revBuf [8]byte
		if _, err := io.ReadFull(r, revBuf[:]); err != nil {
			return m, err
		}
		m.BaseRevision = int64(binary.LittleEndian.Uint64(revBuf[:]))
		if m.BaseRevision < 0 {
			return m, errors.New("negative base_revision in WAL")
		}
		var err error
		if m.OpID, err = readString(r); err != nil {
			return m, err
		}
	}
	return m, nil
}

/* WritebackFS WAL Crash Recovery */

// Recover replays any pending crash-recovery WAL files from <CacheDir>/staging/
// onto Inner. Stale .tmp files are deleted, corrupted/truncated WAL files are
// quarantined without aborting startup, stale WALs for deleted remote nodes are
// pruned, and conflict or transient backend errors leave the corresponding
// (possibly checkpointed) .wal intact on disk so no committed user data is ever
// silently dropped or overwritten.
func (w *WritebackFS) Recover(ctx context.Context) error {
	if w.stage == nil {
		return nil
	}
	w.recoverRunMu.Lock()
	defer w.recoverRunMu.Unlock()

	walFiles, tmpRemoved, err := w.stage.scanForRecovery()
	if err != nil {
		return fmt.Errorf("scan staging dir: %w", err)
	}

	stats := RecoveryStats{TmpRemoved: tmpRemoved}
	if len(walFiles) == 0 {
		w.setRecoverStats(stats)
		return nil
	}

	resolver, hasResolver := inofs.As[inofs.NodeIDResolver](w.Inner)
	if !hasResolver {
		w.cfg.Logger.Warn("writeback recovery skipped: inner filesystem does not implement NodeIDResolver",
			zap.Int("pending_wal_files", len(walFiles)),
		)
		w.setRecoverStats(stats)
		return nil
	}

	var firstErr error
	for _, name := range walFiles {
		if ctxErr := ctx.Err(); ctxErr != nil {
			stats.LastError = ctxErr
			w.setRecoverStats(stats)
			return ctxErr
		}

		rd, openErr := w.stage.verifyAndOpen(name)
		if openErr != nil {
			if errors.Is(openErr, errCorruptWAL) {
				w.cfg.Logger.Warn("quarantining corrupt writeback WAL file",
					zap.String("file", name),
					zap.Error(openErr),
				)
				w.stage.quarantine(name)
				stats.CorruptFiles++
				continue
			}
			stats.FailedFiles++
			if firstErr == nil {
				firstErr = openErr
			}
			continue
		}

		origKind := rd.meta.Kind
		nBytes, finalName, replayErr := w.replayWALRecord(ctx, resolver, name, rd)

		if replayErr != nil {
			if errors.Is(replayErr, errCorruptWAL) {
				w.cfg.Logger.Warn("quarantining corrupt writeback WAL payload",
					zap.String("file", finalName),
					zap.Error(replayErr),
				)
				w.stage.quarantine(finalName)
				stats.CorruptFiles++
				continue
			}
			if errors.Is(replayErr, inofs.ErrNotFound) {
				w.cfg.Logger.Warn("removing stale writeback WAL for deleted remote node",
					zap.String("file", finalName),
					zap.Uint8("kind", origKind),
				)
				w.stage.RemoveFile(finalName)
				stats.StaleRemoved++
				continue
			}
			// Conflict or transient error: keep finalName intact on disk so data is never lost.
			w.cfg.Logger.Warn("writeback WAL recovery deferred after backend error",
				zap.String("file", finalName),
				zap.Error(replayErr),
			)
			stats.FailedFiles++
			if firstErr == nil {
				firstErr = replayErr
			}
			continue
		}

		// Remove WAL ONLY after remote commit has fully succeeded.
		w.stage.RemoveFile(finalName)
		stats.RecoveredBytes += nBytes
		if origKind == stageKindCreate {
			stats.RecoveredCreates++
		} else {
			stats.RecoveredNodes++
		}
	}

	stats.LastError = firstErr
	w.setRecoverStats(stats)
	return firstErr
}

func wrapRecoveryErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, inofs.ErrConflictRevision) || errors.Is(err, inofs.ErrIdempotencyConflict) {
		return fmt.Errorf("%w: %w", ErrRecoveryConflict, err)
	}
	return err
}

func (w *WritebackFS) checkpointWAL(
	currentName string,
	rd *walReader,
	nextMeta stageRecordMeta,
) (string, *walReader, error) {
	cpName, err := w.stage.persistFromReader(nextMeta, rd, true)
	if err != nil {
		return currentName, rd, err
	}
	if rd != nil {
		rd.close()
	}
	w.stage.RemoveFile(currentName)
	reopened, err := w.stage.verifyAndOpen(cpName)
	if err != nil {
		return cpName, nil, err
	}
	return cpName, reopened, nil
}

func (w *WritebackFS) replayWALRecord(
	ctx context.Context,
	resolver inofs.NodeIDResolver,
	name string,
	rd *walReader,
) (int64, string, error) {
	defer func() {
		if rd != nil {
			rd.close()
		}
	}()

	meta := rd.meta
	switch meta.Kind {
	case stageKindCreate:
		parentIno, err := resolver.InternNodeID(ctx, meta.ParentNodeID)
		if err != nil {
			return 0, name, err
		}
		flags := uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL)
		attr, f, err := w.Inner.Create(ctx, parentIno, meta.Name, meta.Mode, flags)
		if err != nil {
			if errors.Is(err, inofs.ErrExist) {
				return 0, name, fmt.Errorf("%w: %w", ErrRecoveryConflict, inofs.ErrExist)
			}
			return 0, name, wrapRecoveryErr(err)
		}
		if f != nil {
			_ = f.Release(ctx)
		}

		// Empty deferred create with no pending metadata is complete once created.
		if meta.LogicalSize == 0 && rd.segCount == 0 {
			if _, hasMeta := meta.setAttrRequest(); !hasMeta {
				return 0, name, nil
			}
		}

		// Immediately promote the WAL on disk from stageKindCreate to stageKindNode
		// BEFORE writing any data or metadata so an interrupted replay retries
		// against the created NodeID instead of colliding with O_EXCL.
		nodeID, ok := resolver.ResolveNodeID(attr.Ino)
		if !ok {
			return 0, name, fmt.Errorf("resolve created node_id for ino %d: %w", attr.Ino, inofs.ErrStale)
		}
		promoted := meta
		promoted.Kind = stageKindNode
		promoted.NodeID = nodeID
		promoted.ParentNodeID = ""
		promoted.Name = ""
		promoted.TruncateSize = 0
		promoted.Flags &^= stageFlagExclusive | stageFlagHasTruncate
		if meta.LogicalSize > 0 || rd.segCount > 0 {
			promoted.Flags |= stageFlagHasPendingSize
		}
		if attr.Revision > 0 {
			promoted.BaseRevision = attr.Revision
			promoted.Flags |= stageFlagHasBaseRev
		} else {
			promoted.BaseRevision = 0
			promoted.Flags &^= stageFlagHasBaseRev
		}
		if promoted.OpID == "" {
			promoted.OpID = newStageOpID()
		}

		var cpErr error
		name, rd, cpErr = w.checkpointWAL(name, rd, promoted)
		if cpErr != nil {
			return 0, name, cpErr
		}
		nextRD := rd
		rd = nil
		return w.replayNodeWAL(ctx, attr.Ino, name, nextRD)

	case stageKindNode:
		ino, err := resolver.InternNodeID(ctx, meta.NodeID)
		if err != nil {
			return 0, name, err
		}
		nextRD := rd
		rd = nil
		return w.replayNodeWAL(ctx, ino, name, nextRD)

	default:
		return 0, name, fmt.Errorf("%w: unsupported kind %d", errCorruptWAL, meta.Kind)
	}
}

func (w *WritebackFS) replayNodeWAL(
	ctx context.Context,
	targetIno uint64,
	currentName string,
	rd *walReader,
) (int64, string, error) {
	defer func() {
		if rd != nil {
			rd.close()
		}
	}()

	meta := rd.meta
	if !meta.hasBaseRevision() {
		return 0, currentName, fmt.Errorf("%w: node %s WAL missing trusted base revision", ErrRecoveryConflict, meta.NodeID)
	}
	curRev := meta.BaseRevision
	strictCAS := true

	// Pre-check revision mismatch before mutating remote state.
	// Protects inline files (no upload-session idempotency table on server) and
	// test mock filesystems from overwriting newer remote revisions.
	if strictCAS {
		curAttr, gerr := w.Inner.GetAttr(ctx, targetIno)
		if gerr != nil {
			return 0, currentName, gerr
		}
		if curAttr.Revision > 0 && curAttr.Revision != curRev {
			hasExtentDataStep := curAttr.StorageType == "extent" && meta.OpID != "" &&
				(!meta.hasTruncate() || meta.TruncateSize >= meta.LogicalSize) &&
				rd.segCount > 0
			if !hasExtentDataStep {
				return 0, currentName, fmt.Errorf("%w: %w", ErrRecoveryConflict, inofs.ErrConflictRevision)
			}
		}
	}

	stepCtx := func(idem string) context.Context {
		if !strictCAS && idem == "" {
			return ctx
		}
		return inofs.WithWriteCAS(ctx, inofs.WriteCASOptions{
			ExpectedRevision: curRev,
			Strict:           strictCAS,
			IdempotencyKey:   idem,
		})
	}
	stepOpKey := func(tag string) string {
		if meta.OpID == "" {
			return ""
		}
		if tag == "" {
			return meta.OpID
		}
		return meta.OpID + ":" + tag
	}

	// Step 1: Pre-write truncate when truncated below final logical size.
	if meta.hasTruncate() && meta.TruncateSize < meta.LogicalSize {
		floor := meta.TruncateSize
		tReq := inofs.SetAttrRequest{Size: &floor}
		if strictCAS {
			tReq.ExpectedRevision = curRev
		}
		truncAttr, err := w.Inner.SetAttr(stepCtx(stepOpKey("trunc")), targetIno, tReq)
		if err != nil {
			return 0, currentName, wrapRecoveryErr(err)
		}
		if truncAttr.Revision > 0 {
			curRev = truncAttr.Revision
		}

		// Checkpoint WAL immediately so retry after truncate never replays
		// truncate or self-conflicts against the pre-truncate revision.
		cpMeta := meta
		cpMeta.Flags &^= stageFlagHasTruncate
		cpMeta.TruncateSize = 0
		cpMeta.Flags |= stageFlagHasPendingSize
		if curRev > 0 {
			cpMeta.BaseRevision = curRev
			cpMeta.Flags |= stageFlagHasBaseRev
			strictCAS = true
		}
		cpMeta.OpID = newStageOpID()
		var cpErr error
		currentName, rd, cpErr = w.checkpointWAL(currentName, rd, cpMeta)
		if cpErr != nil {
			return 0, currentName, cpErr
		}
		meta = cpMeta
	}

	// Step 2: Stream and apply data segment batches (and final expectedSize).
	var expectedSize *int64
	if meta.hasTruncate() || meta.hasPendingSize() {
		sz := meta.LogicalSize
		expectedSize = &sz
	}

	var (
		totalBytes int64
		applied    bool
		batchNum   int
	)
	for {
		segs, rented, batchBytes, final, rerr := rd.readNextBatch(w.flushBatchLimit())
		if rerr != nil {
			return totalBytes, currentName, rerr
		}
		if len(segs) == 0 && final {
			releasePooledBufs(rented)
			break
		}
		applied = true
		var exp *int64
		if final {
			exp = expectedSize
		}
		idem := stageBatchIdempotencyKey(meta.OpID, batchNum, final)
		wAttr, werr := inofs.ForwardWriteSegments(stepCtx(idem), w.Inner, targetIno, segs, exp)
		releasePooledBufs(rented)
		if werr != nil {
			return totalBytes, currentName, wrapRecoveryErr(werr)
		}
		totalBytes += batchBytes
		if wAttr.Revision > 0 {
			curRev = wAttr.Revision
		}
		if final {
			break
		}

		// Checkpoint remaining uncommitted segments with the advanced BaseRevision
		// and a fresh OpID so interrupted multi-batch replay resumes cleanly.
		cpMeta := meta
		cpMeta.Flags &^= stageFlagHasTruncate
		cpMeta.TruncateSize = 0
		if expectedSize != nil {
			cpMeta.Flags |= stageFlagHasPendingSize
		}
		if curRev > 0 {
			cpMeta.BaseRevision = curRev
			cpMeta.Flags |= stageFlagHasBaseRev
			strictCAS = true
		}
		cpMeta.OpID = newStageOpID()
		var cpErr error
		currentName, rd, cpErr = w.checkpointWAL(currentName, rd, cpMeta)
		if cpErr != nil {
			return totalBytes, currentName, cpErr
		}
		meta = cpMeta
		batchNum = 0
	}

	if !applied && expectedSize != nil {
		wAttr, werr := inofs.ForwardWriteSegments(stepCtx(stepOpKey("")), w.Inner, targetIno, nil, expectedSize)
		if werr != nil {
			return totalBytes, currentName, wrapRecoveryErr(werr)
		}
		if wAttr.Revision > 0 {
			curRev = wAttr.Revision
		}
	}

	// Step 3: Post-write metadata SetAttr.
	if req, hasMeta := meta.setAttrRequest(); hasMeta {
		if applied || expectedSize != nil {
			// Checkpoint to a 0-segment metadata-only WAL before SetAttr so a
			// failure during metadata commit never re-applies data writes.
			cpMeta := meta
			cpMeta.Flags &^= stageFlagHasTruncate | stageFlagHasPendingSize
			cpMeta.TruncateSize = 0
			if curRev > 0 {
				cpMeta.BaseRevision = curRev
				cpMeta.Flags |= stageFlagHasBaseRev
				strictCAS = true
			}
			cpMeta.OpID = newStageOpID()
			rd.close()
			rd = nil
			cpName, cpErr := w.stage.persistStream(cpMeta, nil, true)
			if cpErr != nil {
				return totalBytes, currentName, cpErr
			}
			w.stage.RemoveFile(currentName)
			currentName = cpName
			meta = cpMeta
		}
		if strictCAS && curRev > 0 {
			req.ExpectedRevision = curRev
		}
		if _, err := w.Inner.SetAttr(stepCtx(stepOpKey("meta")), targetIno, req); err != nil {
			return totalBytes, currentName, wrapRecoveryErr(err)
		}
	}

	return totalBytes, currentName, nil
}
