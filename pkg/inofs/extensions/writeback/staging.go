package writeback

import (
	"bufio"
	"context"
	"encoding/binary"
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
	// record collides with an existing entry at the same parent/name, refusing
	// to overwrite another writer's file.
	ErrRecoveryConflict = errors.New("writeback: recovery create conflict")

	walMagic       = [8]byte{'D', '9', 'W', 'B', 'W', 'A', 'L', 0}
	errCorruptWAL  = errors.New("writeback: corrupt staging WAL")
	walStreamChunk = 256 * 1024

	walBufWriterPool = sync.Pool{
		New: func() any {
			return bufio.NewWriterSize(io.Discard, walStreamChunk)
		},
	}
)

const (
	walVersion      uint16 = 1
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
}

func (m stageRecordMeta) hasTruncate() bool    { return m.Flags&stageFlagHasTruncate != 0 }
func (m stageRecordMeta) hasPendingSize() bool { return m.Flags&stageFlagHasPendingSize != 0 }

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
	f        *os.File
	br       *bufio.Reader
	meta     stageRecordMeta
	segCount uint32
	segsRead uint32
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
	if ver != walVersion {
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
	meta, err := readStageMeta(br, kind)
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

func (r *walReader) streamBatches(maxBatchBytes int, fn func(segs []inofs.WriteSegment, final bool) error) (int64, error) {
	if maxBatchBytes < 4096 {
		maxBatchBytes = 4096
	}
	maxSegCoalesce := min(maxBatchBytes, walMaxSegBytes)
	var (
		batch      []inofs.WriteSegment
		rented     []pooledBuf
		batchBytes int
		totalBytes int64
		segHdr     [12]byte
	)
	defer func() {
		releasePooledBufs(rented)
	}()

	flushBatch := func(final bool) error {
		err := fn(batch, final)
		releasePooledBufs(rented)
		rented = rented[:0]
		batch = batch[:0]
		batchBytes = 0
		return err
	}

	for r.segsRead < r.segCount {
		if _, err := io.ReadFull(r.br, segHdr[:]); err != nil {
			return totalBytes, fmt.Errorf("%w: segment header: %v", errCorruptWAL, err)
		}
		off := int64(binary.LittleEndian.Uint64(segHdr[0:8]))
		segLen := int(binary.LittleEndian.Uint32(segHdr[8:12]))
		if off < 0 || segLen < 0 || segLen > walMaxSegBytes {
			return totalBytes, fmt.Errorf("%w: invalid segment off=%d len=%d", errCorruptWAL, off, segLen)
		}

		if batchBytes > 0 && batchBytes+segLen > maxBatchBytes {
			if err := flushBatch(false); err != nil {
				return totalBytes, err
			}
		}

		if n := len(batch); n > 0 && batch[n-1].Offset+int64(len(batch[n-1].Data)) == off &&
			len(batch[n-1].Data)+segLen <= maxSegCoalesce {
			last := &batch[n-1]
			oldLen := len(last.Data)
			needLen := oldLen + segLen
			if needLen <= cap(last.Data) {
				dst := last.Data[:needLen]
				if segLen > 0 {
					if _, err := io.ReadFull(r.br, dst[oldLen:needLen]); err != nil {
						return totalBytes, fmt.Errorf("%w: segment payload: %v", errCorruptWAL, err)
					}
				}
				last.Data = dst
			} else {
				pb, dst := ioBufPool.get(needLen)
				rented = append(rented, pb)
				copy(dst[:oldLen], last.Data)
				if segLen > 0 {
					if _, err := io.ReadFull(r.br, dst[oldLen:needLen]); err != nil {
						return totalBytes, fmt.Errorf("%w: segment payload: %v", errCorruptWAL, err)
					}
				}
				last.Data = dst[:needLen]
			}
		} else {
			pb, data := ioBufPool.get(segLen)
			rented = append(rented, pb)
			if segLen > 0 {
				if _, err := io.ReadFull(r.br, data); err != nil {
					return totalBytes, fmt.Errorf("%w: segment payload: %v", errCorruptWAL, err)
				}
			}
			batch = append(batch, inofs.WriteSegment{Offset: off, Data: data})
		}

		r.segsRead++
		totalBytes += int64(segLen)
		batchBytes += segLen
	}

	// Ensure no trailing unparsed bytes remain after the last declared segment.
	var extra [1]byte
	if n, err := r.br.Read(extra[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return totalBytes, fmt.Errorf("%w: trailing bytes after segments", errCorruptWAL)
	}

	if len(batch) > 0 {
		if err := flushBatch(true); err != nil {
			return totalBytes, err
		}
	}
	return totalBytes, nil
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
		_, err := w.Write(fixed[:])
		return err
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
		_, err := w.Write(fixed[:])
		return err
	default:
		return fmt.Errorf("unknown stage record kind %d", m.Kind)
	}
}

func readStageMeta(r io.Reader, kind uint8) (stageRecordMeta, error) {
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
		return m, nil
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
		return m, nil
	default:
		return m, fmt.Errorf("unknown stage record kind %d", kind)
	}
}

/* WritebackFS WAL Crash Recovery */

// Recover replays any pending crash-recovery WAL files from <CacheDir>/staging/
// onto Inner. Stale .tmp files are deleted, corrupted/truncated WAL files are
// quarantined without aborting startup, stale WALs for deleted remote nodes are
// pruned, and transient backend errors leave the corresponding .wal intact on
// disk so no committed user data is ever silently dropped.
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

		nBytes, replayErr := w.replayWALRecord(ctx, resolver, rd)
		rd.close()

		if replayErr != nil {
			if errors.Is(replayErr, errCorruptWAL) {
				w.cfg.Logger.Warn("quarantining corrupt writeback WAL payload",
					zap.String("file", name),
					zap.Error(replayErr),
				)
				w.stage.quarantine(name)
				stats.CorruptFiles++
				continue
			}
			if errors.Is(replayErr, inofs.ErrNotFound) {
				w.cfg.Logger.Warn("removing stale writeback WAL for deleted remote node",
					zap.String("file", name),
					zap.Uint8("kind", rd.meta.Kind),
				)
				w.stage.RemoveFile(name)
				stats.StaleRemoved++
				continue
			}
			// Transient error: keep .wal intact on disk so data is never lost.
			w.cfg.Logger.Warn("writeback WAL recovery deferred after backend error",
				zap.String("file", name),
				zap.Error(replayErr),
			)
			stats.FailedFiles++
			if firstErr == nil {
				firstErr = replayErr
			}
			continue
		}

		// Remove WAL ONLY after remote commit has fully succeeded.
		w.stage.RemoveFile(name)
		stats.RecoveredBytes += nBytes
		if rd.meta.Kind == stageKindCreate {
			stats.RecoveredCreates++
		} else {
			stats.RecoveredNodes++
		}
	}

	stats.LastError = firstErr
	w.setRecoverStats(stats)
	return firstErr
}

func (w *WritebackFS) replayWALRecord(
	ctx context.Context,
	resolver inofs.NodeIDResolver,
	rd *walReader,
) (int64, error) {
	meta := rd.meta
	var targetIno uint64

	switch meta.Kind {
	case stageKindCreate:
		parentIno, err := resolver.InternNodeID(ctx, meta.ParentNodeID)
		if err != nil {
			return 0, err
		}
		flags := uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL)
		attr, f, err := w.Inner.Create(ctx, parentIno, meta.Name, meta.Mode, flags)
		if err != nil {
			if errors.Is(err, inofs.ErrExist) {
				return 0, fmt.Errorf("%w: %w", ErrRecoveryConflict, inofs.ErrExist)
			}
			return 0, err
		}
		if f != nil {
			_ = f.Release(ctx)
		}
		targetIno = attr.Ino

		var expectedSize *int64
		if meta.LogicalSize > 0 || rd.segCount > 0 {
			sz := meta.LogicalSize
			expectedSize = &sz
		}
		applied := false
		nBytes, err := rd.streamBatches(w.flushBatchLimit(), func(segs []inofs.WriteSegment, final bool) error {
			applied = true
			var exp *int64
			if final {
				exp = expectedSize
			}
			_, werr := inofs.ForwardWriteSegments(ctx, w.Inner, targetIno, segs, exp)
			return werr
		})
		if err != nil {
			return nBytes, err
		}
		if !applied && expectedSize != nil {
			if _, err := inofs.ForwardWriteSegments(ctx, w.Inner, targetIno, nil, expectedSize); err != nil {
				return nBytes, err
			}
		}
		if req, hasMeta := meta.setAttrRequest(); hasMeta {
			if _, err := w.Inner.SetAttr(ctx, targetIno, req); err != nil {
				return nBytes, err
			}
		}
		return nBytes, nil

	case stageKindNode:
		ino, err := resolver.InternNodeID(ctx, meta.NodeID)
		if err != nil {
			return 0, err
		}
		targetIno = ino

		// If the file was truncated below its final logical size before writing past
		// the truncate floor, zero the hole by truncating down to TruncateSize first.
		if meta.hasTruncate() && meta.TruncateSize < meta.LogicalSize {
			floor := meta.TruncateSize
			if _, err := w.Inner.SetAttr(ctx, targetIno, inofs.SetAttrRequest{Size: &floor}); err != nil {
				return 0, err
			}
		}

		var expectedSize *int64
		if meta.hasTruncate() || meta.hasPendingSize() {
			sz := meta.LogicalSize
			expectedSize = &sz
		}
		applied := false
		nBytes, err := rd.streamBatches(w.flushBatchLimit(), func(segs []inofs.WriteSegment, final bool) error {
			applied = true
			var exp *int64
			if final {
				exp = expectedSize
			}
			_, werr := inofs.ForwardWriteSegments(ctx, w.Inner, targetIno, segs, exp)
			return werr
		})
		if err != nil {
			return nBytes, err
		}
		if !applied && expectedSize != nil {
			if _, err := inofs.ForwardWriteSegments(ctx, w.Inner, targetIno, nil, expectedSize); err != nil {
				return nBytes, err
			}
		}
		if req, hasMeta := meta.setAttrRequest(); hasMeta {
			if _, err := w.Inner.SetAttr(ctx, targetIno, req); err != nil {
				return nBytes, err
			}
		}
		return nBytes, nil

	default:
		return 0, fmt.Errorf("%w: unsupported kind %d", errCorruptWAL, meta.Kind)
	}
}
