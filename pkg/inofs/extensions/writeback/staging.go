package writeback

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Interactive-Mode Local WAL Staging Store */

// stageStore persists dirty inode segments to disk with fsync(2) so
// PolicyWriteBack + SyncInteractive Fsync calls are locally durable without
// waiting on network round-trips.
type stageStore struct {
	dir string
	mu  sync.Mutex
}

func openStageStore(dir string) (*stageStore, error) {
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create staging dir %s: %w", dir, err)
	}
	return &stageStore{dir: dir}, nil
}

func (s *stageStore) filePath(ino uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("stage-%d.wal", ino))
}

// Persist atomically writes and fsyncs the inode's dirty segments and optional
// logical size to local disk.
func (s *stageStore) Persist(ino uint64, segments []inofs.WriteSegment, logicalSize int64, hasTruncate bool, truncateSize int64) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	dst := s.filePath(ino)
	tmp := dst + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("open stage temp %s: %w", tmp, err)
	}

	var hdr [28]byte
	binary.LittleEndian.PutUint64(hdr[0:8], ino)
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(logicalSize))
	if hasTruncate {
		binary.LittleEndian.PutUint32(hdr[16:20], 1)
		binary.LittleEndian.PutUint64(hdr[20:28], uint64(truncateSize))
	}
	if _, err := f.Write(hdr[:]); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write stage header: %w", err)
	}

	var segHdr [12]byte
	for _, seg := range segments {
		binary.LittleEndian.PutUint64(segHdr[0:8], uint64(seg.Offset))
		binary.LittleEndian.PutUint32(segHdr[8:12], uint32(len(seg.Data)))
		if _, err := f.Write(segHdr[:]); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return fmt.Errorf("write stage segment header: %w", err)
		}
		if len(seg.Data) > 0 {
			if _, err := f.Write(seg.Data); err != nil {
				_ = f.Close()
				_ = os.Remove(tmp)
				return fmt.Errorf("write stage segment payload: %w", err)
			}
		}
	}

	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("sync stage file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close stage file: %w", err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("commit stage file: %w", err)
	}
	return nil
}

// Remove deletes the local staging file after remote flush succeeds.
func (s *stageStore) Remove(ino uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = os.Remove(s.filePath(ino))
}

// Exists reports whether a durable local stage file currently exists for ino.
func (s *stageStore) Exists(ino uint64) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := os.Stat(s.filePath(ino))
	return err == nil
}
