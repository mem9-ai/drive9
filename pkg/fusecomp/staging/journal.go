package staging

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

const (
	JournalWrite       JournalOp = iota // Write data to a file
	JournalTruncate                     // Truncate a file
	JournalRename                       // Rename a file
	JournalUnlink                       // Delete a file
	JournalMkdir                        // Create a directory
	JournalRmdir                        // Remove a directory
	JournalFsync                        // Fsync a file (local durability marker)
	JournalCommit                       // Remote commit completed (can be compacted)
	JournalPendingMeta                  // Durable pending-index record (Meta carries the serialized WriteBackMeta)
)

const defaultJournalCompactBytes = 8 << 20

// JournalOp identifies the type of operation recorded in a journal entry.
type JournalOp int

// JournalEntry represents a single operation in the WAL.
type JournalEntry struct {
	Seq       uint64    `json:"seq"`
	Op        JournalOp `json:"op"`
	Inode     uint64    `json:"inode,omitempty"`
	Path      string    `json:"path"`
	NewPath   string    `json:"new_path,omitempty"` // for Rename
	Offset    int64     `json:"offset,omitempty"`   // for Write
	Length    int64     `json:"length,omitempty"`   // for Write
	BaseRev   int64     `json:"base_rev,omitempty"`
	Timestamp int64     `json:"timestamp,omitempty"`
	// ShadowSpill records that the fsync'd data lives in a streaming shadow
	// file, so crash recovery must rebuild the pending entry in spill mode
	// (streamed upload) instead of full-memory ReadAll.
	ShadowSpill bool `json:"shadow_spill,omitempty"`
	// Meta is the serialized WriteBackMeta for JournalPendingMeta frames:
	// the durable pending-index record published through the WAL instead of
	// a per-file atomicWrite (issue #959/#960 follow-up — one group-committed
	// fsync replaces two per-close fsyncs).
	Meta []byte `json:"meta,omitempty"`
}

// Journal is an append-only WAL for crash recovery. Each entry is
// length-prefixed + CRC32 for integrity verification.
//
// Wire format per entry:
//
//	[4 bytes: payload length (little-endian uint32)]
//	[N bytes: JSON payload]
//	[4 bytes: CRC32 of payload (little-endian uint32)]
type Journal struct {
	mu                sync.Mutex
	fd                *os.File
	syncFn            func() error // nil uses the current fd; set only before concurrent use in tests
	seq               atomic.Uint64
	path              string
	appendedBytes     int64
	compactAfterBytes int64
	compactRetryAt    time.Time
	closed            bool

	// syncMu serializes actual fd.Sync calls so concurrent FsyncShared
	// waiters coalesce into one fsync (group commit). doneGen (guarded by
	// mu) is the highest seq known durable; it only advances on success.
	syncMu  sync.Mutex
	doneGen uint64
}

// CurrentSeq reports the highest sequence number this journal has appended.
// A committed fence captures it so recovery can tell the frames the fence
// masks (at or below it) from writes that happened after the landing.
func (j *Journal) CurrentSeq() uint64 {
	if j == nil {
		return 0
	}
	return j.seq.Load()
}

// NewJournal opens or creates a journal WAL file at the given path. The
// sequence counter resumes from the highest Seq already on disk so that
// appends before any Replay never reuse sequence numbers.
func NewJournal(path string) (*Journal, error) {
	fd, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("journal open: %w", err)
	}
	// Sync the parent directory on every open, not only when this call created
	// the file: a previous open may have crashed between O_CREATE and its own
	// directory sync, and compact() renames the WAL (journal.go compact) after
	// which the name is only durable once the directory is synced. Fsyncing
	// frames is pointless while the name that finds them is not durable —
	// recovery reads that as an empty WAL.
	if derr := fsyncDir(filepath.Dir(path)); derr != nil {
		_ = fd.Close()
		return nil, fmt.Errorf("journal dir sync: %w", derr)
	}
	j := &Journal{
		fd:                fd,
		path:              path,
		compactAfterBytes: defaultJournalCompactBytes,
	}
	if data, err := os.ReadFile(path); err == nil {
		j.appendedBytes = int64(len(data))
		var maxSeq uint64
		scanJournalFrames(data, func(entry JournalEntry, _ []byte) {
			if entry.Seq > maxSeq {
				maxSeq = entry.Seq
			}
		})
		j.seq.Store(maxSeq)
	}
	return j, nil
}

// ReplayJournalIntoPending rebuilds pending-index entries from the WAL for
// crash recovery. A path is resurrected only when its latest data entry
// (fsync) is NOT superseded by a later JournalCommit/JournalUnlink marker;
// otherwise every historically committed path would re-upload on each mount,
// and a stale WAL entry could pair with a newer session's shadow file and
// upload torn content under old metadata.
//
// Entries whose .meta survived (already present in the pending index) are
// left untouched by legacy fsync frames. Full pending-meta WAL frames can
// replace an older .meta left by a failed best-effort write-back snapshot.
func ReplayJournalIntoPending(j *Journal, idx *PendingIndex, shadows *ShadowStore) error {
	if j == nil || idx == nil {
		return nil
	}
	// Fences gate the replay below, so an unreadable one is a durability hole:
	// abort rather than replay a path whose landed image we cannot rule out.
	if err := idx.loadCommittedFences(); err != nil {
		return err
	}

	latestData := make(map[string]JournalEntry) // path → latest fsync entry
	latestMeta := make(map[string]JournalEntry) // path → latest pending-meta entry
	latestDone := make(map[string]uint64)       // path → latest commit/unlink seq
	if err := j.Replay(func(e JournalEntry) {
		switch e.Op {
		case JournalCommit, JournalUnlink:
			if e.Seq > latestDone[e.Path] {
				latestDone[e.Path] = e.Seq
			}
		case JournalFsync:
			// Only fsync frames assert "shadow data is durable"; other ops
			// (write/rename/mkdir/...) must not resurrect pending uploads.
			if prev, ok := latestData[e.Path]; !ok || e.Seq > prev.Seq {
				latestData[e.Path] = e
			}
		case JournalPendingMeta:
			if prev, ok := latestMeta[e.Path]; !ok || e.Seq > prev.Seq {
				latestMeta[e.Path] = e
			}
		}
	}); err != nil {
		return err
	}

	// A path can have both frame kinds (close published a meta frame, a later
	// fsync(2) added a data frame, or vice versa); the newest frame wins.
	ressurrect := func(path string, e JournalEntry, fromMeta bool) error {
		if doneSeq, ok := latestDone[path]; ok && doneSeq > e.Seq {
			return nil // committed or unlinked after the last local record
		}
		var meta WriteBackMeta
		if fromMeta {
			if err := json.Unmarshal(e.Meta, &meta); err != nil {
				return fmt.Errorf("journal replay resurrect %s: %w", path, err)
			}
		}
		// A landed-image fence masks exactly the frames it was written after:
		// a pending-meta frame at or below the fenced generation, and a data
		// frame at or below the journal sequence current at fence time. Newer
		// frames are a later write that was acknowledged before the crash, so
		// they must replay — dropping them would lose fsync'd data.
		if fence, ok := idx.CommittedFence(path); ok {
			masked := false
			if fromMeta {
				masked = meta.Generation != 0 && meta.Generation <= fence.Generation
			} else {
				masked = fence.JournalSeq != 0 && e.Seq <= fence.JournalSeq
			}
			if masked {
				return nil
			}
		}
		if current, ok := idx.GetMeta(path); ok {
			// A conflict record is terminal for replay: the image must not be
			// published at all, and no older WAL frame may displace it.
			if current.Kind == PendingConflict || current.ModeOutcomeUnknown {
				return nil
			}
			// .meta and .dat may be an older best-effort snapshot even though
			// a later Flush durably published shadow + full WAL metadata.
			// Legacy fsync frames have no full publication timestamp, so they
			// cannot displace a surviving metadata record on that evidence.
			if !fromMeta || !current.Mtime.Before(meta.Mtime) {
				return nil
			}
		}
		if fromMeta {
			// Issue #964: close staging is un-fsynced, so the WAL meta frame
			// may reach disk while the shadow content did not. Reject a frame
			// with missing or short content rather than uploading torn bytes.
			// The guard must cover non-spill frames too: both
			// kinds upload from the shadow file, and a lazy overwrite of a
			// pre-existing file would otherwise CAS-commit truncated content
			// over a good remote revision.
			if shadows != nil {
				if size, ok := shadows.ContentSize(path); !ok || size < meta.Size {
					shadows.Remove(path)
					// This frame never became the selected publication. Preserve
					// any older .meta/.dat snapshot so migration can recover it
					// with its own original CAS revision.
					if fallback, ok := idx.GetMeta(path); ok {
						// Supersede the rejected frame durably BEFORE migration
						// installs fallback bytes. Otherwise another crash could
						// pair those bytes with this rejected frame's newer base.
						raw, err := json.Marshal(fallback)
						if err != nil {
							return fmt.Errorf("journal recovery fallback %s: %w", path, err)
						}
						if err := j.Append(JournalEntry{Op: JournalPendingMeta, Path: path, Meta: raw}); err != nil {
							return fmt.Errorf("journal recovery fallback %s: %w", path, err)
						}
						if err := j.FsyncShared(); err != nil {
							return fmt.Errorf("journal recovery fallback sync %s: %w", path, err)
						}
					}
					return nil
				}
			}
			if err := idx.publishRecoveredMeta(e.Meta); err != nil {
				return fmt.Errorf("journal replay resurrect %s: %w", path, err)
			}
			return nil
		}
		kind := PendingOverwrite
		if e.BaseRev == 0 {
			kind = PendingNew
		}
		var err error
		if e.ShadowSpill {
			_, err = idx.PutShadowSpill(path, e.Length, kind, e.BaseRev)
		} else {
			_, err = idx.PutWithBaseRev(path, e.Length, kind, e.BaseRev)
		}
		if err != nil {
			return fmt.Errorf("journal replay resurrect %s: %w", path, err)
		}
		return nil
	}
	for path, e := range latestData {
		if m, ok := latestMeta[path]; ok && m.Seq > e.Seq {
			continue // the meta frame is newer and carries full fidelity
		}
		if err := ressurrect(path, e, false); err != nil {
			return err
		}
	}
	for path, e := range latestMeta {
		if d, ok := latestData[path]; ok && d.Seq > e.Seq {
			continue // the fsync frame is newer
		}
		if err := ressurrect(path, e, true); err != nil {
			return err
		}
	}
	return nil
}

// Append writes a journal entry to the WAL. The entry is length-prefixed
// and CRC32-checksummed for integrity.
func (j *Journal) Append(entry JournalEntry) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	// Seq must be assigned under the same lock that orders the writes:
	// recovery and compaction treat higher Seq as "later on disk", so a
	// frame must never be written before another frame with a lower Seq.
	entry.Seq = j.seq.Add(1)

	payload, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("journal marshal: %w", err)
	}

	// Build wire frame: [len:4][payload:N][crc:4]
	frame := make([]byte, 4+len(payload)+4)
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	copy(frame[4:4+len(payload)], payload)
	checksum := crc32.ChecksumIEEE(payload)
	binary.LittleEndian.PutUint32(frame[4+len(payload):], checksum)

	n, err := j.fd.Write(frame)
	j.appendedBytes += int64(n)
	if err != nil {
		return fmt.Errorf("journal write: %w", err)
	}
	return nil
}

// AppendSync appends entry and makes it durable before returning.
//
// Append only hands the frame to the page cache. A marker frame is a fence: it
// is what stops replay from resurrecting the frames it was written after, so a
// caller that drops the local state that fence protects must use AppendSync.
// Crash recovery takes the WAL as written, and an unsynced marker simply is not
// there.
func (j *Journal) AppendSync(entry JournalEntry) error {
	if err := j.Append(entry); err != nil {
		return err
	}
	return j.FsyncShared()
}

// Fsync ensures all journal entries are durable on disk.
func (j *Journal) Fsync() error {
	return j.FsyncShared()
}

// FsyncShared makes every entry appended before the call durable, coalescing
// concurrent waiters into a single fsync: the first caller becomes the sync
// leader and everyone who appended before its snapshot returns with it.
// Callers whose entries were already covered by a successful sync return
// immediately. A failed sync is returned to the leader and to waiters that
// queued behind it; doneGen never advances on failure, so later callers retry.
func (j *Journal) FsyncShared() error {
	j.mu.Lock()
	target := j.seq.Load()
	if j.doneGen >= target {
		j.mu.Unlock()
		return nil
	}
	j.mu.Unlock()

	j.syncMu.Lock()
	defer j.syncMu.Unlock()

	// Another leader may have covered our target while we queued on syncMu.
	j.mu.Lock()
	if j.doneGen >= target {
		j.mu.Unlock()
		return nil
	}
	j.mu.Unlock()

	// Snapshot everything appended so far; the sync covers up to here.
	j.mu.Lock()
	snapshot := j.seq.Load()
	j.mu.Unlock()
	syncFile := j.syncFn
	if syncFile == nil {
		syncFile = j.fd.Sync
	}
	if err := syncFile(); err != nil {
		return err
	}
	j.mu.Lock()
	if snapshot > j.doneGen {
		j.doneGen = snapshot
	}
	j.mu.Unlock()
	return nil
}

// SyncLoop bounds the power-loss exposure of un-fsynced appends (issue #964)
// and performs due compaction outside pending-index publication locks.
// Maintenance failures back off independently of append and fsync results.
func (j *Journal) SyncLoop(ctx context.Context, interval time.Duration) {
	if j == nil || interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = j.FsyncShared()
			if err := j.compact(false); err != nil && ctx.Err() == nil {
				safeLogPrintf("journal background compaction failed: %v", err)
			}
		}
	}
}

// DurableSeq reports the highest journal sequence known to be on stable
// storage (advanced only by successful fsyncs). Exposed for tests and
// diagnostics.
func (j *Journal) DurableSeq() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.doneGen
}

// Replay reads all entries from the journal file and calls fn for each
// valid entry. Corrupt entries (bad CRC or truncated) are skipped, and
// replay continues from the next valid entry boundary.
func (j *Journal) Replay(fn func(JournalEntry)) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	data, err := os.ReadFile(j.path)
	if err != nil {
		return err
	}

	maxSeq := j.seq.Load()
	scanJournalFrames(data, func(entry JournalEntry, _ []byte) {
		fn(entry)
		if entry.Seq > maxSeq {
			maxSeq = entry.Seq
		}
	})
	j.seq.Store(maxSeq)
	return nil
}

// Compact removes completed history and publications superseded by a newer
// complete pending-meta frame. Data recorded after that frame is retained.
func (j *Journal) Compact() error {
	return j.compact(true)
}

// Close closes the journal file.
func (j *Journal) Close() error {
	j.syncMu.Lock()
	defer j.syncMu.Unlock()
	j.mu.Lock()
	defer j.mu.Unlock()
	j.closed = true
	return j.fd.Close()
}

func (j *Journal) compact(force bool) (err error) {
	if !force {
		j.mu.Lock()
		needed := j.compactAfterBytes > 0 && j.appendedBytes >= j.compactAfterBytes && !time.Now().Before(j.compactRetryAt)
		j.mu.Unlock()
		if !needed {
			return nil
		}
	}
	// syncMu before mu matches FsyncShared's order and keeps the fd swap
	// below from racing an in-flight Sync.
	j.syncMu.Lock()
	defer j.syncMu.Unlock()
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.closed {
		return os.ErrClosed
	}
	// Maintenance errors never invalidate an append. Back off so persistent
	// failures do not trigger a full rewrite on every sync-loop tick.
	if !force && (j.appendedBytes < j.compactAfterBytes || time.Now().Before(j.compactRetryAt)) {
		return nil
	}
	defer func() {
		if err != nil {
			j.compactRetryAt = time.Now().Add(30 * time.Second)
		} else {
			j.compactRetryAt = time.Time{}
		}
	}()
	data, err := os.ReadFile(j.path)
	if err != nil {
		return err
	}

	done := make(map[string]uint64)
	latestMeta := make(map[string]uint64)
	latestFsync := make(map[string]uint64)
	scanJournalFrames(data, func(entry JournalEntry, _ []byte) {
		switch entry.Op {
		case JournalCommit, JournalUnlink:
			done[entry.Path] = max(done[entry.Path], entry.Seq)
		case JournalPendingMeta:
			latestMeta[entry.Path] = max(latestMeta[entry.Path], entry.Seq)
		case JournalFsync:
			latestFsync[entry.Path] = max(latestFsync[entry.Path], entry.Seq)
		}
	})
	var kept []byte
	scanJournalFrames(data, func(entry JournalEntry, frame []byte) {
		if entry.Seq <= done[entry.Path] || entry.Seq < latestMeta[entry.Path] || (entry.Op == JournalFsync && entry.Seq < latestFsync[entry.Path]) {
			return
		}
		kept = append(kept, frame...)
	})
	if len(kept) == len(data) {
		j.appendedBytes = 0
		return nil
	}

	// Rewrite journal file.
	tmpPath := j.path + ".compact"
	if err := atomicWrite(tmpPath, kept); err != nil {
		return fmt.Errorf("journal compact write: %w", err)
	}
	// Prepare a usable replacement before touching the live descriptor. A
	// failed open or rename must leave subsequent appends on the old WAL.
	fd, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("journal compact open: %w", err)
	}
	if err := os.Rename(tmpPath, j.path); err != nil {
		_ = fd.Close()
		return fmt.Errorf("journal compact rename: %w", err)
	}
	old := j.fd
	j.fd = fd
	_ = old.Close()

	if err := fsyncDir(filepath.Dir(j.path)); err != nil {
		return fmt.Errorf("journal compact sync directory: %w", err)
	}
	j.appendedBytes = 0
	j.doneGen = j.seq.Load()
	return nil
}

// scanJournalFrames walks the wire format, skipping corrupt or truncated
// frames, and calls fn with each decoded entry and its raw frame bytes.
func scanJournalFrames(data []byte, fn func(entry JournalEntry, frame []byte)) {
	pos := 0
	for pos+8 <= len(data) { // need at least 4 (len) + 4 (crc)
		payloadLen := binary.LittleEndian.Uint32(data[pos : pos+4])
		frameEnd := pos + 4 + int(payloadLen) + 4
		if frameEnd > len(data) {
			break // truncated entry
		}
		payload := data[pos+4 : pos+4+int(payloadLen)]
		storedCRC := binary.LittleEndian.Uint32(data[pos+4+int(payloadLen):])
		if storedCRC != crc32.ChecksumIEEE(payload) {
			// Corrupt entry — skip to next possible entry boundary.
			pos++
			continue
		}
		var entry JournalEntry
		if err := json.Unmarshal(payload, &entry); err != nil {
			pos = frameEnd
			continue
		}
		fn(entry, data[pos:frameEnd])
		pos = frameEnd
	}
}
