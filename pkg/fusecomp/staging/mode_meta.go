package staging

import (
	"encoding/json"
	"errors"
	"fmt"
)

// ErrPendingConflict rejects mutation of a payload retained for conflict recovery.
var ErrPendingConflict = errors.New("pending payload is in terminal conflict")

func pendingTerminalError(meta *WriteBackMeta) error {
	if meta.ModeOutcomeUnknown {
		return errors.Join(ErrPendingConflict, ErrModeUpdateOutcomeUnknown)
	}
	if meta.Kind == PendingConflict {
		return ErrPendingConflict
	}
	return nil
}

// RestagedOverConflict reports whether this in-memory PendingIndex entry is a
// live replacement Put that inherited PendingConflict purely as a crash guard.
func (m *WriteBackMeta) RestagedOverConflict() bool {
	return m != nil && m.restagedOverConflict
}

// IsTerminal reports whether m is fenced as a conflict or unknown mode outcome.
func (m *WriteBackMeta) IsTerminal() bool {
	return m != nil && (m.ModeOutcomeUnknown || m.Kind == PendingConflict)
}

// HasPayload reports whether m is paired with staged payload bytes rather than
// being a metadata-only chmod retry or a shadowless failure witness.
func (m *WriteBackMeta) HasPayload() bool {
	return m != nil && m.Kind != PendingChmod && !m.WitnessOnly
}

// HasLiveMode reports whether m carries an authoritative, non-terminal mode.
func (m *WriteBackMeta) HasLiveMode() bool {
	return m != nil && m.HasMode && !m.WitnessOnly && !m.ModeOutcomeUnknown
}

// PutGen returns the generation allocated when this payload incarnation was
// installed at its current path, falling back to Generation for legacy rows.
func (m *WriteBackMeta) PutGen() uint64 {
	if m == nil {
		return 0
	}
	if m.PutGeneration != 0 {
		return m.PutGeneration
	}
	return m.Generation
}

// OriginPutGen returns the original pre-rename installation generation of this
// payload, falling back to PutGen when never renamed.
func (m *WriteBackMeta) OriginPutGen() uint64 {
	if m == nil {
		return 0
	}
	if m.OriginPutGeneration != 0 {
		return m.OriginPutGeneration
	}
	return m.PutGen()
}

// MatchesPayloadGen reports whether gen matches either this entry's current
// installation generation or its original pre-rename installation generation.
func (m *WriteBackMeta) MatchesPayloadGen(gen uint64) bool {
	return m != nil && gen != 0 && (m.PutGen() == gen || m.OriginPutGen() == gen)
}

// SupersededByQueueGen reports whether a pending-index entry is matched or
// superseded by the caller's exact queue generation or origin generation.
func (m *WriteBackMeta) SupersededByQueueGen(qGen, qOrigin uint64) bool {
	if m == nil {
		return false
	}
	if m.MatchesPayloadGen(qGen) || m.MatchesPayloadGen(qOrigin) {
		return true
	}
	if m.Kind != PendingConflict {
		return false
	}
	if m.SupersedesPendingGen != 0 &&
		((qGen != 0 && m.SupersedesPendingGen == qGen) || (qOrigin != 0 && m.SupersedesPendingGen == qOrigin)) {
		return true
	}
	for _, g := range m.ConflictAncestorGens {
		if g != 0 && (g == qGen || g == qOrigin) {
			return true
		}
	}
	return false
}

func appendUniqueGen(gens []uint64, vals ...uint64) []uint64 {
	for _, v := range vals {
		if v == 0 {
			continue
		}
		dup := false
		for _, g := range gens {
			if g == v {
				dup = true
				break
			}
		}
		if !dup {
			gens = append(gens, v)
		}
	}
	return gens
}

func recordConflictTransferAncestry(dst, src *WriteBackMeta) {
	if dst == nil || src == nil {
		return
	}
	dst.ConflictAncestorGens = appendUniqueGen(dst.ConflictAncestorGens, src.ConflictAncestorGens...)
	dst.ConflictAncestorGens = appendUniqueGen(dst.ConflictAncestorGens, src.OriginPutGen(), src.SupersedesPendingGen, src.PutGen())
}

var errMetaRenameUncertain = errors.New("metadata installed but directory sync failed")

// persistModeMeta restores the previous image if the candidate was installed
// before a directory-sync failure. A failed compensation fences that payload;
// a crash before compensation completes still has an unknown outcome.
func persistModeMeta(path string, previous, updated *WriteBackMeta, write func(string, []byte) error) (*WriteBackMeta, error) {
	raw, err := json.Marshal(updated)
	if err != nil {
		return nil, err
	}
	err = write(path, raw)
	if err == nil {
		return updated, nil
	}
	if !errors.Is(err, errMetaRenameUncertain) {
		return nil, err
	}
	rollback := cloneWriteBackMeta(previous)
	old, encodeErr := json.Marshal(&rollback)
	if encodeErr != nil {
		return nil, errors.Join(err, encodeErr)
	}
	restoreErr := write(path, old)
	if restoreErr == nil {
		return nil, fmt.Errorf("mode metadata sync (compensated): %w", err)
	}
	rollback.Kind = PendingConflict
	rollback.restagedOverConflict = false
	rollback.ModeOutcomeUnknown = true
	fence, fenceEncodeErr := json.Marshal(&rollback)
	var fenceErr error
	if fenceEncodeErr == nil {
		fenceErr = write(path, fence)
	}
	return &rollback, errors.Join(ErrModeUpdateOutcomeUnknown, err, restoreErr, fenceEncodeErr, fenceErr)
}
