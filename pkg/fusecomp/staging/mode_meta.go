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
	rollback.ModeOutcomeUnknown = true
	fence, fenceEncodeErr := json.Marshal(&rollback)
	var fenceErr error
	if fenceEncodeErr == nil {
		fenceErr = write(path, fence)
	}
	return &rollback, errors.Join(ErrModeUpdateOutcomeUnknown, err, restoreErr, fenceEncodeErr, fenceErr)
}
