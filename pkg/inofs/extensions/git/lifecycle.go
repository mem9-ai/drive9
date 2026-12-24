package git

import (
	"context"
	"errors"
)

var errGitRuntimeStopped = errors.New("git: runtime is stopped")

type gitBackgroundTask struct {
	cancel context.CancelFunc
}

type gitStopAttempt struct {
	done chan struct{}
	err  error
}

/* View Switch and Re-exec Refusal Gates */

// ReexecRefusal reports that the git workspace extension refuses live process
// re-exec outright because its in-memory workspace state and virtual inode
// table cannot survive a handoff.
func (g *FS) ReexecRefusal() (string, int) {
	return "git_workspace", 1
}

// ViewSwitchRefusal allows a view switch when no workspace file handles are
// open; Stop joins all background tasks and flushes checkpoints before
// replacement.
func (g *FS) ViewSwitchRefusal() (string, int) {
	if g == nil {
		return "", 0
	}
	n := 0
	g.openHandles.Range(func(_, _ any) bool {
		n++
		return true
	})
	if n > 0 {
		return "git workspace has open handles", n
	}
	return "", 0
}

/* Task Admission and Stop Barrier */

// runBackground launches a background task bounded by Stop. Returns false once
// Stop has closed admission.
func (g *FS) runBackground(run func(context.Context)) bool {
	g.backgroundMu.Lock()
	defer g.backgroundMu.Unlock()
	if g.stopping {
		return false
	}
	ctx, cancel := context.WithCancel(context.Background())
	task := &gitBackgroundTask{cancel: cancel}
	if g.background == nil {
		g.background = make(map[*gitBackgroundTask]struct{})
	}
	g.background[task] = struct{}{}
	g.backgroundWG.Add(1)
	go func() {
		defer g.backgroundWG.Done()
		defer func() {
			cancel()
			g.backgroundMu.Lock()
			delete(g.background, task)
			g.backgroundMu.Unlock()
		}()
		run(ctx)
	}()
	return true
}

// runForeground runs synchronous workspace work (such as an on-demand .git
// restore or git subprocess) under the same Stop barrier as background tasks.
func (g *FS) runForeground(ctx context.Context, run func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	g.backgroundMu.Lock()
	if g.stopping {
		g.backgroundMu.Unlock()
		return errGitRuntimeStopped
	}
	runCtx, cancel := context.WithCancel(ctx)
	task := &gitBackgroundTask{cancel: cancel}
	if g.background == nil {
		g.background = make(map[*gitBackgroundTask]struct{})
	}
	g.background[task] = struct{}{}
	g.backgroundWG.Add(1)
	g.backgroundMu.Unlock()

	defer g.backgroundWG.Done()
	defer func() {
		cancel()
		g.backgroundMu.Lock()
		delete(g.background, task)
		g.backgroundMu.Unlock()
	}()
	return run(runCtx)
}

// Stop closes task admission, cancels and joins discovery/restore tasks,
// flushes pending overlay commits and .git checkpoints, unsubscribes from
// events, and always stops Inner. A caller timeout cancels the bounded flush
// context so cleanup goroutines cannot leak, and a subsequent Stop retries any
// failed final upload.
func (g *FS) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	g.unsubMu.Lock()
	unsub := g.unsub
	g.unsub = nil
	g.unsubMu.Unlock()
	if unsub != nil {
		unsub()
	}
	g.releaseAllGitLocks()

	g.backgroundMu.Lock()
	if !g.stopping {
		g.stopping = true
		for task := range g.background {
			task.cancel()
		}
	}
	attempt := g.stopAttempt
	if attempt == nil {
		var (
			stopCtx    context.Context
			stopCancel context.CancelFunc
		)
		if _, hasDeadline := ctx.Deadline(); hasDeadline {
			stopCtx, stopCancel = context.WithCancel(ctx)
		} else {
			stopCtx, stopCancel = context.WithTimeout(ctx, defaultCheckpointTimeout)
		}
		attempt = &gitStopAttempt{done: make(chan struct{})}
		g.stopAttempt = attempt
		go func() {
			defer stopCancel()
			g.closeBatchReaders()
			g.backgroundWG.Wait()
			var errs []error
			if err := g.flushOpenHandles(stopCtx); err != nil {
				errs = append(errs, err)
			}
			if err := g.drainPendingCommits(stopCtx); err != nil {
				errs = append(errs, err)
			}
			if g.checkpoints != nil && stopCtx.Err() == nil {
				g.checkpoints.FlushAll()
			}
			if err := g.checkpointAllGitWorkspaces(stopCtx); err != nil {
				errs = append(errs, err)
			}
			attempt.err = errors.Join(errs...)
			g.backgroundMu.Lock()
			if attempt.err != nil {
				g.stopAttempt = nil
			}
			close(attempt.done)
			g.backgroundMu.Unlock()
		}()
	}
	g.backgroundMu.Unlock()

	var stopErr error
	select {
	case <-attempt.done:
		stopErr = attempt.err
	case <-ctx.Done():
		stopErr = ctx.Err()
	}
	innerErr := g.BaseFS.Stop(ctx)
	return errors.Join(stopErr, innerErr)
}
