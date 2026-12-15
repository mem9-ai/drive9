package fuse

import (
	"context"
	"errors"
	"sync"
)

var (
	errViewAdmissionPaused = errors.New("mount view admission paused")
	errViewPauseLost       = errors.New("mount view pause no longer owned")
	errViewCallbacksActive = errors.New("mount callbacks still active")
)

// A directory listing observes its children. A namespace mutation can
// move a whole subtree. Merely traversing an unchanged parent does neither.
type viewPath struct {
	path              string
	listing, mutation bool
}

// viewAdmission counts complete foreground operations, including their local
// cache/handle updates. It does not replace draining background upload queues
// or protecting old handles. Its zero value admits requests.
type viewAdmission struct {
	mu       sync.Mutex
	active   int
	paused   *viewPause
	byPath   map[viewPath]int
	creating map[chan struct{}]string // CREATE past the child lock, through handle publication
}

// enter returns a paused error rather than waiting for resumption: a caller
// must not occupy a FUSE worker waiting for kernel notifications to complete.
// The adapter must handle cleanup callbacks separately rather than discard a
// release/forget notification when ordinary admission is closed.
func (g *viewAdmission) enter(paths ...viewPath) (func(), error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused != nil && g.paused.matches(paths) {
		return nil, errViewAdmissionPaused
	}
	return g.trackLocked(paths), nil
}

// beginCreate runs after taking the child name lock. RENAME registers both
// names before waiting, so a later CREATE cannot slip into the moving tree.
func (g *viewAdmission) beginCreate(child string) func() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for dir := parentDir(child); dir != "/"; dir = parentDir(dir) {
		if g.byPath[viewPath{path: dir, mutation: true}] != 0 {
			return nil
		}
	}
	if g.creating == nil {
		g.creating = make(map[chan struct{}]string)
	}
	done := make(chan struct{})
	g.creating[done] = child
	return func() {
		g.mu.Lock()
		delete(g.creating, done)
		close(done)
		g.mu.Unlock()
	}
}

// Wait outside the admission and name locks. Unrelated names can share a
// hash stripe, but only an actual ancestor move depends on these handles.
func (g *viewAdmission) waitForCreates(cancel <-chan struct{}, from, to string) bool {
	g.mu.Lock()
	var pending []chan struct{}
	for done, child := range g.creating {
		if bindingContains(from, child) || bindingContains(to, child) {
			pending = append(pending, done)
		}
	}
	g.mu.Unlock()
	for _, done := range pending {
		select {
		case <-done:
		case <-cancel:
			return false
		}
	}
	return true
}

// enterCleanup admits mandatory release/forget notifications even while ordinary
// I/O is paused. A reaped inode with an explicit empty path counts only
// toward whole-view quiescence. No arguments means mount-wide lifecycle.
func (g *viewAdmission) enterCleanup(paths ...viewPath) func() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(paths) == 0 {
		paths = []viewPath{{path: "/", mutation: true}} // mount-wide lifecycle
	}
	return g.trackLocked(paths)
}

func (g *viewAdmission) trackLocked(paths []viewPath) func() {
	if p := g.paused; p != nil && p.matches(paths) && !p.busyLocked() {
		p.idle = make(chan struct{})
	}
	g.active++
	for _, key := range paths {
		if key.path == "" {
			continue
		}
		if g.byPath == nil {
			g.byPath = make(map[viewPath]int)
		}
		g.byPath[key]++
	}
	return sync.OnceFunc(func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.active--
		for _, key := range paths {
			if key.path == "" {
				continue
			}
			if g.byPath[key]--; g.byPath[key] == 0 {
				delete(g.byPath, key)
			}
		}
		if p := g.paused; p != nil && p.matches(paths) && !p.busyLocked() {
			close(p.idle)
			close(p.progress)
			p.progress = make(chan struct{})
		}
	})
}

func (p *viewPause) matches(paths []viewPath) bool {
	if p.root == "" {
		return true
	}
	for _, op := range paths {
		path := op.path
		if path == "" {
			continue
		}
		if bindingContains(p.root, path) || op.listing && path == parentDir(p.top) ||
			bindingContains(path, p.root) && (op.mutation || bindingContains(p.top, path)) {
			return true
		}
	}
	return false
}

func (p *viewPause) busyLocked() bool {
	if p.root == "" {
		return p.gate.active != 0
	}
	for path := range p.gate.byPath {
		if p.matches([]viewPath{path}) {
			return true
		}
	}
	return false
}

// pause closes admission before observing outstanding operations. The returned
// ownership token is required to reopen it. A timeout does not reopen it: the
// switch owner must choose between pre-decision abort and post-decision recovery.
func (g *viewAdmission) pause() (*viewPause, error) {
	return g.pausePath("", "")
}

func (g *viewAdmission) pausePath(root, top string) (*viewPause, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused != nil {
		return nil, errViewAdmissionPaused
	}
	p := &viewPause{gate: g, root: root, top: top, idle: make(chan struct{}), progress: make(chan struct{}), released: make(chan struct{})}
	g.paused = p
	if !p.busyLocked() {
		close(p.idle)
	}
	return p, nil
}

type viewPause struct {
	top      string
	root     string
	gate     *viewAdmission
	idle     chan struct{}
	progress chan struct{} // complete callbacks while paused, including queued cleanup
	released chan struct{}
}

func (p *viewPause) wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.gate.mu.Lock()
		if p.gate.paused != p {
			p.gate.mu.Unlock()
			return errViewPauseLost
		}
		if !p.busyLocked() {
			p.gate.mu.Unlock()
			return nil
		}
		idle := p.idle
		p.gate.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.released:
			return errViewPauseLost
		case <-idle:
		}
	}
}

// waitForCleanup waits for a condition checked at idle, including cleanup
// callbacks which have not entered yet. Unlike wait, an initially idle gate
// does not satisfy the wait by itself. ready runs under the admission lock and
// must not enter the gate or issue kernel notifications. The caller bounds the
// wait; expiry never means the condition became true.
func (p *viewPause) waitForCleanup(ctx context.Context, ready func() bool) error {
	for {
		p.gate.mu.Lock()
		if p.gate.paused != p {
			p.gate.mu.Unlock()
			return errViewPauseLost
		}
		if err := ctx.Err(); err != nil {
			p.gate.mu.Unlock()
			return err
		}
		if !p.busyLocked() && ready() {
			p.gate.mu.Unlock()
			return nil
		}
		progress := p.progress
		p.gate.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.released:
			return errViewPauseLost
		case <-progress:
		}
	}
}

// atIdle rechecks quiescence and prevents cleanup admission throughout a short
// binding-decision section. Waiting for idle alone is insufficient: a Release
// may start immediately afterwards and publish a final write. fn must not wait
// for callbacks, issue kernel notifications, or reenter the admission gate.
// Cache invalidation and other work which needs cleanup progress happen outside
// this section, with ordinary I/O still paused.
func (p *viewPause) atIdle(ctx context.Context, fn func() error) error {
	p.gate.mu.Lock()
	defer p.gate.mu.Unlock()
	if p.gate.paused != p {
		return errViewPauseLost
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.busyLocked() {
		return errViewCallbacksActive
	}
	return fn()
}

// resume cannot reopen a successor's pause. The caller may use it only before
// a binding decision or after the decided target is fully installed.
func (p *viewPause) resume() error {
	p.gate.mu.Lock()
	defer p.gate.mu.Unlock()
	if p.gate.paused != p {
		return errViewPauseLost
	}
	p.gate.paused = nil
	close(p.released)
	return nil
}

// resumeAtIdle completes a local durable decision and reopens admission in one
// idle section. complete may sync the local journal, but must not notify the
// kernel, wait for callbacks or reenter the gate. A failure keeps admission closed.
// The context check in atIdle is the cancellation cutoff: after complete starts,
// its durable success wins over cancellation and admission is reopened.
func (p *viewPause) resumeAtIdle(ctx context.Context, complete func() error) error {
	return p.atIdle(ctx, func() error {
		if err := complete(); err != nil {
			return err
		}
		p.gate.paused = nil
		close(p.released)
		return nil
	})
}
