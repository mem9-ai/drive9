package published

import "sync/atomic"

// ReadOnlyState is the mount-lifetime shared read-only state. Initial is
// fixed by startup policy; Latched is monotonic for the life of a mount.
type ReadOnlyState struct {
	initial atomic.Bool
	latched atomic.Bool
}

// NewReadOnlyState creates a state with the given startup initial value.
func NewReadOnlyState(initial bool) *ReadOnlyState {
	s := &ReadOnlyState{}
	s.initial.Store(initial)
	return s
}

// Initial reports the startup read-only policy.
func (s *ReadOnlyState) Initial() bool {
	return s != nil && s.initial.Load()
}

// Latched reports whether the mount has permanently entered read-only mode.
func (s *ReadOnlyState) Latched() bool {
	return s != nil && s.latched.Load()
}

// Active reports the effective read-only state for runtime operations.
func (s *ReadOnlyState) Active() bool {
	return s.Initial() || s.Latched()
}

// SetInitial updates the startup policy before the mount serves requests.
func (s *ReadOnlyState) SetInitial(v bool) {
	if s != nil {
		s.initial.Store(v)
	}
}

// Latch permanently marks this mount read-only until remount.
func (s *ReadOnlyState) Latch() {
	if s != nil {
		s.latched.Store(true)
	}
}
