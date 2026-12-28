package posix

import (
	"sort"
	"sync"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Session-Local Per-Inode Extended Attributes */

type xattrStore struct {
	mu    sync.RWMutex
	attrs map[uint64]map[string][]byte
}

func newXattrStore() *xattrStore {
	return &xattrStore{
		attrs: make(map[uint64]map[string][]byte),
	}
}

func isPOSIXACLXattr(name string) bool {
	return name == "system.posix_acl_access" || name == "system.posix_acl_default"
}

func (s *xattrStore) Get(ino uint64, name string) ([]byte, error) {
	if name == "" {
		return nil, inofs.ErrInvalid
	}
	if isPOSIXACLXattr(name) {
		return nil, inofs.ErrNotSup
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.attrs[ino]
	if !ok {
		return nil, inofs.ErrNoAttr
	}
	val, exists := m[name]
	if !exists {
		return nil, inofs.ErrNoAttr
	}
	out := make([]byte, len(val))
	copy(out, val)
	return out, nil
}

func (s *xattrStore) Set(ino uint64, name string, value []byte, flags uint32) error {
	if name == "" {
		return inofs.ErrInvalid
	}
	if isPOSIXACLXattr(name) {
		return inofs.ErrNotSup
	}
	if flags&inofs.XattrCreate != 0 && flags&inofs.XattrReplace != 0 {
		return inofs.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.attrs[ino]
	_, exists := m[name]
	if flags&inofs.XattrCreate != 0 && exists {
		return inofs.ErrExist
	}
	if flags&inofs.XattrReplace != 0 && !exists {
		return inofs.ErrNoAttr
	}
	if m == nil {
		m = make(map[string][]byte)
		s.attrs[ino] = m
	}
	cp := make([]byte, len(value))
	copy(cp, value)
	m[name] = cp
	return nil
}

func (s *xattrStore) List(ino uint64) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.attrs[ino]
	if len(m) == 0 {
		return nil
	}
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

func (s *xattrStore) Remove(ino uint64, name string) error {
	if name == "" {
		return inofs.ErrInvalid
	}
	if isPOSIXACLXattr(name) {
		return inofs.ErrNotSup
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.attrs[ino]
	if !ok {
		return inofs.ErrNoAttr
	}
	if _, exists := m[name]; !exists {
		return inofs.ErrNoAttr
	}
	delete(m, name)
	if len(m) == 0 {
		delete(s.attrs, ino)
	}
	return nil
}

func (s *xattrStore) DeleteInode(ino uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.attrs, ino)
}
