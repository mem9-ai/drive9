package posix

import (
	"sort"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Mount-Local Special Files (FIFOs, Sockets, Devices) */

// SpecialInoBase and SpecialInoEnd mirror the central POSIX special inode
// partition [inofs.SpecialInoBase, inofs.SpecialInoEnd).
const (
	SpecialInoBase uint64 = inofs.SpecialInoBase
	SpecialInoEnd  uint64 = inofs.SpecialInoEnd
)

// IsSpecialIno reports whether ino belongs to a mount-local special node.
func IsSpecialIno(ino uint64) bool {
	return inofs.IsSpecialIno(ino)
}

func isSpecialKind(k inofs.NodeKind) bool {
	switch k {
	case inofs.KindFifo, inofs.KindSocket, inofs.KindCharDevice, inofs.KindBlockDevice:
		return true
	default:
		return false
	}
}

type specialKey struct {
	parent uint64
	name   string
}

type specialTable struct {
	mu      sync.RWMutex
	nextIno uint64
	byIno   map[uint64]*inofs.Attr
	dentry  map[specialKey]uint64
}

func newSpecialTable() *specialTable {
	return &specialTable{
		nextIno: inofs.SpecialInoBase,
		byIno:   make(map[uint64]*inofs.Attr),
		dentry:  make(map[specialKey]uint64),
	}
}

func (s *specialTable) hasAny() bool {
	s.mu.RLock()
	n := len(s.byIno)
	s.mu.RUnlock()
	return n > 0
}

func (s *specialTable) contains(parent uint64, name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.dentry[specialKey{parent: parent, name: name}]
	return ok
}

func (s *specialTable) insert(parent uint64, name string, kind inofs.NodeKind, mode, uid, gid, rdev uint32) (inofs.Attr, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := specialKey{parent: parent, name: name}
	if _, exists := s.dentry[k]; exists {
		return inofs.Attr{}, inofs.ErrExist
	}
	if s.nextIno >= inofs.SpecialInoEnd {
		return inofs.Attr{}, inofs.ErrNoSpace
	}
	now := time.Now()
	ino := s.nextIno
	s.nextIno++
	attr := &inofs.Attr{
		Ino:      ino,
		Kind:     kind,
		Mode:     mode & 0o7777,
		Nlink:    1,
		UID:      uid,
		GID:      gid,
		HasOwner: true,
		Rdev:     rdev,
		Atime:    now,
		Mtime:    now,
		Ctime:    now,
		Revision: 1,
	}
	s.byIno[ino] = attr
	s.dentry[k] = ino
	return *attr, nil
}

func (s *specialTable) lookup(parent uint64, name string) (inofs.Attr, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ino, ok := s.dentry[specialKey{parent: parent, name: name}]
	if !ok {
		return inofs.Attr{}, false
	}
	a, ok := s.byIno[ino]
	if !ok {
		return inofs.Attr{}, false
	}
	return *a, true
}

func (s *specialTable) getattr(ino uint64) (inofs.Attr, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a, ok := s.byIno[ino]
	if !ok {
		return inofs.Attr{}, false
	}
	return *a, true
}

func (s *specialTable) setattr(ino uint64, req inofs.SetAttrRequest) (inofs.Attr, bool, error) {
	if req.Size != nil {
		return inofs.Attr{}, true, inofs.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.byIno[ino]
	if !ok {
		return inofs.Attr{}, false, nil
	}
	now := time.Now()
	if req.Mode != nil {
		m := *req.Mode & 0o7777
		if req.KillSUIDGID {
			m &^= 0o6000
		}
		a.Mode = m
	} else if req.KillSUIDGID {
		a.Mode &^= 0o4000
		if a.Mode&0o0010 != 0 {
			a.Mode &^= 0o2000
		}
	}
	if req.UID != nil {
		a.UID = *req.UID
		a.HasOwner = true
	}
	if req.GID != nil {
		a.GID = *req.GID
		a.HasOwner = true
	}
	if req.Atime != nil {
		a.Atime = *req.Atime
	}
	if req.Mtime != nil {
		a.Mtime = *req.Mtime
	}
	if req.Ctime != nil {
		a.Ctime = *req.Ctime
	} else {
		a.Ctime = now
	}
	return *a, true, nil
}

func (s *specialTable) listDir(dirIno uint64) []inofs.DirEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []inofs.DirEntry
	for k, ino := range s.dentry {
		if k.parent != dirIno {
			continue
		}
		a, ok := s.byIno[ino]
		if !ok {
			continue
		}
		cp := *a
		out = append(out, inofs.DirEntry{
			Ino:  ino,
			Name: k.name,
			Kind: a.Kind,
			Attr: &cp,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *specialTable) link(ino, newParent uint64, newName string) (inofs.Attr, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.byIno[ino]
	if !ok {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	k := specialKey{parent: newParent, name: newName}
	if _, exists := s.dentry[k]; exists {
		return inofs.Attr{}, inofs.ErrExist
	}
	s.dentry[k] = ino
	a.Nlink++
	a.Ctime = time.Now()
	return *a, nil
}

func (s *specialTable) unlink(parent uint64, name string) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := specialKey{parent: parent, name: name}
	ino, ok := s.dentry[k]
	if !ok {
		return 0, false
	}
	delete(s.dentry, k)
	if a, exists := s.byIno[ino]; exists {
		if a.Nlink > 0 {
			a.Nlink--
		}
		a.Ctime = time.Now()
		if a.Nlink == 0 {
			delete(s.byIno, ino)
		}
	}
	return ino, true
}

func (s *specialTable) rename(oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	oldKey := specialKey{parent: oldParent, name: oldName}
	newKey := specialKey{parent: newParent, name: newName}
	srcIno, ok := s.dentry[oldKey]
	if !ok {
		return 0, inofs.ErrNotFound
	}
	dstIno, dstExists := s.dentry[newKey]

	if flags&inofs.RenameExchange != 0 {
		if !dstExists {
			return 0, inofs.ErrNotFound
		}
		s.dentry[oldKey] = dstIno
		s.dentry[newKey] = srcIno
		now := time.Now()
		if a := s.byIno[srcIno]; a != nil {
			a.Ctime = now
		}
		if a := s.byIno[dstIno]; a != nil {
			a.Ctime = now
		}
		return 0, nil
	}

	if oldKey == newKey {
		if flags&inofs.RenameNoReplace != 0 {
			return 0, inofs.ErrExist
		}
		return 0, nil
	}
	if dstExists && flags&inofs.RenameNoReplace != 0 {
		return 0, inofs.ErrExist
	}

	now := time.Now()
	var replaced uint64
	if dstExists && dstIno != srcIno {
		replaced = dstIno
		if a := s.byIno[dstIno]; a != nil {
			if a.Nlink > 0 {
				a.Nlink--
			}
			a.Ctime = now
			if a.Nlink == 0 {
				delete(s.byIno, dstIno)
			}
		}
	}
	delete(s.dentry, oldKey)
	s.dentry[newKey] = srcIno
	if a := s.byIno[srcIno]; a != nil {
		a.Ctime = now
	}
	return replaced, nil
}
