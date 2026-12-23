package inofs

import (
	"context"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"
)

/* In-Memory POSIX Reference Filesystem */

type memNode struct {
	attr     Attr
	parent   uint64
	data     []byte
	target   string
	children map[string]uint64
}

// MemFS is a thread-safe in-memory Filesystem implementing full POSIX
// semantics along with BatchCreator, BatchWriter, BatchReader, and FallocateFS.
type MemFS struct {
	mu      sync.RWMutex
	nextIno uint64
	nodes   map[uint64]*memNode
	hub     *EventHub
}

var (
	_ Filesystem   = (*MemFS)(nil)
	_ BatchCreator = (*MemFS)(nil)
	_ BatchWriter  = (*MemFS)(nil)
	_ BatchReader  = (*MemFS)(nil)
	_ FallocateFS  = (*MemFS)(nil)
	_ EventSource  = (*MemFS)(nil)
)

// NewMemFS initializes an empty in-memory filesystem containing only RootIno.
func NewMemFS() *MemFS {
	now := time.Now()
	root := &memNode{
		attr: Attr{
			Ino:      RootIno,
			Kind:     KindDir,
			Mode:     0o755,
			Nlink:    2,
			Atime:    now,
			Mtime:    now,
			Ctime:    now,
			Revision: 1,
		},
		parent:   RootIno,
		children: make(map[string]uint64),
	}
	return &MemFS{
		nextIno: RootIno + 1,
		nodes:   map[uint64]*memNode{RootIno: root},
		hub:     NewEventHub(),
	}
}

// EventHub returns the filesystem's invalidation bus for test event injection.
func (m *MemFS) EventHub() *EventHub { return m.hub }

// Subscribe delegates to the embedded EventHub.
func (m *MemFS) Subscribe(fn func(CacheEvent)) func() { return m.hub.Subscribe(fn) }

func (m *MemFS) Lookup(_ context.Context, parent uint64, name string) (Attr, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	p, ok := m.nodes[parent]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if p.attr.Kind != KindDir {
		return Attr{}, ErrNotDir
	}
	switch name {
	case ".":
		return p.attr, nil
	case "..":
		if pp, ok := m.nodes[p.parent]; ok {
			return pp.attr, nil
		}
		return p.attr, nil
	}
	if err := ValidateName(name); err != nil {
		return Attr{}, err
	}
	childIno, ok := p.children[name]
	if !ok {
		return Attr{}, ErrNotFound
	}
	child, ok := m.nodes[childIno]
	if !ok {
		return Attr{}, ErrNotFound
	}
	return child.attr, nil
}

func (m *MemFS) GetAttr(_ context.Context, ino uint64) (Attr, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	node, ok := m.nodes[ino]
	if !ok {
		return Attr{}, ErrNotFound
	}
	return node.attr, nil
}

func (m *MemFS) SetAttr(_ context.Context, ino uint64, req SetAttrRequest) (Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[ino]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if req.ExpectedRevision != 0 && node.attr.Revision != req.ExpectedRevision {
		return Attr{}, ErrConflictRevision
	}
	now := time.Now()
	if req.Size != nil {
		if node.attr.Kind == KindDir {
			return Attr{}, ErrIsDir
		}
		if *req.Size < 0 {
			return Attr{}, ErrInvalid
		}
		m.resizeLocked(node, *req.Size)
		node.attr.Mtime = now
		node.attr.Revision++
	}
	if req.Mode != nil {
		mode := *req.Mode & 0o7777
		if req.KillSUIDGID {
			mode &^= 0o6000
		}
		node.attr.Mode = mode
	} else if req.KillSUIDGID {
		node.attr.Mode &^= 0o4000
		if node.attr.Mode&0o0010 != 0 {
			node.attr.Mode &^= 0o2000
		}
	}
	if req.UID != nil {
		node.attr.UID = *req.UID
		node.attr.HasOwner = true
	}
	if req.GID != nil {
		node.attr.GID = *req.GID
		node.attr.HasOwner = true
	}
	if req.Atime != nil {
		node.attr.Atime = *req.Atime
	}
	if req.Mtime != nil {
		node.attr.Mtime = *req.Mtime
	}
	if req.Ctime != nil {
		node.attr.Ctime = *req.Ctime
	} else {
		node.attr.Ctime = now
	}
	return node.attr, nil
}

func (m *MemFS) ReadDir(_ context.Context, ino uint64) ([]DirEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	dir, ok := m.nodes[ino]
	if !ok {
		return nil, ErrNotFound
	}
	if dir.attr.Kind != KindDir {
		return nil, ErrNotDir
	}
	entries := make([]DirEntry, 0, len(dir.children))
	for name, childIno := range dir.children {
		child, exists := m.nodes[childIno]
		if !exists {
			continue
		}
		attrCopy := child.attr
		entries = append(entries, DirEntry{
			Ino:  childIno,
			Name: name,
			Kind: child.attr.Kind,
			Attr: &attrCopy,
		})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries, nil
}

func (m *MemFS) ReadLink(_ context.Context, ino uint64) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	node, ok := m.nodes[ino]
	if !ok {
		return "", ErrNotFound
	}
	if node.attr.Kind != KindSymlink {
		return "", ErrInvalid
	}
	return node.target, nil
}

func (m *MemFS) Create(_ context.Context, parent uint64, name string, mode uint32, flags uint32) (Attr, File, error) {
	if err := ValidateName(name); err != nil {
		return Attr{}, nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	attr, err := m.createRegularLocked(parent, name, mode, flags)
	if err != nil {
		return Attr{}, nil, err
	}
	return attr, NewStatelessFile(m, attr.Ino, flags|uint32(os.O_RDWR)), nil
}

func (m *MemFS) createRegularLocked(parent uint64, name string, mode uint32, flags uint32) (Attr, error) {
	p, ok := m.nodes[parent]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if p.attr.Kind != KindDir {
		return Attr{}, ErrNotDir
	}
	now := time.Now()
	if existingIno, exists := p.children[name]; exists {
		if int(flags)&os.O_EXCL != 0 {
			return Attr{}, ErrExist
		}
		existing := m.nodes[existingIno]
		if existing.attr.Kind == KindDir {
			return Attr{}, ErrIsDir
		}
		if int(flags)&os.O_TRUNC != 0 {
			m.resizeLocked(existing, 0)
			existing.attr.Mtime = now
			existing.attr.Ctime = now
			existing.attr.Revision++
		}
		return existing.attr, nil
	}

	ino := m.nextIno
	m.nextIno++
	node := &memNode{
		attr: Attr{
			Ino:      ino,
			Kind:     KindRegular,
			Mode:     mode & 0o7777,
			Nlink:    1,
			Atime:    now,
			Mtime:    now,
			Ctime:    now,
			Revision: 1,
		},
		parent: parent,
	}
	m.nodes[ino] = node
	p.children[name] = ino
	p.attr.Mtime = now
	p.attr.Ctime = now
	return node.attr, nil
}

func (m *MemFS) Open(_ context.Context, ino uint64, flags uint32) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[ino]
	if !ok {
		return nil, ErrNotFound
	}
	writable := IsWriteFlags(flags)
	if node.attr.Kind == KindDir && writable {
		return nil, ErrIsDir
	}
	if writable && int(flags)&os.O_TRUNC != 0 && node.attr.Kind == KindRegular {
		now := time.Now()
		m.resizeLocked(node, 0)
		node.attr.Mtime = now
		node.attr.Ctime = now
		node.attr.Revision++
	}
	return NewStatelessFile(m, ino, flags), nil
}

func (m *MemFS) Mkdir(_ context.Context, parent uint64, name string, mode uint32) (Attr, error) {
	if err := ValidateName(name); err != nil {
		return Attr{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.mkdirLocked(parent, name, mode)
}

func (m *MemFS) mkdirLocked(parent uint64, name string, mode uint32) (Attr, error) {
	p, ok := m.nodes[parent]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if p.attr.Kind != KindDir {
		return Attr{}, ErrNotDir
	}
	if _, exists := p.children[name]; exists {
		return Attr{}, ErrExist
	}
	now := time.Now()
	ino := m.nextIno
	m.nextIno++
	node := &memNode{
		attr: Attr{
			Ino:      ino,
			Kind:     KindDir,
			Mode:     mode & 0o7777,
			Nlink:    2,
			Atime:    now,
			Mtime:    now,
			Ctime:    now,
			Revision: 1,
		},
		parent:   parent,
		children: make(map[string]uint64),
	}
	m.nodes[ino] = node
	p.children[name] = ino
	p.attr.Nlink++
	p.attr.Mtime = now
	p.attr.Ctime = now
	return node.attr, nil
}

func (m *MemFS) Symlink(_ context.Context, parent uint64, name, target string) (Attr, error) {
	if err := ValidateName(name); err != nil {
		return Attr{}, err
	}
	if target == "" {
		return Attr{}, ErrInvalid
	}
	if len(target) > MaxPathLen {
		return Attr{}, ErrNameTooLong
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.symlinkLocked(parent, name, target)
}

func (m *MemFS) symlinkLocked(parent uint64, name, target string) (Attr, error) {
	p, ok := m.nodes[parent]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if p.attr.Kind != KindDir {
		return Attr{}, ErrNotDir
	}
	if _, exists := p.children[name]; exists {
		return Attr{}, ErrExist
	}
	now := time.Now()
	ino := m.nextIno
	m.nextIno++
	size := int64(len(target))
	node := &memNode{
		attr: Attr{
			Ino:      ino,
			Kind:     KindSymlink,
			Mode:     0o777,
			Size:     size,
			Blocks:   CalcBlocks(size),
			Nlink:    1,
			Atime:    now,
			Mtime:    now,
			Ctime:    now,
			Revision: 1,
		},
		parent: parent,
		target: target,
	}
	m.nodes[ino] = node
	p.children[name] = ino
	p.attr.Mtime = now
	p.attr.Ctime = now
	return node.attr, nil
}

func (m *MemFS) Link(_ context.Context, ino, newParent uint64, newName string) (Attr, error) {
	if err := ValidateName(newName); err != nil {
		return Attr{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	target, ok := m.nodes[ino]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if target.attr.Kind == KindDir {
		return Attr{}, ErrPermission
	}
	p, ok := m.nodes[newParent]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if p.attr.Kind != KindDir {
		return Attr{}, ErrNotDir
	}
	if _, exists := p.children[newName]; exists {
		return Attr{}, ErrExist
	}
	now := time.Now()
	p.children[newName] = ino
	p.attr.Mtime = now
	p.attr.Ctime = now
	target.attr.Nlink++
	target.attr.Ctime = now
	return target.attr, nil
}

func (m *MemFS) Unlink(_ context.Context, parent uint64, name string) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.nodes[parent]
	if !ok {
		return ErrNotFound
	}
	if p.attr.Kind != KindDir {
		return ErrNotDir
	}
	childIno, ok := p.children[name]
	if !ok {
		return ErrNotFound
	}
	child := m.nodes[childIno]
	if child.attr.Kind == KindDir {
		return ErrIsDir
	}
	now := time.Now()
	delete(p.children, name)
	p.attr.Mtime = now
	p.attr.Ctime = now
	if child.attr.Nlink > 0 {
		child.attr.Nlink--
	}
	child.attr.Ctime = now
	if child.attr.Nlink == 0 {
		delete(m.nodes, childIno)
	}
	return nil
}

func (m *MemFS) Rmdir(_ context.Context, parent uint64, name string) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.nodes[parent]
	if !ok {
		return ErrNotFound
	}
	if p.attr.Kind != KindDir {
		return ErrNotDir
	}
	childIno, ok := p.children[name]
	if !ok {
		return ErrNotFound
	}
	if childIno == RootIno {
		return ErrBusy
	}
	child := m.nodes[childIno]
	if child.attr.Kind != KindDir {
		return ErrNotDir
	}
	if len(child.children) > 0 {
		return ErrNotEmpty
	}
	now := time.Now()
	delete(p.children, name)
	if p.attr.Nlink > 2 {
		p.attr.Nlink--
	}
	p.attr.Mtime = now
	p.attr.Ctime = now
	delete(m.nodes, childIno)
	return nil
}

func (m *MemFS) Rename(_ context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if err := ValidateName(oldName); err != nil {
		return err
	}
	if err := ValidateName(newName); err != nil {
		return err
	}
	if flags&^(RenameNoReplace|RenameExchange) != 0 {
		return ErrInvalid
	}
	noreplace := flags&RenameNoReplace != 0
	exchange := flags&RenameExchange != 0
	if noreplace && exchange {
		return ErrInvalid
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	oldDir, ok := m.nodes[oldParent]
	if !ok {
		return ErrNotFound
	}
	if oldDir.attr.Kind != KindDir {
		return ErrNotDir
	}
	newDir, ok := m.nodes[newParent]
	if !ok {
		return ErrNotFound
	}
	if newDir.attr.Kind != KindDir {
		return ErrNotDir
	}
	srcIno, ok := oldDir.children[oldName]
	if !ok {
		return ErrNotFound
	}
	src := m.nodes[srcIno]

	if oldParent == newParent && oldName == newName {
		if noreplace {
			return ErrExist
		}
		return nil
	}

	dstIno, dstExists := newDir.children[newName]
	now := time.Now()

	if exchange {
		if !dstExists {
			return ErrNotFound
		}
		dst := m.nodes[dstIno]
		if srcIno == dstIno {
			return nil
		}
		if src.attr.Kind == KindDir && m.isAncestorLocked(srcIno, newParent) {
			return ErrInvalid
		}
		if dst.attr.Kind == KindDir && m.isAncestorLocked(dstIno, oldParent) {
			return ErrInvalid
		}
		oldDir.children[oldName] = dstIno
		newDir.children[newName] = srcIno
		if oldParent != newParent {
			if src.attr.Kind == KindDir {
				src.parent = newParent
				if oldDir.attr.Nlink > 2 {
					oldDir.attr.Nlink--
				}
				newDir.attr.Nlink++
			}
			if dst.attr.Kind == KindDir {
				dst.parent = oldParent
				if newDir.attr.Nlink > 2 {
					newDir.attr.Nlink--
				}
				oldDir.attr.Nlink++
			}
		}
		oldDir.attr.Mtime = now
		oldDir.attr.Ctime = now
		newDir.attr.Mtime = now
		newDir.attr.Ctime = now
		src.attr.Ctime = now
		dst.attr.Ctime = now
		return nil
	}

	if dstExists {
		if noreplace {
			return ErrExist
		}
		if dstIno == srcIno {
			// POSIX: renaming a hardlink onto another link of the same inode is a no-op.
			return nil
		}
		dst := m.nodes[dstIno]
		if src.attr.Kind == KindDir && dst.attr.Kind != KindDir {
			return ErrNotDir
		}
		if src.attr.Kind != KindDir && dst.attr.Kind == KindDir {
			return ErrIsDir
		}
		if dst.attr.Kind == KindDir && len(dst.children) > 0 {
			return ErrNotEmpty
		}
	}

	if src.attr.Kind == KindDir && m.isAncestorLocked(srcIno, newParent) {
		return ErrInvalid
	}

	if dstExists {
		dst := m.nodes[dstIno]
		if dst.attr.Kind == KindDir {
			if newDir.attr.Nlink > 2 {
				newDir.attr.Nlink--
			}
			delete(m.nodes, dstIno)
		} else {
			if dst.attr.Nlink > 0 {
				dst.attr.Nlink--
			}
			dst.attr.Ctime = now
			if dst.attr.Nlink == 0 {
				delete(m.nodes, dstIno)
			}
		}
	}

	delete(oldDir.children, oldName)
	newDir.children[newName] = srcIno
	if src.attr.Kind == KindDir && oldParent != newParent {
		src.parent = newParent
		if oldDir.attr.Nlink > 2 {
			oldDir.attr.Nlink--
		}
		newDir.attr.Nlink++
	}
	oldDir.attr.Mtime = now
	oldDir.attr.Ctime = now
	newDir.attr.Mtime = now
	newDir.attr.Ctime = now
	src.attr.Ctime = now
	return nil
}

func (m *MemFS) isAncestorLocked(ancestorIno, descIno uint64) bool {
	cur := descIno
	for {
		if cur == ancestorIno {
			return true
		}
		if cur == RootIno {
			return false
		}
		node, ok := m.nodes[cur]
		if !ok || node.parent == cur {
			return false
		}
		cur = node.parent
	}
}

func (m *MemFS) ReadAt(_ context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	node, ok := m.nodes[ino]
	if !ok {
		return 0, ErrNotFound
	}
	if node.attr.Kind == KindDir {
		return 0, ErrIsDir
	}
	if len(dst) == 0 || off >= node.attr.Size {
		return 0, nil
	}
	n := copy(dst, node.data[off:])
	return n, nil
}

func (m *MemFS) WriteAt(_ context.Context, ino uint64, off int64, data []byte) (int, error) {
	if off < 0 {
		return 0, ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[ino]
	if !ok {
		return 0, ErrNotFound
	}
	if node.attr.Kind == KindDir {
		return 0, ErrIsDir
	}
	m.writeLocked(node, off, data)
	now := time.Now()
	node.attr.Mtime = now
	node.attr.Ctime = now
	node.attr.Revision++
	return len(data), nil
}

func (m *MemFS) writeLocked(node *memNode, off int64, data []byte) {
	end := off + int64(len(data))
	if end > int64(len(node.data)) {
		grown := make([]byte, end)
		copy(grown, node.data)
		node.data = grown
	}
	copy(node.data[off:], data)
	if end > node.attr.Size {
		node.attr.Size = end
		node.attr.Blocks = CalcBlocks(end)
	}
}

func (m *MemFS) resizeLocked(node *memNode, newSize int64) {
	if newSize < int64(len(node.data)) {
		node.data = append([]byte(nil), node.data[:newSize]...)
	} else if newSize > int64(len(node.data)) {
		grown := make([]byte, newSize)
		copy(grown, node.data)
		node.data = grown
	}
	node.attr.Size = newSize
	node.attr.Blocks = CalcBlocks(newSize)
}

func (m *MemFS) Fsync(_ context.Context, ino uint64, _ bool) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.nodes[ino]; !ok {
		return ErrNotFound
	}
	return nil
}

func (m *MemFS) FsyncDir(_ context.Context, ino uint64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	node, ok := m.nodes[ino]
	if !ok {
		return ErrNotFound
	}
	if node.attr.Kind != KindDir {
		return ErrNotDir
	}
	return nil
}

func (m *MemFS) Flush(_ context.Context, ino uint64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.nodes[ino]; !ok {
		return ErrNotFound
	}
	return nil
}

func (m *MemFS) StatFS(_ context.Context) (StatFS, error) { return DefaultStatFS(), nil }
func (m *MemFS) Start(context.Context) error              { return nil }
func (m *MemFS) Drain(context.Context) error              { return nil }
func (m *MemFS) Stop(context.Context) error               { return nil }

/* Optional Batch and Fallocate Interfaces */

func (m *MemFS) BatchCreate(_ context.Context, items []BatchCreateItem) ([]BatchCreateResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	results := make([]BatchCreateResult, len(items))
	for i, item := range items {
		if err := ValidateName(item.Name); err != nil {
			results[i] = BatchCreateResult{Err: err}
			continue
		}
		switch item.Kind {
		case KindDir:
			attr, err := m.mkdirLocked(item.ParentIno, item.Name, item.Mode)
			results[i] = BatchCreateResult{Attr: attr, Err: err}
		case KindSymlink:
			if item.Target == "" {
				results[i] = BatchCreateResult{Err: ErrInvalid}
				continue
			}
			if len(item.Target) > MaxPathLen {
				results[i] = BatchCreateResult{Err: ErrNameTooLong}
				continue
			}
			attr, err := m.symlinkLocked(item.ParentIno, item.Name, item.Target)
			results[i] = BatchCreateResult{Attr: attr, Err: err}
		default:
			flags := uint32(os.O_RDWR | os.O_CREATE)
			if item.Exclusive {
				flags |= uint32(os.O_EXCL)
			}
			attr, err := m.createRegularLocked(item.ParentIno, item.Name, item.Mode, flags)
			if err != nil {
				results[i] = BatchCreateResult{Err: err}
				continue
			}
			node := m.nodes[attr.Ino]
			if len(item.Data) > 0 {
				m.writeLocked(node, 0, item.Data)
				node.attr.Revision++
			}
			if item.Mtime != nil {
				node.attr.Mtime = *item.Mtime
			}
			if item.UID != 0 {
				node.attr.UID = item.UID
			}
			if item.GID != 0 {
				node.attr.GID = item.GID
			}
			results[i] = BatchCreateResult{Attr: node.attr}
		}
	}
	return results, nil
}

func (m *MemFS) WriteSegments(_ context.Context, ino uint64, segments []WriteSegment, expectedSize *int64) (Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[ino]
	if !ok {
		return Attr{}, ErrNotFound
	}
	if node.attr.Kind == KindDir {
		return Attr{}, ErrIsDir
	}
	for _, seg := range segments {
		if seg.Offset < 0 {
			return Attr{}, ErrInvalid
		}
		if len(seg.Data) == 0 {
			continue
		}
		m.writeLocked(node, seg.Offset, seg.Data)
	}
	if expectedSize != nil {
		if *expectedSize < 0 {
			return Attr{}, ErrInvalid
		}
		m.resizeLocked(node, *expectedSize)
	}
	now := time.Now()
	node.attr.Mtime = now
	node.attr.Ctime = now
	node.attr.Revision++
	return node.attr, nil
}

func (m *MemFS) BatchRead(_ context.Context, inos []uint64) (map[uint64][]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make(map[uint64][]byte, len(inos))
	for _, ino := range inos {
		node, ok := m.nodes[ino]
		if !ok || node.attr.Kind != KindRegular {
			continue
		}
		buf := make([]byte, len(node.data))
		copy(buf, node.data)
		out[ino] = buf
	}
	return out, nil
}

func (m *MemFS) Fallocate(_ context.Context, ino uint64, off, length int64, mode uint32) error {
	if off < 0 || length < 0 {
		return ErrInvalid
	}
	if mode&^(FallocKeepSize|FallocPunchHole|FallocZeroRange) != 0 {
		return ErrNotSup
	}
	if mode&FallocPunchHole != 0 && mode&FallocZeroRange != 0 {
		return ErrNotSup
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	node, ok := m.nodes[ino]
	if !ok {
		return ErrNotFound
	}
	if node.attr.Kind == KindDir {
		return ErrIsDir
	}
	if length == 0 {
		return nil
	}
	now := time.Now()
	if mode&FallocPunchHole != 0 {
		if mode&FallocKeepSize == 0 {
			return ErrInvalid
		}
		end := min(off+length, node.attr.Size)
		if off < end {
			clear(node.data[off:end])
			node.attr.Mtime = now
			node.attr.Ctime = now
			node.attr.Revision++
		}
		return nil
	}
	end := off + length
	if mode&FallocZeroRange != 0 {
		mutated := false
		zeroEnd := min(end, node.attr.Size)
		if off < zeroEnd {
			clear(node.data[off:zeroEnd])
			mutated = true
		}
		if mode&FallocKeepSize == 0 && end > node.attr.Size {
			m.resizeLocked(node, end)
			mutated = true
		}
		if mutated {
			node.attr.Mtime = now
			node.attr.Ctime = now
			node.attr.Revision++
		}
		return nil
	}
	if mode&FallocKeepSize == 0 && end > node.attr.Size {
		m.resizeLocked(node, end)
		node.attr.Mtime = now
		node.attr.Ctime = now
		node.attr.Revision++
	}
	return nil
}

// ResolveNodeID implements NodeIDResolver using the stable in-memory inode number.
func (m *MemFS) ResolveNodeID(ino uint64) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.nodes[ino]; !ok {
		return "", false
	}
	if ino == RootIno {
		return "root", true
	}
	return strconv.FormatUint(ino, 10), true
}

// InternNodeID implements NodeIDResolver for crash-recovery tests against MemFS.
func (m *MemFS) InternNodeID(_ context.Context, nodeID string) (uint64, error) {
	if nodeID == "root" {
		return RootIno, nil
	}
	ino, err := strconv.ParseUint(nodeID, 10, 64)
	if err != nil {
		return 0, ErrNotFound
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.nodes[ino]; !ok {
		return 0, ErrNotFound
	}
	return ino, nil
}

// ReadDirPage implements DirStreamFS over MemFS's sorted directory entries.
func (m *MemFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (DirPage, error) {
	entries, err := m.ReadDir(ctx, ino)
	if err != nil {
		return DirPage{}, err
	}
	start := 0
	if cursor != "" {
		idx, perr := strconv.Atoi(cursor)
		if perr != nil || idx < 0 {
			return DirPage{}, ErrInvalid
		}
		start = idx
	}
	if start >= len(entries) {
		return DirPage{}, nil
	}
	end := len(entries)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	nextCursor := ""
	if end < len(entries) {
		nextCursor = strconv.Itoa(end)
	}
	page := make([]DirEntry, end-start)
	copy(page, entries[start:end])
	return DirPage{Entries: page, NextCursor: nextCursor}, nil
}

// CopyFileRange implements CopyRangeFS directly on MemFS byte slices.
func (m *MemFS) CopyFileRange(_ context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	src, ok := m.nodes[srcIno]
	if !ok {
		return 0, ErrNotFound
	}
	if src.attr.Kind == KindDir {
		return 0, ErrIsDir
	}
	dst, ok := m.nodes[dstIno]
	if !ok {
		return 0, ErrNotFound
	}
	if dst.attr.Kind == KindDir {
		return 0, ErrIsDir
	}
	if srcOff >= src.attr.Size {
		return 0, nil
	}
	avail := src.attr.Size - srcOff
	if length > avail {
		length = avail
	}
	cp := make([]byte, length)
	copy(cp, src.data[srcOff:srcOff+length])
	end := dstOff + length
	if end > dst.attr.Size {
		m.resizeLocked(dst, end)
	}
	copy(dst.data[dstOff:end], cp)
	now := time.Now()
	dst.attr.Mtime = now
	dst.attr.Ctime = now
	dst.attr.Revision++
	return length, nil
}

// Lseek implements LseekFS for MemFS (treating MemFS payloads as dense [0, size)).
func (m *MemFS) Lseek(_ context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if offset < 0 || (whence != SeekData && whence != SeekHole) {
		return 0, ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	node, ok := m.nodes[ino]
	if !ok {
		return 0, ErrNotFound
	}
	if node.attr.Kind == KindDir {
		return 0, ErrIsDir
	}
	if offset >= node.attr.Size {
		return 0, ErrNXIO
	}
	if whence == SeekData {
		return offset, nil
	}
	return node.attr.Size, nil
}
