package writeback

import (
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Exclusive-Mode Temporary Inodes and Dirty Metadata Overlay */

// TempInoBit marks locally allocated deferred-create inode numbers before
// remote materialization. Bounded by [inofs.TempInoBase, inofs.TempInoEnd).
const TempInoBit uint64 = inofs.TempInoBase

// IsTempIno reports whether ino belongs to the writeback temporary inode
// partition [inofs.TempInoBase, inofs.TempInoEnd).
func IsTempIno(ino uint64) bool {
	return inofs.IsTempIno(ino)
}

type dentryKey struct {
	parent uint64
	name   string
}

type dirtyMeta struct {
	mode          *uint32
	uid           *uint32
	gid           *uint32
	atime         *time.Time
	mtime         *time.Time
	ctime         *time.Time
	ctimeExplicit bool
	atimeNow      bool
	mtimeNow      bool
	killSUIDGID   bool
}

func hasMetaFields(req inofs.SetAttrRequest) bool {
	return req.Mode != nil || req.UID != nil || req.GID != nil ||
		req.Atime != nil || req.Mtime != nil || req.Ctime != nil ||
		req.AtimeNow || req.MtimeNow || req.KillSUIDGID
}

func (m *dirtyMeta) isEmpty() bool {
	return m == nil || (m.mode == nil && m.uid == nil && m.gid == nil &&
		m.atime == nil && !m.atimeNow && m.mtime == nil && !m.mtimeNow &&
		(!m.ctimeExplicit || m.ctime == nil) && !m.killSUIDGID)
}

func (m *dirtyMeta) merge(req inofs.SetAttrRequest, now time.Time) {
	if req.Mode != nil {
		v := *req.Mode & 0o7777
		if req.KillSUIDGID {
			v &^= 0o6000
		}
		m.mode = &v
		m.killSUIDGID = false
	} else if req.KillSUIDGID {
		if m.mode != nil {
			v := *m.mode &^ 0o4000
			if v&0o0010 != 0 {
				v &^= 0o2000
			}
			m.mode = &v
		} else {
			m.killSUIDGID = true
		}
	}
	if req.UID != nil {
		v := *req.UID
		m.uid = &v
	}
	if req.GID != nil {
		v := *req.GID
		m.gid = &v
	}
	if req.Atime != nil {
		v := *req.Atime
		m.atime = &v
		m.atimeNow = req.AtimeNow
	} else if req.AtimeNow {
		v := now
		m.atime = &v
		m.atimeNow = true
	}
	if req.Mtime != nil {
		v := *req.Mtime
		m.mtime = &v
		m.mtimeNow = req.MtimeNow
	} else if req.MtimeNow {
		v := now
		m.mtime = &v
		m.mtimeNow = true
	}
	if req.Ctime != nil {
		v := *req.Ctime
		m.ctime = &v
		m.ctimeExplicit = true
	} else if hasMetaFields(req) {
		v := now
		m.ctime = &v
	}
}

func (m *dirtyMeta) applyToAttr(attr *inofs.Attr) {
	if m == nil {
		return
	}
	if m.mode != nil {
		attr.Mode = *m.mode
	} else if m.killSUIDGID {
		attr.Mode &^= 0o4000
		if attr.Mode&0o0010 != 0 {
			attr.Mode &^= 0o2000
		}
	}
	if m.uid != nil {
		attr.UID = *m.uid
	}
	if m.gid != nil {
		attr.GID = *m.gid
	}
	if m.atime != nil {
		attr.Atime = *m.atime
	}
	if m.mtime != nil {
		attr.Mtime = *m.mtime
	}
	if m.ctime != nil && m.ctime.After(attr.Ctime) {
		attr.Ctime = *m.ctime
	}
}

func (m *dirtyMeta) toSetAttrRequest() inofs.SetAttrRequest {
	req := inofs.SetAttrRequest{
		AtimeNow:    m.atimeNow,
		MtimeNow:    m.mtimeNow,
		KillSUIDGID: m.killSUIDGID,
	}
	if m.mode != nil {
		v := *m.mode
		req.Mode = &v
	}
	if m.uid != nil {
		v := *m.uid
		req.UID = &v
	}
	if m.gid != nil {
		v := *m.gid
		req.GID = &v
	}
	if m.atime != nil {
		v := *m.atime
		req.Atime = &v
	}
	if m.mtime != nil {
		v := *m.mtime
		req.Mtime = &v
	}
	if m.ctimeExplicit && m.ctime != nil {
		v := *m.ctime
		req.Ctime = &v
	}
	return req
}

type tempNode struct {
	tempIno   uint64
	parentIno uint64
	name      string
	mode      uint32
	uid       uint32
	gid       uint32
	exclusive bool
	atime     time.Time
	mtime     time.Time
	ctime     time.Time
}

func newTempNode(tempIno, parentIno uint64, name string, mode uint32, exclusive bool, now time.Time) *tempNode {
	ts := now.Truncate(time.Millisecond)
	return &tempNode{
		tempIno:   tempIno,
		parentIno: parentIno,
		name:      name,
		mode:      mode & 0o7777,
		exclusive: exclusive,
		atime:     ts,
		mtime:     ts,
		ctime:     ts,
	}
}

func (t *tempNode) touchDataModTime(now time.Time) {
	ts := now.Truncate(time.Millisecond)
	t.mtime = ts
	t.ctime = ts
}

func (t *tempNode) attr(size int64, meta *dirtyMeta) inofs.Attr {
	a := inofs.Attr{
		Ino:      t.tempIno,
		Kind:     inofs.KindRegular,
		Size:     size,
		Blocks:   inofs.CalcBlocks(size),
		Mode:     t.mode,
		Nlink:    1,
		UID:      t.uid,
		GID:      t.gid,
		Atime:    t.atime,
		Mtime:    t.mtime,
		Ctime:    t.ctime,
		Revision: 1,
	}
	if meta != nil {
		meta.applyToAttr(&a)
	}
	return a
}
