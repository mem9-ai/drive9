package inofs

// CheckAccess evaluates POSIX access(2) permissions for caller against attr.
// defaultUID and defaultGID are applied when attr has no explicit owner
// (!attr.HasOwner && attr.UID == 0 && attr.GID == 0). If inGroup is nil, group
// matching checks caller.GID == gid only.
func CheckAccess(
	attr Attr,
	caller Caller,
	mask uint32,
	defaultUID, defaultGID *uint32,
	inGroup func(Caller, uint32) bool,
) error {
	m := mask & (AccessR | AccessW | AccessX)
	if m == 0 {
		return nil
	}
	if caller.UID == 0 {
		if m&AccessX == 0 || attr.Kind == KindDir || attr.Mode&0o111 != 0 {
			return nil
		}
		return ErrAccess
	}
	uid, gid := attr.UID, attr.GID
	if !attr.HasOwner && uid == 0 && gid == 0 {
		if defaultUID != nil {
			uid = *defaultUID
		}
		if defaultGID != nil {
			gid = *defaultGID
		}
	}
	groupMatch := caller.GID == gid
	if !groupMatch && inGroup != nil {
		groupMatch = inGroup(caller, gid)
	}
	shift := uint32(0)
	switch {
	case caller.UID == uid:
		shift = 6
	case groupMatch:
		shift = 3
	}
	if ((attr.Mode >> shift) & m) != m {
		return ErrAccess
	}
	return nil
}
