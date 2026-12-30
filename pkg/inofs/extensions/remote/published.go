package remote

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Published FS Proof, Error Classification, and Read-Only Observation */

func (f *FS) isPublishedView() bool {
	return f.cfg.View.Kind == client.V2MetaViewPublished
}

// PublishedDirParent returns the parent observed by lookup or readdir.
// Only directories inside an immutable Published tree have a stable parent.
func (f *FS) PublishedDirParent(ino uint64) (uint64, bool) {
	if !f.isPublishedView() || ino == inofs.RootIno {
		return 0, false
	}
	meta, ok := f.nodes.metaOf(ino)
	return meta.parentIno, ok && meta.kind == inofs.KindDir && meta.parentIno != 0
}

// mapError translates a remote error. Main uses the existing mapper; Published
// always goes through the shared Published classifier before exposing a
// sentinel, so PUBLISHED_* responses can never leak as generic ENOENT.
func (f *FS) mapError(err error) error {
	if err == nil {
		return nil
	}
	if !f.isPublishedView() {
		return mapError(err)
	}
	if err == inofs.ErrStale || err == inofs.ErrConflictRevision {
		return err
	}
	var pe *client.PublishedError
	if errors.As(err, &pe) {
		return mapPublishedError(pe)
	}
	classified := client.ClassifyV2MetaPublishedError(err, f.cfg.View.DriveID, f.publishedVerified.Load())
	if !errors.As(classified, &pe) {
		return &client.PublishedError{
			Kind:    client.PublishedErrorProtocol,
			Errno:   syscall.EIO,
			Message: "unclassified published response error",
		}
	}
	return mapPublishedError(pe)
}

func (f *FS) mutationError(err error) error {
	mapped := f.mapError(err)
	if err != nil && !f.isPublishedView() && !f.cfg.ReadOnly && f.cfg.OnReadOnly != nil &&
		errors.Is(mapped, inofs.ErrReadOnly) {
		f.cfg.OnReadOnly()
	}
	return mapped
}

func mapPublishedError(pe *client.PublishedError) error {
	if pe == nil {
		return nil
	}
	switch pe.Errno {
	case syscall.ENOENT:
		return fmt.Errorf("%w: %w", inofs.ErrNotFound, pe)
	case syscall.EINVAL:
		return fmt.Errorf("%w: %w", inofs.ErrInvalid, pe)
	case syscall.ENAMETOOLONG:
		return fmt.Errorf("%w: %w", inofs.ErrNameTooLong, pe)
	case syscall.ENOTDIR:
		return fmt.Errorf("%w: %w", inofs.ErrNotDir, pe)
	case syscall.EISDIR:
		return fmt.Errorf("%w: %w", inofs.ErrIsDir, pe)
	case syscall.EAGAIN:
		return fmt.Errorf("%w: %w", inofs.ErrAgain, pe)
	case syscall.ERANGE:
		return fmt.Errorf("%w: %w", inofs.ErrRange, pe)
	case syscall.EACCES:
		return fmt.Errorf("%w: %w", inofs.ErrAccess, pe)
	case syscall.EROFS:
		return fmt.Errorf("%w: %w", inofs.ErrReadOnly, pe)
	case syscall.ECANCELED:
		if pe.StatusCode == 0 {
			return fmt.Errorf("%w: %w", inofs.ErrLocalCanceled, pe)
		}
		return fmt.Errorf("%w: %w", context.Canceled, pe)
	case syscall.ETIMEDOUT:
		return fmt.Errorf("%w: %w", context.DeadlineExceeded, pe)
	default:
		return pe
	}
}

func publishedProtocolError(message string) error {
	return &client.PublishedError{
		Kind:    client.PublishedErrorProtocol,
		Errno:   syscall.EIO,
		Message: message,
	}
}

func (f *FS) validatePublishedProof(values []string) error {
	if !f.isPublishedView() {
		return nil
	}
	if err := client.ValidateV2MetaPublishedHeader(values, f.cfg.View.DriveID); err != nil {
		var pe *client.PublishedError
		if errors.As(err, &pe) {
			return pe
		}
		return publishedProtocolError(err.Error())
	}
	return nil
}

func validatePublishedNodeID(nodeID string) error {
	if nodeID == "" || strings.HasPrefix(nodeID, "virtual:") || strings.HasPrefix(nodeID, "published_") {
		return publishedProtocolError("published view returned an invalid node_id")
	}
	return nil
}

func validatePublishedV2Attr(attr client.V2MetaAttr) error {
	if err := validatePublishedNodeID(attr.NodeID); err != nil {
		return err
	}
	if attr.Virtual {
		return publishedProtocolError("published view returned a virtual node")
	}
	switch attr.Kind {
	case client.V2MetaKindFile, client.V2MetaKindDir, client.V2MetaKindSymlink:
	default:
		return publishedProtocolError("published view returned an invalid node kind")
	}
	if attr.Size < 0 || attr.Revision < 0 {
		return publishedProtocolError("published view returned negative size or revision")
	}
	return nil
}

func (f *FS) validatePublishedLookupResponse(resp *client.V2MetaLookupResponse) error {
	if !f.isPublishedView() {
		return nil
	}
	if resp == nil {
		return publishedProtocolError("nil published lookup response")
	}
	if err := f.validatePublishedProof(resp.PublishedFSID); err != nil {
		return err
	}
	return validatePublishedV2Attr(resp.Attr)
}

func (f *FS) validatePublishedGetAttrResponse(resp *client.V2MetaGetAttrResponse, expectedNodeID string) error {
	if !f.isPublishedView() {
		return nil
	}
	if resp == nil {
		return publishedProtocolError("nil published getattr response")
	}
	if err := f.validatePublishedProof(resp.PublishedFSID); err != nil {
		return err
	}
	if err := validatePublishedV2Attr(resp.Attr); err != nil {
		return err
	}
	if expectedNodeID != "" && resp.Attr.NodeID != expectedNodeID {
		return publishedProtocolError("published getattr returned a different node_id")
	}
	return nil
}

// ErrPublishedDirEntry means the listing cannot safely identify a child.
var ErrPublishedDirEntry = publishedProtocolError("invalid or duplicate published directory entry")

func (f *FS) validatePublishedReadDirResponse(resp *client.V2MetaReadDirResponse, names map[string]bool) error {
	if !f.isPublishedView() {
		return nil
	}
	if resp == nil {
		return publishedProtocolError("nil published readdir response")
	}
	if err := f.validatePublishedProof(resp.PublishedFSID); err != nil {
		return err
	}
	if len(resp.Entries) == 0 && resp.NextCursor != "" {
		return ErrPublishedDirEntry
	}
	if names == nil {
		names = make(map[string]bool, len(resp.Entries))
	}
	for i := range resp.Entries {
		item := &resp.Entries[i]
		if inofs.ValidateName(item.Name) != nil || names[item.Name] || item.Virtual {
			return ErrPublishedDirEntry
		}
		names[item.Name] = true
		attr := client.V2MetaAttr{NodeID: item.NodeID, Kind: item.Kind}
		if item.Attr != nil {
			attr = *item.Attr
			if !attr.HasMode || attr.Kind != item.Kind || attr.NodeID != item.NodeID {
				return ErrPublishedDirEntry
			}
		}
		if err := validatePublishedV2Attr(attr); err != nil {
			return err
		}
	}
	return checkPublishedAliases(resp.Entries, make(map[string]inofs.Attr, len(resp.Entries)))
}

func publishedEntryAttr(e client.V2MetaDirEntry) inofs.Attr {
	a := inofs.Attr{Kind: v2KindToInofs(e.Kind), Size: -1}
	if v := e.Attr; v != nil {
		a.Size, a.Revision, a.Mode = v.Size, v.Revision, v.Mode
		a.StorageType, a.ContentLayout = v.StorageType, v.ContentLayout
	}
	return a
}

// Compare only the identity and read metadata shared by all names of an inode.
func checkPublishedAliases(entries []client.V2MetaDirEntry, seen map[string]inofs.Attr) error {
	for _, e := range entries {
		a := publishedEntryAttr(e)
		if old, ok := seen[e.NodeID]; ok {
			if old.Kind != a.Kind || old.Size >= 0 && a.Size >= 0 && old != a {
				return ErrPublishedDirEntry
			}
			if a.Size < 0 {
				continue
			}
		}
		seen[e.NodeID] = a
	}
	return nil
}

func (f *FS) validatePublishedReadLinkResponse(resp *client.V2MetaReadLinkResponse) error {
	if !f.isPublishedView() {
		return nil
	}
	if resp == nil {
		return publishedProtocolError("nil published readlink response")
	}
	return f.validatePublishedProof(resp.PublishedFSID)
}

func (f *FS) validatePublishedReadPlanResponse(resp *client.V2MetaReadPlanResponse, expectedNodeID string) error {
	if !f.isPublishedView() {
		return nil
	}
	if resp == nil {
		return publishedProtocolError("nil published read-plan response")
	}
	if err := f.validatePublishedProof(resp.PublishedFSID); err != nil {
		return err
	}
	if err := validatePublishedV2Attr(resp.Attr); err != nil {
		return err
	}
	if expectedNodeID != "" && resp.Attr.NodeID != expectedNodeID {
		return publishedProtocolError("published read-plan returned a different node_id")
	}
	return nil
}

func (f *FS) validatePublishedBatchReadResponse(resp *client.V2MetaBatchReadResponse) error {
	if !f.isPublishedView() {
		return nil
	}
	if resp == nil {
		return publishedProtocolError("nil published batch-read response")
	}
	if err := f.validatePublishedProof(resp.PublishedFSID); err != nil {
		return err
	}
	for _, item := range resp.Items {
		switch item.Status {
		case client.V2MetaBatchStatusOK,
			client.V2MetaBatchStatusNotInline,
			client.V2MetaBatchStatusTooLarge,
			client.V2MetaBatchStatusNotFound,
			client.V2MetaBatchStatusAccessDenied:
		default:
			return publishedProtocolError("published batch-read returned an invalid status")
		}
		if item.Attr == nil {
			continue
		}
		attr := *item.Attr
		if !attr.HasMode {
			return publishedProtocolError("published batch-read attr missing mode")
		}
		if attr.NodeID != "" && item.NodeID != "" && attr.NodeID != item.NodeID {
			return publishedProtocolError("published batch-read attr node_id mismatch")
		}
		if attr.NodeID == "" {
			attr.NodeID = item.NodeID
		}
		if err := validatePublishedV2Attr(attr); err != nil {
			return err
		}
	}
	return nil
}

func (f *FS) isRangeNotSatisfiable(err error) bool {
	if err == nil {
		return false
	}
	if !f.isPublishedView() {
		return isRangeNotSatisfiable(err)
	}
	classified := f.classifyPublished(err)
	var pe *client.PublishedError
	return errors.As(classified, &pe) && pe.Errno == syscall.ERANGE
}

func (f *FS) isRevisionConflict(err error) bool {
	if err == nil {
		return false
	}
	if !f.isPublishedView() {
		return client.IsV2MetaRevisionConflict(err)
	}
	classified := f.classifyPublished(err)
	var pe *client.PublishedError
	return errors.As(classified, &pe) && pe.StatusCode == http.StatusConflict &&
		pe.Code == client.V2MetaErrCodeRevisionConflict && pe.Errno == syscall.EAGAIN
}

func (f *FS) classifyPublished(err error) error {
	var pe *client.PublishedError
	if errors.As(err, &pe) {
		return err
	}
	return client.ClassifyV2MetaPublishedError(err, f.cfg.View.DriveID, f.publishedVerified.Load())
}
