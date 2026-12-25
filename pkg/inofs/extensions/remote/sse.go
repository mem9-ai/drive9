package remote

import (
	"context"
	"strings"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Inode-Based SSE Event Subscription */

func (f *FS) startSSELocked() {
	sseCtx, cancel := context.WithCancel(context.Background())
	f.sseCancel = cancel
	f.sseWG.Add(1)
	go func() {
		defer f.sseWG.Done()
		f.cfg.Client.WatchEventsWithLifecycle(
			sseCtx,
			f.cfg.Actor,
			f.handleSSEEvent,
			client.EventLifecycle{
				OnDisconnected: func(err error) {
					f.handleSSEDisconnected(sseCtx, err)
				},
			},
		)
	}()
}

func (f *FS) publishEvent(ev inofs.CacheEvent) {
	switch ev.Kind {
	case inofs.EventResetAll:
		f.clearReadPlans()
	case inofs.EventAttrChanged, inofs.EventDataChanged, inofs.EventInodeRemoved:
		if ev.Ino != 0 {
			f.invalidateReadPlans(ev.Ino)
		}
	}
	f.hub.Publish(ev)
}

func (f *FS) handleSSEDisconnected(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		f.cfg.Logger.Debug("v2 remote SSE disconnected, resetting caches", zap.Error(err))
	}
	f.publishEvent(inofs.CacheEvent{
		Kind:             inofs.EventResetAll,
		KernelInvalidate: true,
	})
}

func (f *FS) handleSSEEvent(change *client.ChangeEvent, reset *client.ResetEvent) {
	if reset != nil {
		if reset.Actor != "" && f.cfg.Actor != "" && reset.Actor == f.cfg.Actor {
			return
		}
		if isFullResetEvent(reset) {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventResetAll,
				KernelInvalidate: reset.Reason != "initial_sync",
			})
			return
		}
		f.dispatchInodeEvent(reset.Op, reset.NodeID, reset.ParentNodeID, reset.EventMeta)
		return
	}
	if change == nil {
		return
	}
	if change.Actor != "" && f.cfg.Actor != "" && change.Actor == f.cfg.Actor {
		return
	}
	if !hasInodeIdentifiers(change.NodeID, change.ParentNodeID, change.EventMeta) {
		// Graceful legacy fallback for path-only events emitted by older servers.
		f.publishEvent(inofs.CacheEvent{
			Kind:             inofs.EventResetAll,
			KernelInvalidate: false,
		})
		return
	}
	f.dispatchInodeEvent(change.Op, change.NodeID, change.ParentNodeID, change.EventMeta)
}

func isFullResetEvent(reset *client.ResetEvent) bool {
	if reset == nil {
		return true
	}
	switch strings.ToLower(reset.Reason) {
	case "retention_gap", "seq_too_old", "initial_sync", "overflow", "buffer_overflow":
		return true
	}
	return !hasInodeIdentifiers(reset.NodeID, reset.ParentNodeID, reset.EventMeta)
}

func hasInodeIdentifiers(nodeID, parentNodeID string, meta *client.FSEventMeta) bool {
	if nodeID != "" || parentNodeID != "" {
		return true
	}
	if meta != nil && (meta.DstParentNodeID != "" || meta.ReplacedNodeID != "") {
		return true
	}
	return false
}

func (f *FS) dispatchInodeEvent(op, nodeID, parentNodeID string, meta *client.FSEventMeta) {
	ino, hasIno := f.nodes.inoOf(nodeID)
	parentIno, hasParent := f.nodes.inoOf(parentNodeID)
	srcName := ""
	if meta != nil {
		srcName = meta.SrcName
	}

	switch strings.ToLower(op) {
	case "delete", "unlink", "rmdir":
		if hasIno {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventInodeRemoved,
				Ino:              ino,
				ParentIno:        parentIno,
				Name:             srcName,
				KernelInvalidate: true,
			})
		} else if hasParent && srcName != "" {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventEntryChanged,
				ParentIno:        parentIno,
				Name:             srcName,
				KernelInvalidate: true,
			})
		}
		if hasParent {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventDirChanged,
				ParentIno:        parentIno,
				KernelInvalidate: true,
			})
		}

	case "rename", "rename_file", "rename_dir", "move":
		if hasParent {
			if srcName != "" {
				f.publishEvent(inofs.CacheEvent{
					Kind:             inofs.EventEntryChanged,
					ParentIno:        parentIno,
					Name:             srcName,
					KernelInvalidate: true,
				})
			}
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventDirChanged,
				ParentIno:        parentIno,
				KernelInvalidate: true,
			})
		}
		if meta != nil && meta.DstParentNodeID != "" {
			if dstParentIno, ok := f.nodes.inoOf(meta.DstParentNodeID); ok {
				if meta.DstName != "" {
					f.publishEvent(inofs.CacheEvent{
						Kind:             inofs.EventEntryChanged,
						ParentIno:        dstParentIno,
						Name:             meta.DstName,
						KernelInvalidate: true,
					})
				}
				f.publishEvent(inofs.CacheEvent{
					Kind:             inofs.EventDirChanged,
					ParentIno:        dstParentIno,
					KernelInvalidate: true,
				})
				if hasIno {
					f.nodes.setParentHint(ino, dstParentIno)
				}
			}
		}
		if meta != nil && meta.ReplacedNodeID != "" {
			if repIno, ok := f.nodes.inoOf(meta.ReplacedNodeID); ok {
				f.publishEvent(inofs.CacheEvent{
					Kind:             inofs.EventInodeRemoved,
					Ino:              repIno,
					KernelInvalidate: true,
				})
			}
		}
		if hasIno {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventAttrChanged,
				Ino:              ino,
				KernelInvalidate: true,
			})
		}

	case "setmeta", "setattr":
		if hasIno {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventDataChanged,
				Ino:              ino,
				KernelInvalidate: true,
			})
		}
		if hasParent && srcName != "" {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventEntryChanged,
				ParentIno:        parentIno,
				Name:             srcName,
				KernelInvalidate: true,
			})
		}

	case "chmod":
		if hasIno {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventAttrChanged,
				Ino:              ino,
				KernelInvalidate: true,
			})
		}
		if hasParent && srcName != "" {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventEntryChanged,
				ParentIno:        parentIno,
				Name:             srcName,
				KernelInvalidate: true,
			})
		}

	case "create", "mkdir", "symlink", "link":
		if hasIno {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventAttrChanged,
				Ino:              ino,
				KernelInvalidate: true,
			})
		}
		if hasParent {
			if srcName != "" {
				f.publishEvent(inofs.CacheEvent{
					Kind:             inofs.EventEntryChanged,
					ParentIno:        parentIno,
					Name:             srcName,
					KernelInvalidate: true,
				})
			}
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventDirChanged,
				ParentIno:        parentIno,
				KernelInvalidate: true,
			})
		}

	default:
		if hasIno {
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventDataChanged,
				Ino:              ino,
				KernelInvalidate: true,
			})
		}
		if hasParent {
			if srcName != "" {
				f.publishEvent(inofs.CacheEvent{
					Kind:             inofs.EventEntryChanged,
					ParentIno:        parentIno,
					Name:             srcName,
					KernelInvalidate: true,
				})
			}
			f.publishEvent(inofs.CacheEvent{
				Kind:             inofs.EventDirChanged,
				ParentIno:        parentIno,
				KernelInvalidate: true,
			})
		}
	}
}
