package writeback

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

const (
	// The zero value keeps the local barrier, including legacy recovery.
	shadowUploadLocalDurable shadowUploadDurability = iota
	// Foreground close-sync may rely on remote durability for an eligible source.
	shadowUploadRemoteDurable
)

// maxPathTruncateInMemoryBytes is the size threshold above which a
// clean-path truncate streams remotely instead of building the kept
// prefix in memory (v1 dat9fs). A var so tests can lower it.
var maxPathTruncateInMemoryBytes int64 = 64 << 20

var errInvalidShadowUpload = errors.New("invalid shadow upload configuration")

// shadowUploadDurability selects the local barrier before a remote commit.
type shadowUploadDurability uint8

// remoteTruncateReaderAt serves the truncated view of a remote file: bytes
// below the kept prefix are fetched on demand, the rest zero-filled.
type remoteTruncateReaderAt struct {
	ctx          context.Context
	client       *client.Client
	remotePath   string
	existingSize int64
	totalSize    int64
}

// ReadAt implements io.ReaderAt.
func (r *remoteTruncateReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.totalSize {
		return 0, io.EOF
	}
	if end := off + int64(len(p)); end > r.totalSize {
		p = p[:r.totalSize-off]
	}

	n := 0
	if off < r.existingSize {
		readLen := int64(len(p))
		if end := off + readLen; end > r.existingSize {
			readLen = r.existingSize - off
		}
		data, err := r.client.ReadAtCtx(r.ctx, r.remotePath, off, readLen)
		if err != nil {
			return 0, err
		}
		copy(p, data)
		n = len(data)
		if int64(n) != readLen {
			return n, io.ErrUnexpectedEOF
		}
	}
	clear(p[n:])
	return len(p), nil
}

// Close-sync must establish initial permissions even without batch support.
// A negotiated batch can also reject hasMode for a write-only token.
func needsModeCreate(kind staging.PendingKind, expectedRevision int64, hasMode bool, mode uint32) bool {
	return kind == staging.PendingNew && expectedRevision == 0 && shouldApplyRemoteMode(kind, hasMode, mode)
}

// A resumed reservation needs a successful HEAD to verify its occupant.
func statReservation(ctx context.Context, c *client.Client, path string) (*client.StatResult, error) {
	st, err := c.StatCtx(ctx, path)
	if client.IsNotFound(err) {
		return nil, client.ErrResourceMismatch
	}
	return st, err
}

func verifyEmptyReservation(ctx context.Context, c *client.Client, path string, created client.CreateFileResult) error {
	if created.ResourceID == "" {
		return client.ErrResourceMismatch
	}
	st, err := statReservation(ctx, c, path)
	if err != nil {
		return err
	}
	if st.ResourceID != created.ResourceID || st.Revision != created.Revision || st.Size != 0 {
		return client.ErrResourceMismatch
	}
	return nil
}

// createForUpload requires storage_capabilities.create_mode_v1 so older
// servers are refused with EOPNOTSUPP before creating an empty placeholder.
// Checkpoint the request before POST and its reply before chmod or PUT.
// Either response may be lost after the server has committed the operation.
func createForUpload(ctx context.Context, c *client.Client, path string, layout client.ContentLayout, mode uint32, empty bool, createID *string, created *client.CreateFileResult, save func() error) error {
	perm := remoteChmodMode(mode)
	resumed := created.Revision > 0
	if !resumed {
		if err := c.CheckCreateModeSupport(ctx); err != nil {
			if errors.Is(err, syscall.EOPNOTSUPP) {
				return fmt.Errorf("chmod %s: %w", path, syscall.EOPNOTSUPP)
			}
			return err
		}
		freshKey := *createID == ""
		if freshKey {
			var id [16]byte
			_, _ = rand.Read(id[:])
			*createID = hex.EncodeToString(id[:])
			*created = client.CreateFileResult{ContentLayout: layout, Mode: &perm}
		} else if created.Mode != nil {
			perm, layout = *created.Mode, created.ContentLayout
		}
		if err := save(); err != nil {
			return err
		}
		result, err := c.CreateFileWithModeCtx(client.WithCreateID(ctx, *createID), path, layout, &perm)
		// A keyed POST creates revision 1. A replay can echo a later
		// writer's revision before we've sent any content. Even an empty
		// upload must not claim that revision or chmod the edited file.
		if err == nil && *createID != "" && result.Revision > 1 {
			return client.ErrConflict
		}
		var se *client.StatusError
		if errors.As(err, &se) {
			switch se.StatusCode {
			case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed:
				// Rolled-back or legacy handler rejected create_mode before mutation:
				// never fall back to an empty default-mode PUT. Preserve any pre-existing
				// create ID from an earlier ambiguous attempt so recovery can replay it.
				opErr := fmt.Errorf("chmod %s: %w", path, syscall.EOPNOTSUPP)
				if freshKey {
					*created = client.CreateFileResult{}
					*createID = ""
					if saveErr := save(); saveErr != nil {
						return errors.Join(opErr, saveErr)
					}
				}
				return opErr
			case http.StatusForbidden:
				// Scoped allowlist or path authorization rejected before mutation.
				// Preserve a pre-existing create ID from an earlier ambiguous reply.
				if freshKey {
					*created = client.CreateFileResult{}
					*createID = ""
					if saveErr := save(); saveErr != nil {
						return errors.Join(err, saveErr)
					}
				}
				return err
			}
		}
		if err != nil {
			return err
		}
		if result.Revision <= 0 {
			return fmt.Errorf("create %s: missing revision for conditional upload", path)
		}
		// A mismatched echo still needs the same inode-bound fallback as
		// an absent one. Never checkpoint it as a confirmed initial mode.
		if !result.ModeApplied(perm) {
			result.Mode = nil
		}
		*created = result
	} else if created.Mode != nil {
		// A later UpdateMode belongs to post-upload processing. Replaying
		// it here could chmod an already-landed image before verification.
		perm = *created.Mode
	}
	modeApplied := created.ModeApplied(perm)
	// Only checkpoint a reservation whose mode is confirmed or can be
	// completed by inode. A transient setattr failure must resume here.
	if modeApplied || created.ResourceID != "" && c.ViewBinding().LayerID == "" {
		if err := save(); err != nil {
			return err
		}
	}
	if modeApplied {
		if resumed && created.ResourceID == "" {
			// Without an inode identity, a resumed upload cannot distinguish
			// our empty reservation from a replacement at the same revision.
			return client.ErrResourceMismatch
		}
		if resumed && empty {
			return verifyEmptyReservation(ctx, c, path, *created)
		}
		return nil
	}
	if err := chmodRemote(ctx, c, path, *created, perm); err != nil {
		if !resumed && errors.Is(err, syscall.EOPNOTSUPP) {
			// Keep the key so an upgraded server can replay the same create.
			*created = client.CreateFileResult{ContentLayout: layout, Mode: &perm}
			if saveErr := save(); saveErr != nil {
				return errors.Join(err, saveErr)
			}
		} else if client.IsV2MetaAccessDenied(err) && created.Revision == 1 && created.ResourceID != "" && c.ViewBinding().LayerID == "" {
			// Roll back an unconfirmed empty reservation when chmod is denied,
			// fenced on both resource identity and revision.
			if delErr := c.DeleteFileIfMatchRevisionCtx(context.WithoutCancel(ctx), path, created.Revision, created.ResourceID); delErr == nil || client.IsPathNotFound(delErr) {
				*created = client.CreateFileResult{}
				*createID = ""
				if saveErr := save(); saveErr != nil {
					return errors.Join(err, saveErr)
				}
			}
		}
		return err
	}
	created.Mode = &perm
	return save()
}

// chmodRemote handles a missing or mismatched create_mode_v1 mode echo.
// Only main can use the completion_identity_v1 resource_id with /v2/meta/setattr.
// An unguarded pathname chmod could change a replacement.
func chmodRemote(ctx context.Context, c *client.Client, path string, target client.CreateFileResult, perm uint32) error {
	if target.ResourceID == "" || c.ViewBinding().LayerID != "" {
		return fmt.Errorf("chmod %s: %w", path, syscall.EOPNOTSUPP)
	}
	_, err := c.V2MetaSetAttr(ctx, client.V2MetaSetAttrRequest{
		NodeID: target.ResourceID, ExpectedRevision: target.Revision, Mode: &perm,
	})
	var me *client.V2MetaError
	if !errors.As(err, &me) {
		return err
	}
	switch {
	case me.Code == client.V2MetaErrCodeNotFound:
		return client.ErrResourceMismatch
	case me.Code == client.V2MetaErrCodeRevisionConflict:
		return client.ErrConflict
	case setAttrUnsupported(me):
		return fmt.Errorf("chmod %s: %w", path, syscall.EOPNOTSUPP)
	}
	return err
}

func uploadBufferedRemoteFileWithRevision(ctx context.Context, c *client.Client, remotePath string, data []byte, expectedRevision int64) (int64, error) {
	// Small payloads take the direct conditional PUT (#1077): its response
	// carries the revision the server assigned to THESE bytes — the only
	// kind of revision a landed record may be built on. Larger payloads
	// stream through the multipart flow; the completion echo carries the
	// server-attributed revision through WithCompletedRevisionSink when the
	// server exposes one. Never substitute a follow-up stat: a foreign
	// commit between our upload and the HEAD would hand back its revision.
	threshold := c.CachedSmallFileThreshold()
	if len(data) == 0 || (threshold > 0 && int64(len(data)) < threshold) {
		return c.WriteCtxConditionalWithRevision(ctx, remotePath, data, expectedRevision)
	}
	var committedRev int64
	sinkCtx := client.WithCompletedRevisionSink(ctx, &committedRev)
	if err := c.WriteStreamConditional(sinkCtx, remotePath, bytes.NewReader(data), int64(len(data)), nil, expectedRevision); err != nil {
		return 0, err
	}
	return committedRev, nil
}

// uploadMultipartWithRevision streams ra through the mandatory multipart flow
// and returns the revision the server attributed to that completion when the
// response echoes one. 0 means the server did not expose a revision.
func uploadMultipartWithRevision(ctx context.Context, c *client.Client, remotePath string, ra io.ReaderAt, size, expectedRevision int64) (int64, error) {
	var committedRev int64
	err := c.WriteMultipartStreamConditional(client.WithCompletedRevisionSink(ctx, &committedRev), remotePath, ra, size, nil, expectedRevision)
	if err != nil {
		return 0, err
	}
	return committedRev, nil
}

// isInlineShadowUpload is shared by the ordinary uploader and combined-mode
// eligibility. Empty files have their own direct-PUT path.
func isInlineShadowUpload(size, threshold int64) bool {
	return size > 0 && threshold > 0 && size < threshold
}

// uploadFromShadowRemote streams a shadow with generation fencing through remote
// acknowledgement. localPath identifies the shadow; remotePath is the API path.
// Remote-only durability requires an eligible generation-pinned foreground
// source; the caller must wait for the remote commit before ACK.
func uploadFromShadowRemote(ctx context.Context, c *client.Client, shadows *staging.ShadowStore, localPath, remotePath string, expectedRevision int64, expectedGen staging.ContentGen, durability shadowUploadDurability) (int64, error) {
	switch durability {
	case shadowUploadLocalDurable:
		if err := shadows.SyncIfGeneration(localPath, expectedGen); err != nil {
			return 0, err
		}
	case shadowUploadRemoteDurable:
		// Guard future callers that might bypass foreground policy selection.
		if expectedGen == 0 {
			return 0, fmt.Errorf("%w: remote-durable shadow upload requires a generation", errInvalidShadowUpload)
		}
	default:
		return 0, fmt.Errorf("%w: durability %d", errInvalidShadowUpload, durability)
	}

	fd, size, release, err := shadows.OpenIfGeneration(localPath, expectedGen)
	if err != nil {
		return 0, err
	}
	defer release()
	defer func() { _ = fd.Close() }()
	if size == 0 {
		return c.WriteCtxConditionalWithRevision(ctx, remotePath, nil, expectedRevision)
	}
	threshold := c.CachedSmallFileThreshold()
	if isInlineShadowUpload(size, threshold) {
		data := make([]byte, size)
		if _, err := fd.ReadAt(data, 0); err != nil {
			return 0, err
		}
		return c.WriteCtxConditionalWithRevision(ctx, remotePath, data, expectedRevision)
	}
	sr := io.NewSectionReader(fd, 0, size)
	return uploadMultipartWithRevision(ctx, c, remotePath, sr, size, expectedRevision)
}

// uploadRemoteTruncateFile commits a size change remotely without
// materializing the image (v1): a zero target writes an empty image; any
// other target streams a multipart upload whose source lazily reads the
// kept prefix and zero-extends to the new size.
func uploadRemoteTruncateFile(ctx context.Context, c *client.Client, remotePath string, oldSize, newSize int64, expectedRevision int64) error {
	if newSize == 0 {
		_, err := c.WriteCtxConditionalWithRevision(ctx, remotePath, nil, expectedRevision)
		return err
	}
	existingSize := oldSize
	if existingSize > newSize {
		existingSize = newSize
	}
	ra := &remoteTruncateReaderAt{
		ctx:          ctx,
		client:       c,
		remotePath:   remotePath,
		existingSize: existingSize,
		totalSize:    newSize,
	}
	return c.WriteMultipartStreamConditional(ctx, remotePath, ra, newSize, nil, expectedRevision)
}
