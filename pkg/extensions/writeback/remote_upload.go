package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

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

// Checkpoint the create before chmod can fail. A retry resumes at the first
// unfinished step, even if the server's advertised capabilities have changed.
func createForUpload(ctx context.Context, c *client.Client, path string, layout client.ContentLayout, mode uint32, created *client.CreateFileResult, save func(client.CreateFileResult) error) error {
	perm := remoteChmodMode(mode)
	if created.Revision == 0 {
		result, err := c.CreateFileWithModeCtx(ctx, path, layout, &perm)
		var se *client.StatusError
		if errors.As(err, &se) && (se.StatusCode == http.StatusBadRequest || se.StatusCode == http.StatusNotFound || se.StatusCode == http.StatusMethodNotAllowed) {
			// Older servers may reject the create query. Capture the empty
			// PUT's own identity while preserving the absence precondition.
			putCtx := client.WithCompletedResourceSink(ctx, &result.ResourceID)
			result.Revision, err = c.WriteCtxConditionalWithRevision(putCtx, path, nil, 0)
		}
		if err != nil {
			return err
		}
		if result.Revision <= 0 {
			return fmt.Errorf("create %s: missing revision for conditional upload", path)
		}
		*created = result
	}
	if err := save(*created); err != nil {
		return err
	}
	if created.ModeApplied(perm) {
		return nil
	}
	if created.ResourceID != "" && c.ViewBinding().LayerID == "" {
		// The path may have been replaced since the reservation. Never
		// retry a missing inode by name.
		_, err := c.V2MetaSetAttr(ctx, client.V2MetaSetAttrRequest{
			NodeID: created.ResourceID, ExpectedRevision: created.Revision, Mode: &perm,
		})
		if client.IsV2MetaNotFound(err) {
			return client.ErrResourceMismatch
		}
		if err != nil {
			return err
		}
	} else if err := retryPostUploadMode(ctx, func() error { return c.ChmodCtx(ctx, path, perm) }); err != nil {
		return err
	}
	created.Mode = &perm
	return save(*created)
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
