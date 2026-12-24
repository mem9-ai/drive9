package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* V2 Meta Error Translation */

func mapError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var me *client.V2MetaError
	if errors.As(err, &me) {
		if sentinel := mapV2MetaError(me); sentinel != nil {
			return fmt.Errorf("%w: %s", sentinel, me.Error())
		}
		return err
	}
	return err
}

func mapV2MetaError(me *client.V2MetaError) error {
	if me == nil {
		return nil
	}
	switch me.Code {
	case client.V2MetaErrCodeNotFound:
		return inofs.ErrNotFound
	case client.V2MetaErrCodeAlreadyExists:
		return inofs.ErrExist
	case client.V2MetaErrCodeNotADirectory:
		return inofs.ErrNotDir
	case client.V2MetaErrCodeIsADirectory:
		return inofs.ErrIsDir
	case client.V2MetaErrCodeNotEmpty:
		return inofs.ErrNotEmpty
	case client.V2MetaErrCodeUnauthorized, client.V2MetaErrCodeAccessDenied:
		return inofs.ErrAccess
	case client.V2MetaErrCodeReadOnly:
		return inofs.ErrReadOnly
	case client.V2MetaErrCodeNameTooLong:
		return inofs.ErrNameTooLong
	case client.V2MetaErrCodeViewNotImplemented:
		return inofs.ErrNoSys
	case client.V2MetaErrCodeInvalidArgument:
		return inofs.ErrInvalid
	case client.V2MetaErrCodeIdempotencyConflict:
		return inofs.ErrIdempotencyConflict
	case client.V2MetaErrCodeRangeNotSatisfiable:
		return inofs.ErrRange
	case client.V2MetaErrCodePayloadTooLarge:
		return inofs.ErrTooBig
	case client.V2MetaErrCodeBudgetExceeded, client.V2MetaErrCodeQuotaExceeded:
		return inofs.ErrNoSpace
	case client.V2MetaErrCodeUploadExpired:
		return inofs.ErrStale
	case client.V2MetaErrCodeLayoutConflict:
		return inofs.ErrLayoutConflict
	case client.V2MetaErrCodeRevisionConflict:
		return inofs.ErrConflictRevision
	case client.V2MetaErrCodePreconditionFailed,
		client.V2MetaErrCodeAuthzFanoutExceeded,
		client.V2MetaErrCodeCompactRequired,
		client.V2MetaErrCodeLayerFenceMismatch,
		client.V2MetaErrCodeExtentBlockDeleting,
		client.V2MetaErrCodeSchemaConverging:
		return inofs.ErrAgain
	case client.V2MetaErrCodeTimeout:
		return context.DeadlineExceeded
	case client.V2MetaErrCodeCanceled:
		return context.Canceled
	}

	if sentinel := mapLinuxErrno(me.Errno); sentinel != nil {
		return sentinel
	}

	switch me.StatusCode {
	case http.StatusNotFound:
		return inofs.ErrNotFound
	case http.StatusUnauthorized, http.StatusForbidden:
		return inofs.ErrAccess
	case http.StatusConflict:
		return inofs.ErrAgain
	case http.StatusNotImplemented:
		return inofs.ErrNoSys
	case http.StatusGone:
		return inofs.ErrStale
	case http.StatusBadRequest:
		return inofs.ErrInvalid
	case http.StatusRequestEntityTooLarge:
		return inofs.ErrTooBig
	case http.StatusRequestedRangeNotSatisfiable:
		return inofs.ErrRange
	case http.StatusInsufficientStorage:
		return inofs.ErrNoSpace
	case http.StatusGatewayTimeout:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func mapLinuxErrno(errno int) error {
	switch errno {
	case 1:
		return inofs.ErrPermission
	case 2:
		return inofs.ErrNotFound
	case 11:
		return inofs.ErrAgain
	case 12:
		return inofs.ErrNoMem
	case 13:
		return inofs.ErrAccess
	case 16:
		return inofs.ErrBusy
	case 17:
		return inofs.ErrExist
	case 18:
		return inofs.ErrCrossDev
	case 20:
		return inofs.ErrNotDir
	case 21:
		return inofs.ErrIsDir
	case 22:
		return inofs.ErrInvalid
	case 27:
		return inofs.ErrTooBig
	case 28, 122:
		return inofs.ErrNoSpace
	case 30:
		return inofs.ErrReadOnly
	case 34:
		return inofs.ErrRange
	case 36:
		return inofs.ErrNameTooLong
	case 38:
		return inofs.ErrNoSys
	case 39:
		return inofs.ErrNotEmpty
	case 95:
		return inofs.ErrNotSup
	case 110:
		return context.DeadlineExceeded
	case 116:
		return inofs.ErrStale
	case 125:
		return context.Canceled
	default:
		return nil
	}
}

func isRangeNotSatisfiable(err error) bool {
	var me *client.V2MetaError
	return errors.As(err, &me) &&
		(me.Code == client.V2MetaErrCodeRangeNotSatisfiable || me.StatusCode == http.StatusRequestedRangeNotSatisfiable)
}

func isExtentTransientRetryable(err error) bool {
	var me *client.V2MetaError
	if !errors.As(err, &me) {
		return false
	}
	return me.Code == client.V2MetaErrCodeCompactRequired ||
		me.Code == client.V2MetaErrCodeExtentBlockDeleting ||
		me.Code == client.V2MetaErrCodeSchemaConverging
}

func isTransientHTTPStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func isTransientPresignedPutStatusErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if !strings.Contains(msg, "presigned PUT: HTTP ") {
		return false
	}
	for _, code := range []string{"HTTP 429:", "HTTP 500:", "HTTP 502:", "HTTP 503:", "HTTP 504:"} {
		if strings.Contains(msg, code) {
			return true
		}
	}
	return false
}

func isTransientWriteRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if isExtentTransientRetryable(err) {
		return true
	}
	var me *client.V2MetaError
	if errors.As(err, &me) {
		return isTransientHTTPStatus(me.StatusCode)
	}
	if isTransientPresignedPutStatusErr(err) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func isPresignExpiredErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "presign") && (strings.Contains(msg, "403") || strings.Contains(msg, "expired"))
}

func retryDelay(attempt int, err error) time.Duration {
	var me *client.V2MetaError
	if errors.As(err, &me) && me.RetryAfter > 0 {
		if me.RetryAfter > time.Second {
			return time.Second
		}
		return me.RetryAfter
	}
	d := 25 * time.Millisecond << attempt
	if d > 500*time.Millisecond {
		d = 500 * time.Millisecond
	}
	return d
}

func waitBackoff(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
