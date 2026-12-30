package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	randv2 "math/rand/v2"
	"net"
	"net/http"
	"strconv"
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
	case http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func hasTransientS3XMLCode(msg string) bool {
	start := strings.Index(msg, "<Code>")
	if start < 0 {
		return false
	}
	rest := msg[start+len("<Code>"):]
	end := strings.Index(rest, "</Code>")
	if end < 0 {
		return false
	}
	switch strings.TrimSpace(rest[:end]) {
	case "RequestTimeout",
		"SlowDown",
		"InternalError",
		"ServiceUnavailable",
		"OperationAborted",
		"RequestExpired":
		return true
	default:
		return false
	}
}

func isTransientS3XMLError(err error) bool {
	if err == nil {
		return false
	}
	return hasTransientS3XMLCode(err.Error())
}

func classifyPresignedPutStatusErr(err error) (matched bool, retryable bool) {
	if err == nil {
		return false, false
	}
	msg := err.Error()
	const marker = "presigned PUT: HTTP "
	idx := strings.Index(msg, marker)
	if idx < 0 {
		return false, false
	}
	rest := msg[idx+len(marker):]
	if len(rest) < 3 {
		return false, false
	}
	code, convErr := strconv.Atoi(rest[:3])
	if convErr != nil {
		return false, false
	}
	return true, isTransientHTTPStatus(code)
}

func isTransientHTTP2Error(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "stream error:") ||
		strings.Contains(msg, "GOAWAY") ||
		strings.Contains(msg, "ENHANCE_YOUR_CALM") ||
		strings.Contains(msg, "INTERNAL_ERROR")
}

func isTransientWriteRetryable(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if isExtentTransientRetryable(err) {
		return true
	}
	var me *client.V2MetaError
	if errors.As(err, &me) {
		return isTransientHTTPStatus(me.StatusCode) || me.Code == client.V2MetaErrCodeTimeout
	}
	if isTransientS3XMLError(err) {
		return true
	}
	if matched, retryable := classifyPresignedPutStatusErr(err); matched {
		return retryable
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return isTransientHTTP2Error(err)
}

func isPresignExpiredErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "presign") && (strings.Contains(msg, "403") || strings.Contains(msg, "expired"))
}

func retryAfterFromErr(err error) time.Duration {
	if err == nil {
		return 0
	}
	var me *client.V2MetaError
	if errors.As(err, &me) && me.RetryAfter > 0 {
		return me.RetryAfter
	}
	var ra interface{ RetryAfter() time.Duration }
	if errors.As(err, &ra) {
		if d := ra.RetryAfter(); d > 0 {
			return d
		}
	}
	return 0
}

func retryDelay(attempt int, err error) time.Duration {
	if ra := retryAfterFromErr(err); ra > 0 {
		if ra > time.Second {
			return time.Second
		}
		return ra
	}
	d := 25 * time.Millisecond << min(attempt, 6)
	if d > 500*time.Millisecond {
		d = 500 * time.Millisecond
	}
	return d
}

func retryDelayWithJitter(attempt int, err error) time.Duration {
	if ra := retryAfterFromErr(err); ra > 0 {
		if ra > time.Second {
			return time.Second
		}
		return ra
	}
	base := 25 * time.Millisecond << min(attempt, 6)
	if base > 500*time.Millisecond {
		base = 500 * time.Millisecond
	}
	half := base / 2
	return half + time.Duration(randv2.Int64N(int64(half)+1))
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
