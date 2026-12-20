package core

import (
	"errors"
	"net/http"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestMapErrPreservesReadOnlyStatusCause(t *testing.T) {
	readOnly := &client.StatusError{StatusCode: http.StatusForbidden, Code: "FS_READ_ONLY", Message: "tenant frozen"}
	mapped := mapErr(readOnly)
	var got *client.StatusError
	if !errors.As(mapped, &got) || got != readOnly {
		t.Fatalf("mapErr lost the original client cause: %#v", mapped)
	}
	if !errors.Is(mapped, readOnly) {
		t.Fatal("mapErr cause is not errors.Is compatible")
	}
	if status := fs.StatusOf(mapped); status != gofuse.Status(syscall.EROFS) {
		t.Fatalf("FS_READ_ONLY status = %v, want EROFS", status)
	}

	ordinary := &client.StatusError{StatusCode: http.StatusForbidden, Code: "FORBIDDEN", Message: "permission denied"}
	mapped = mapErr(ordinary)
	if !errors.As(mapped, &got) || got != ordinary {
		t.Fatalf("mapErr lost an ordinary 403 cause: %#v", mapped)
	}
	if status := fs.StatusOf(mapped); status != gofuse.Status(syscall.EACCES) {
		t.Fatalf("ordinary 403 status = %v, want EACCES", status)
	}
}
