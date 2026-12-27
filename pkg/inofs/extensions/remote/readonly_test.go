package remote

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

func notifyReadOnly(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func waitReadOnly(t *testing.T, ch chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnReadOnly from %s", what)
	}
}

func TestMainRemoteOnReadOnlySyncAndBackgroundWriteback(t *testing.T) {
	ctx := context.Background()

	t.Run("synchronous mutation", func(t *testing.T) {
		srv := newMockV2Server(t)
		readOnly := make(chan struct{}, 4)
		rfs := newTestRemoteFS(t, srv, Config{
			Exclusive:  true,
			OnReadOnly: func() { notifyReadOnly(readOnly) },
		})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "sync.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, _ client.V2MetaCommitWriteRequest) bool {
			writeV2Err(w, http.StatusForbidden, client.V2MetaErrCodeReadOnly, 30, "read only")
			return true
		}
		srv.hookMu.Unlock()

		if _, err := rfs.WriteAt(ctx, attr.Ino, 0, []byte("x")); !errors.Is(err, inofs.ErrReadOnly) {
			t.Fatalf("WriteAt = %v, want ErrReadOnly", err)
		}
		waitReadOnly(t, readOnly, "synchronous WriteAt")
	})

	t.Run("background writeback flush", func(t *testing.T) {
		srv := newMockV2Server(t)
		readOnly := make(chan struct{}, 4)
		rfs := newTestRemoteFS(t, srv, Config{
			Exclusive:  true,
			OnReadOnly: func() { notifyReadOnly(readOnly) },
		})
		attr, fh, err := rfs.Create(ctx, inofs.RootIno, "bg.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		_ = fh.Release(ctx)

		wb, err := writeback.New(rfs, writeback.Config{
			Policy:              writeback.PolicyWriteBack,
			FlushInterval:       10 * time.Millisecond,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("writeback.New: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("writeback.Start: %v", err)
		}
		defer func() { _ = wb.Stop(context.Background()) }()

		srv.hookMu.Lock()
		srv.beforeCommitWrite = func(w http.ResponseWriter, _ client.V2MetaCommitWriteRequest) bool {
			writeV2Err(w, http.StatusForbidden, client.V2MetaErrCodeReadOnly, 30, "read only")
			return true
		}
		srv.hookMu.Unlock()

		if _, err := wb.WriteAt(ctx, attr.Ino, 0, []byte("bg")); err != nil {
			t.Fatalf("writeback.WriteAt: %v", err)
		}
		waitReadOnly(t, readOnly, "background writeback flush")
	})
}

func TestMainRemoteLocalReadOnlyDoesNotTriggerObserver(t *testing.T) {
	ctx := context.Background()
	srv := newMockV2Server(t)
	var calls atomic.Int32
	rfs := newTestRemoteFS(t, srv, Config{
		Exclusive:  true,
		ReadOnly:   true,
		OnReadOnly: func() { calls.Add(1) },
	})
	if _, _, err := rfs.Create(ctx, inofs.RootIno, "x", 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("Create = %v, want ErrReadOnly", err)
	}
	if _, err := rfs.Mkdir(ctx, inofs.RootIno, "x", 0o755); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("Mkdir = %v, want ErrReadOnly", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("local ReadOnly triggered OnReadOnly %d times", calls.Load())
	}
}

func TestPublishedRemoteDoesNotTriggerMainReadOnlyObserver(t *testing.T) {
	ctx := context.Background()
	s := newPublishedProbeServer(t)
	s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/v2/meta/lookup" {
			return false
		}
		var req client.V2MetaLookupRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			return false
		}
		s.assertView(req.View)
		s.writeReply(w, errPublishedReply(http.StatusForbidden, client.V2MetaErrCodeReadOnly, 30))
		return true
	})
	var calls atomic.Int32
	rfs := s.startVerified(t, func(cfg *Config) {
		cfg.OnReadOnly = func() { calls.Add(1) }
	})
	if _, err := rfs.Lookup(ctx, inofs.RootIno, "x"); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("published Lookup = %v, want ErrReadOnly", err)
	}
	if _, err := rfs.Mkdir(ctx, inofs.RootIno, "x", 0o755); !errors.Is(err, inofs.ErrReadOnly) {
		t.Fatalf("published Mkdir = %v, want ErrReadOnly", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("published remote error triggered OnReadOnly %d times", calls.Load())
	}
}
