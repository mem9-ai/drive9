package writeback

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestActiveStartRecoversPendingBeforeUpload(t *testing.T) {
	const path = "/active.txt"
	dir := t.TempDir()
	seed, err := staging.NewStaging(dir)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("pending-after-publishing")
	if err := seed.Shadow.WriteFull(path, payload, 1); err != nil {
		t.Fatal(err)
	}
	// A normal active start must recover direct pending metadata as well as WAL entries.
	metaSeed, err := staging.NewPendingIndex(filepath.Join(dir, "pending"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := metaSeed.PutWithBaseRevAndMode(path, int64(len(payload)), staging.PendingOverwrite, 1, 0o644, true); err != nil {
		t.Fatal(err)
	}
	metaSeed.Close()
	seed.Close()

	backend := testbackend.NewBackend()
	backend.Seed(path, []byte("server-version"))
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	cl := client.New(srv.URL, "")
	cl.SetSmallFileThresholdForTests(1 << 20)
	ledger, err := staging.NewStaging(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	wb, err := New(Options{
		Policy:  PolicyWriteBack,
		Client:  cl,
		Staging: ledger,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	if err := wb.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		dirty, qp, qf, qd, qc, qb, uq, uf, uc, ub := wb.DrainSnapshot()
		t.Fatalf("Start did not start the queued upload: dirty=%d queue=%d/%d/%d/%d/%d uploader=%d/%d/%d/%d",
			dirty, qp, qf, qd, qc, qb, uq, uf, uc, ub)
	}
	if !ledger.Pending.HasPending(path) {
		t.Fatal("Start did not load the pending image before its upload finished")
	}
	releaseOnce.Do(func() { close(release) })
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := wb.WaitCommitQueueIdle(waitCtx); err != nil {
		t.Fatal(err)
	}
	if ledger.Pending.HasPending(path) {
		t.Fatal("recovered pending image was not settled after the upload succeeded")
	}
}
