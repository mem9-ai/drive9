package writeback

import (
	"context"
	"testing"

	"github.com/mem9-ai/drive9/internal/testbackend"
)

func TestBeforeAsyncUploadMarksLiveCreateDispatched(t *testing.T) {
	b := testbackend.NewBackend()
	ch, wb := newStack(t, PolicyWriteBack, b)
	h := open(t, ch, "/file")
	t.Cleanup(func() { _ = h.Release(context.Background()) })
	bh := writebackHandleOf(h)
	if bh == nil || bh.objGen == 0 {
		t.Fatalf("handle = %+v, want a creation lineage", bh)
	}
	if wb.objCreateMayHaveDispatched(bh.objGen) {
		t.Fatal("creation was marked dispatched before upload")
	}
	if err := wb.beforeAsyncUpload(context.Background(), "/file"); err != nil {
		t.Fatal(err)
	}
	if !wb.objCreateMayHaveDispatched(bh.objGen) {
		t.Fatal("beforeAsyncUpload did not mark the live creation lineage")
	}
}
