package fuse

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestPublishedFuseOpenPinsBeforeFirstRead(t *testing.T) {
	const header = "X-Drive9-Read-Context"
	var switched, expired atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/fs/deps/go/bin/go" || r.Header.Get("Authorization") != "Bearer C" {
			t.Errorf("unexpected read %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		version, data := "1", "old12345"
		switch r.Header.Get(header) {
		case "new":
			if switched.Load() {
				version, data = "2", "new67890"
			}
		case "original-1":
			if expired.Load() {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
		case "original-2":
			version, data = "2", "new67890"
		default:
			t.Errorf("unexpected context %q", r.Header.Get(header))
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		w.Header().Set(header, "original-"+version)
		w.Header().Set("X-Dat9-Resource-ID", "bound_"+version)
		w.Header().Set("X-Dat9-Revision", "5")
		http.ServeContent(w, r, "go", time.Time{}, strings.NewReader(data))
	}))
	defer s.Close()

	f := newTestFS(t, newMemCore())
	f.defaultPermissions = true
	f.rootTag, f.publishedReadClient = "/deps", client.New(s.URL, "C")
	now := time.Now()
	f.inodes.Lookup("/go", true, 0, now)
	f.inodes.Lookup("/go/bin", true, 0, now)
	open := func(id string) (uint64, uint64) {
		t.Helper()
		ino := f.inodes.LookupWithIdentity("/go/bin/go", id, 1, false, 8, now)
		var out gofuse.OpenOut
		if status := f.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}}, &out); status != gofuse.OK {
			t.Fatalf("open %s: %v", id, status)
		}
		return ino, out.Fh
	}
	read := func(ino, fd uint64, want string) gofuse.Status {
		t.Helper()
		buf := make([]byte, 4)
		data, status := f.Read(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: ino}, Fh: fd, Offset: 4, Size: uint32(len(buf)),
		}, buf)
		if status != gofuse.OK {
			return status
		}
		defer data.Done()
		body, status := data.Bytes(buf)
		if status != gofuse.OK || string(body) != want {
			t.Fatalf("read = %q, %v, want %q", body, status, want)
		}
		return status
	}

	oldIno, oldFD := open("bound_1")
	switched.Store(true)
	_, paths := f.prepareBindingRefresh("/go")
	f.refreshBindingCaches("/go", paths)
	newIno, newFD := open("bound_2")
	if oldIno == newIno {
		t.Fatal("new open reused the old inode")
	}
	if status := read(newIno, newFD, "7890"); status != gofuse.OK {
		t.Fatalf("new descriptor: %v", status)
	}
	if status := read(oldIno, oldFD, "2345"); status != gofuse.OK {
		t.Fatalf("unread range on old descriptor: %v", status)
	}
	expired.Store(true)
	if status := read(oldIno, oldFD, ""); status != gofuse.Status(syscall.ESTALE) {
		t.Fatalf("expired descriptor: %v", status)
	}
}
