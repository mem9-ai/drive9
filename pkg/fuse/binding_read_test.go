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
	for _, secondID := range []string{"published_2", "published_1"} {
		t.Run(secondID, func(t *testing.T) { checkPinnedPublishedRead(t, secondID) })
	}
}

func checkPinnedPublishedRead(t *testing.T, secondID string) {
	const header = "X-Drive9-Read-Context"
	var expired atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		version, data, fsID, id := "1", "old12345", fixtureFSID, "published_1"
		switch r.URL.Path {
		case fixturePrefix + "/bin/go":
			if expired.Load() {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
		case "/v1/published-fs/" + secondFSID + "/v1/fs/bin/go":
			version, data, fsID, id = "2", "new67890", secondFSID, secondID
		default:
			t.Errorf("unexpected read %s", r.URL)
			http.NotFound(w, r)
			return
		}
		if r.Header.Get(header) != "" || r.Header.Get("Authorization") != "Bearer C" {
			t.Error("wrong credentials or token")
		}
		w.Header().Set("X-Drive9-Published-FS-ID", fsID)
		w.Header().Set("ETag", "\""+version+"\"")
		w.Header().Set("X-Dat9-Resource-ID", id)
		w.Header().Set("X-Dat9-Revision", "5")
		http.ServeContent(w, r, "go", time.Time{}, strings.NewReader(data))
	}))
	defer s.Close()

	f := newTestFS(t, newMemCore())
	f.defaultPermissions = true
	cl := client.New(s.URL, "C")
	f.bindings = testBindingMap(t, cl, "/go", fixtureFSID)
	now := time.Now()
	f.inodes.Lookup("/go", true, 0, now)
	f.inodes.Lookup("/go/bin", true, 0, now)
	open := func(id, fsID string) (uint64, uint64) {
		t.Helper()
		ino := f.inodes.lookupWithFSID("/go/bin/go", id, fsID, 1, false, 8, now)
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

	oldIno, oldFD := open("published_1", fixtureFSID)
	f.bindings.Store(testBindingMap(t, cl, "/go", secondFSID).Load())
	_, paths := f.preparePathRefresh("/go", "/go")
	f.refreshPathCaches("/go", "/go", paths)
	newIno, newFD := open(secondID, secondFSID)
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
