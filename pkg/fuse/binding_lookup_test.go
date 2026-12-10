//go:build linux || darwin

package fuse

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

const combinedCursor = "opaque/first+="

func combinedEntry(name string, mode uint32, id string, size int64) client.FileInfo {
	return client.FileInfo{Name: name, Mode: mode, HasMode: true, IsDir: mode&syscall.S_IFMT == syscall.S_IFDIR,
		ResourceID: id, Size: size, Mtime: 12345, Revision: 2, Nlink: 2}
}

func replyCombined(t *testing.T, w http.ResponseWriter, req *http.Request, l2 bool, entry client.FileInfo, rows []client.FileInfo, next string) {
	t.Helper()
	query := req.URL.Query()
	if query.Get("lookup") != "1" || query.Get("list") != "1" || query.Get("limit") != "128" {
		t.Errorf("wrong combined query: %s", req.URL.RawQuery)
	}
	layer, etag := headMissLayer1, headMissTag1
	if l2 {
		layer, etag = headMissLayer2, headMissTag2
	}
	w.Header().Set("X-Drive9-Published-Layer-ID", layer)
	w.Header().Set("X-Drive9-Binding-Path", headMissBinding)
	w.Header().Set("X-Drive9-Binding-ETag", etag)
	if rows == nil {
		rows = []client.FileInfo{}
	}
	if err := json.NewEncoder(w).Encode(struct {
		Entry   client.FileInfo   `json:"entry"`
		Entries []client.FileInfo `json:"entries"`
		Next    string            `json:"next,omitempty"`
	}{entry, rows, next}); err != nil && req.Context().Err() == nil {
		t.Errorf("write combined response: %v", err)
	}
}

func (f *headMissFixture) readCombinedDir(ino uint64, want []string) {
	f.t.Helper()
	h := f.header(ino)
	var opened gofuse.OpenOut
	if st := f.callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &opened); st != gofuse.OK || opened.Fh == 0 {
		f.t.Fatalf("OPENDIR = %v (fh=%d)", st, opened.Fh)
	}
	f.readCombinedDirHandle(h, opened.Fh, want)
}

func (f *headMissFixture) readCombinedDirHandle(h gofuse.InHeader, fh uint64, want []string) {
	f.t.Helper()
	defer f.callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: fh})
	buf := make([]byte, 16<<10)
	if st := f.callbacks.ReadDir(nil, &gofuse.ReadIn{InHeader: h, Fh: fh}, gofuse.NewDirEntryList(buf, 0)); st != gofuse.OK {
		f.t.Fatalf("READDIR = %v", st)
	}
	got := parseDirentNames(buf)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		f.t.Fatalf("READDIR = %v, want %v", got, want)
	}
}

func TestPublishedCombinedLookupAndList(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         uint32
		paged, empty bool
	}{
		{name: "single directory page", mode: syscall.S_IFDIR | 0o555},
		{name: "signed continuation", mode: syscall.S_IFDIR | 0o555, paged: true},
		{name: "true empty directory", mode: syscall.S_IFDIR | 0o555, empty: true},
		{name: "regular file", mode: syscall.S_IFREG | 0o444},
		{name: "symlink", mode: syscall.S_IFLNK | 0o777},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first, continued atomic.Int32
			f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
				t.Error("combined child LOOKUP unexpectedly sent HEAD")
				http.NotFound(w, req)
			}, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
				after := req.URL.Query().Get("after")
				entry := combinedEntry("go", syscall.S_IFDIR|0o555, "bound_root", 0)
				switch req.URL.Path {
				case "/v1/fs/go":
					next := ""
					var rows []client.FileInfo
					if tc.mode&syscall.S_IFMT == syscall.S_IFDIR && !tc.empty {
						if after == "" {
							rows = []client.FileInfo{combinedEntry("remote", syscall.S_IFREG|0o444, "bound_remote", 6)}
							if tc.paged {
								next = combinedCursor
							}
						} else if tc.paged && after == combinedCursor {
							rows = []client.FileInfo{combinedEntry("tail", syscall.S_IFREG|0o444, "bound_tail", 4)}
						} else {
							t.Errorf("invalid continuation: %q", after)
						}
					}
					if after == "" {
						first.Add(1)
					} else {
						continued.Add(1)
					}
					replyCombined(t, w, req, false, entry, rows, next)
				case "/v1/fs/go/tool":
					if after != "" || tc.mode&syscall.S_IFMT == syscall.S_IFDIR {
						t.Errorf("unexpected child combined lookup %s", req.URL)
					}
					first.Add(1)
					replyCombined(t, w, req, false, combinedEntry("tool", tc.mode, "bound_entry", 17), nil, "")
				default:
					t.Errorf("unexpected combined lookup %s", req.URL)
					http.NotFound(w, req)
				}
			})
			if tc.mode&syscall.S_IFMT == syscall.S_IFDIR {
				want := []string{".", ".."}
				if !tc.empty {
					f.ownsLocal.Store(true)
					f.writeLocal()
					want = append(want, "remote")
					if tc.paged {
						want = append(want, "tail")
					}
					want = append(want, "tool")
				}
				f.readCombinedDir(f.goDir, want)
				f.readCombinedDir(f.goDir, want)
				pages := int32(0)
				if tc.paged {
					pages = 1
				}
				if first.Load() != 1 || continued.Load() != pages || f.bindings.Load() != pages {
					t.Fatalf("first=%d continuation=%d binding GET=%d, want 1/%d/%d", first.Load(), continued.Load(), f.bindings.Load(), pages, pages)
				}
			} else {
				got := f.lookup(f.goDir, "tool", gofuse.OK)
				entry, ok := f.fs.inodes.GetEntry(got.NodeId)
				if got.Mode != tc.mode || got.Size != 17 || got.Mtime != 12345 || got.Nlink != 2 ||
					!ok || entry.ResourceID != "bound_entry" || entry.Revision != 2 {
					t.Fatalf("incorrect LOOKUP entry=%+v inode=%+v", got, entry)
				}
				if first.Load() != 2 || continued.Load() != 0 || f.bindings.Load() != 0 {
					t.Fatalf("first=%d continuation=%d binding GET=%d, want 2/0/0", first.Load(), continued.Load(), f.bindings.Load())
				}
			}
			if f.heads.Load() != 0 || f.lists.Load() != 0 {
				t.Fatalf("duplicate HEAD=%d ordinary LIST=%d", f.heads.Load(), f.lists.Load())
			}
		})
	}
}

func TestPublishedCombinedLookupOverlayTakeover(t *testing.T) {
	for _, tc := range []struct {
		name           string
		during, exists bool
	}{
		{"local before lookup", false, true}, {"absent before lookup", false, false},
		{"local during lookup", true, true}, {"absent during lookup", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			var targets atomic.Int32
			f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
				t.Error("unexpected HEAD for overlay takeover")
				http.NotFound(w, req)
			}, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/v1/fs"+headMissTarget {
					if targets.Add(1) == 1 {
						close(entered)
					}
					select {
					case <-resume:
					case <-req.Context().Done():
						return
					}
					replyCombined(t, w, req, false, combinedEntry("tool", syscall.S_IFDIR|0o555, "bound_remote", 0), nil, "")
					return
				}
				replyCombined(t, w, req, false, combinedEntry("go", syscall.S_IFDIR|0o555, "bound_root", 0), nil, "")
			})
			defer release()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			claim := func() {
				f.ownsLocal.Store(true)
				if tc.exists {
					f.writeLocal()
				}
			}
			if !tc.during {
				claim()
			}
			var out gofuse.EntryOut
			replied := make(chan gofuse.Status, 1)
			go func() {
				h := f.header(f.goDir)
				replied <- f.callbacks.Lookup(ctx.Done(), &h, "tool", &out)
			}()
			if tc.during {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("combined lookup did not reach the server")
				}
				claim()
				release()
			}
			want := gofuse.ENOENT
			if tc.exists {
				want = gofuse.OK
			}
			select {
			case st := <-replied:
				if st != want {
					t.Fatalf("overlay lookup=%v, want %v", st, want)
				}
			case <-ctx.Done():
				t.Fatal("overlay lookup did not return")
			}
			f.fs.viewMu.RLock()
			remote := f.fs.publishedBatch.dirs[headMissTarget]
			f.fs.viewMu.RUnlock()
			if remote != nil {
				t.Fatalf("overlay lookup retained remote directory: %+v", remote)
			}
			if tc.exists {
				f.expectOpenBytes(out.NodeId, "local")
			}
			expected := int32(0)
			if tc.during {
				expected = 1
			}
			if targets.Load() != expected || f.heads.Load() != 0 || f.gets.Load() != 0 {
				t.Fatalf("target combined=%d HEAD=%d data GET=%d", targets.Load(), f.heads.Load(), f.gets.Load())
			}
		})
	}
}

func TestPublishedCombinedLookupRetiresLatePages(t *testing.T) {
	for _, continuation := range []bool{false, true} {
		name := "first page"
		if continuation {
			name = "continuation"
		}
		t.Run(name, func(t *testing.T) {
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			reached := sync.OnceFunc(func() { close(entered) })
			f := newHeadMissFixture(t, func(f *headMissFixture, w http.ResponseWriter, req *http.Request) {
				if !f.switched.Load() {
					t.Error("unexpected L1 HEAD")
					http.NotFound(w, req)
					return
				}
				writeHeadMissFile(w, req, "L2")
			}, func(f *headMissFixture, w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/v1/fs"+headMissTarget {
					replyCombined(t, w, req, f.switched.Load(), combinedEntry("go", syscall.S_IFDIR|0o555, "bound_root", 0), nil, "")
					return
				}
				if f.switched.Load() {
					replyCombined(t, w, req, true, combinedEntry("tool", syscall.S_IFREG|0o444, "bound_head_proof_l2", 2), nil, "")
					return
				}
				after := req.URL.Query().Get("after")
				if !continuation || after != "" {
					reached()
					select {
					case <-resume:
					case <-req.Context().Done():
						return
					}
				}
				next, child := "", "stale"
				if continuation && after == "" {
					next = combinedCursor
				}
				if after != "" {
					if after != combinedCursor {
						t.Errorf("late continuation changed cursor: %q", after)
					}
					child = "stale_tail"
				}
				replyCombined(t, w, req, false, combinedEntry("tool", syscall.S_IFDIR|0o555, "bound_dir_l1", 0),
					[]client.FileInfo{combinedEntry(child, syscall.S_IFREG|0o444, "bound_"+child, 3)}, next)
			})
			control := startViewControlFixture(t, f.switcher)
			defer release()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			replied := make(chan gofuse.Status, 1)
			if continuation {
				old := f.lookup(f.goDir, "tool", gofuse.OK).NodeId
				go func() {
					var out gofuse.OpenOut
					st := f.callbacks.OpenDir(ctx.Done(), &gofuse.OpenIn{InHeader: f.header(old)}, &out)
					if out.Fh != 0 {
						f.callbacks.ReleaseDir(&gofuse.ReleaseIn{Fh: out.Fh})
					}
					replied <- st
				}()
			} else {
				go func() {
					h := f.header(f.goDir)
					replied <- f.callbacks.Lookup(ctx.Done(), &h, "tool", &gofuse.EntryOut{})
				}()
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("L1 page did not arrive")
			}
			oldLayer := headMissLayer1
			if _, err := f.client.PutLayerBinding(ctx, headMissBinding, client.LayerBindingRequest{LayerID: headMissLayer2, ExpectedLayerID: &oldLayer}); err != nil {
				t.Fatal(err)
			}
			gen := f.fs.viewGen.Load()
			refreshed := make(chan error, 1)
			go func() {
				result, err := mountcontrol.RequestBindingRefresh(ctx, control.SocketPath(), mountcontrol.BindingRefreshScope{
					Endpoint: mountcontrol.BindingRefreshEndpoint(f.client.BaseURL()), Path: headMissBinding,
				}, func() (string, error) { return headMissTenant, nil })
				if err == nil && !result.Matched {
					err = errors.New("mount refresh did not match")
				}
				refreshed <- err
			}()
			waitFor(t, 3*time.Second, func() bool {
				f.callbacks.admission.mu.Lock()
				defer f.callbacks.admission.mu.Unlock()
				return f.fs.viewGen.Load() != gen && f.callbacks.admission.paused != nil
			})
			select {
			case err := <-refreshed:
				t.Fatalf("refresh acknowledged while L1 was active: %v", err)
			default:
			}
			release()
			select {
			case st := <-replied:
				if continuation && st == gofuse.OK {
					t.Fatal("L1 continuation was accepted after refresh started")
				}
			case <-ctx.Done():
				t.Fatal("L1 operation did not drain")
			}
			select {
			case err := <-refreshed:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("refresh did not acknowledge")
			}
			f.fs.viewMu.RLock()
			page := f.fs.publishedBatch.dirs[headMissTarget]
			f.fs.viewMu.RUnlock()
			if page != nil {
				t.Fatalf("delayed L1 page survived: %+v", page)
			}
			f.goDir = f.lookup(gofuse.FUSE_ROOT_ID, "go", gofuse.OK).NodeId
			f.expectOpenBytes(f.lookup(f.goDir, "tool", gofuse.OK).NodeId, "L2")
		})
	}
}

func TestPublishedCombinedLookupNegativeAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		proof  bool
		status int
	}{
		{name: "proven absent", proof: true, status: http.StatusNotFound},
		{name: "unproven source miss", status: http.StatusNotFound},
		{name: "source failure", status: http.StatusServiceUnavailable},
		{name: "legacy response", status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var combined atomic.Int32
			f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
				http.NotFound(w, req)
			}, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/v1/fs"+headMissTarget {
					replyCombined(t, w, req, false, combinedEntry("go", syscall.S_IFDIR|0o555, "bound_root", 0), nil, "")
					return
				}
				combined.Add(1)
				if tc.proof {
					w.Header().Set("X-Drive9-Binding-Path", headMissBinding)
					writeHeadMissProof(w, headMissLayer1, headMissTag1, tc.status)
				} else if tc.status == http.StatusOK {
					_, _ = w.Write([]byte(`{"entries":[]}`))
				} else {
					w.WriteHeader(tc.status)
				}
			})
			if tc.proof {
				f.lookupMissing(0)
				f.lookupMissing(0)
				f.expectProofCounts(0, 0)
			} else {
				f.lookupMissing(time.Second)
				f.expectProofCounts(1, 0)
			}
			if combined.Load() != 1 {
				t.Fatalf("target combined requests = %d, want 1", combined.Load())
			}
		})
	}
}

func TestPublishedCombinedLookupRechecksObservedBindingChange(t *testing.T) {
	var targets atomic.Int32
	f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
		t.Error("binding recheck fell back to HEAD")
		http.NotFound(w, req)
	}, func(f *headMissFixture, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/v1/fs"+headMissTarget {
			targets.Add(1)
			replyCombined(t, w, req, f.switched.Load(), combinedEntry("tool", syscall.S_IFREG|0o444, "bound_head_proof_l2", 2), nil, "")
			return
		}
		replyCombined(t, w, req, false, combinedEntry("go", syscall.S_IFDIR|0o555, "bound_root", 0), nil, "")
	})
	// The initial directory selection is L1. Only the newly observed L2
	// response should cause a binding GET when there is no local notification.
	f.switched.Store(true)
	f.expectOpenBytes(f.lookup(f.goDir, "tool", gofuse.OK).NodeId, "L2")
	f.expectProofCounts(0, 1)
	if targets.Load() != 2 {
		t.Fatalf("target combined lookups = %d, want conflicted selection and retry", targets.Load())
	}
}

func TestPublishedCombinedLookupCheckpointSurvivesContinuationTimeout(t *testing.T) {
	const payload = "prefix"
	var pages [5]atomic.Int32
	var posts atomic.Int32
	fifth := make(chan struct{})
	f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
		t.Error("verified prefix required a HEAD")
		http.NotFound(w, req)
	}, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost {
			posts.Add(1)
			var request struct{ Paths []string }
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
				t.Errorf("decode batch-read: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			rows := make([]client.BatchReadSmallResult, 0, len(request.Paths))
			for _, path := range request.Paths {
				rows = append(rows, client.BatchReadSmallResult{Path: path, Status: http.StatusOK,
					Data: []byte(payload), Size: int64(len(payload)), Revision: 2})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"results": rows})
			return
		}
		if req.URL.Path != "/v1/fs"+headMissBinding {
			t.Errorf("verified prefix required another lookup: %s", req.URL)
			http.NotFound(w, req)
			return
		}
		index := 0
		if raw := req.URL.Query().Get("after"); raw != "" {
			var err error
			index, err = strconv.Atoi(raw)
			if err != nil || index < 1 || index >= len(pages) {
				t.Errorf("invalid after=%q", raw)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		attempt := pages[index].Add(1)
		if index == 4 && attempt == 1 {
			close(fifth)
			<-req.Context().Done() // Expire the actual SDK page context.
			return
		}
		name, next := "tool", ""
		if index != 0 {
			name = "part" + strconv.Itoa(index)
		}
		if index+1 < len(pages) {
			next = strconv.Itoa(index + 1)
		}
		replyCombined(t, w, req, false, combinedEntry("go", syscall.S_IFDIR|0o555, "bound_root", 0),
			[]client.FileInfo{combinedEntry(name, syscall.S_IFREG|0o444, "bound_"+name, int64(len(payload)))}, next)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	h := f.header(f.goDir)
	var opened gofuse.OpenOut
	done := make(chan gofuse.Status, 1)
	go func() { done <- f.callbacks.OpenDir(ctx.Done(), &gofuse.OpenIn{InHeader: h}, &opened) }()
	select {
	case <-fifth:
	case <-ctx.Done():
		t.Fatal("fifth page did not start")
	}
	f.expectOpenBytes(f.lookup(f.goDir, "tool", gofuse.OK).NodeId, payload)
	if posts.Load() != 1 {
		t.Fatalf("batch requests while later page was held = %d, want 1", posts.Load())
	}
	select {
	case st := <-done:
		if st != gofuse.OK || opened.Fh == 0 {
			t.Fatalf("OPENDIR after continuation retry=%v (fh=%d)", st, opened.Fh)
		}
	case <-ctx.Done():
		t.Fatal("continuation was not retried within budget")
	}
	f.readCombinedDirHandle(h, opened.Fh, []string{".", "..", "part1", "part2", "part3", "part4", "tool"})
	for i, want := range []int32{1, 1, 1, 1, 2} {
		if got := pages[i].Load(); got != want {
			t.Errorf("page %d requested %d times, want %d", i+1, got, want)
		}
	}
	if f.heads.Load() != 0 || f.gets.Load() != 0 || f.lists.Load() != 0 || f.bindings.Load() != 3 {
		t.Fatalf("HEAD=%d data GET=%d legacy LIST=%d binding GET=%d, want 0/0/0/3",
			f.heads.Load(), f.gets.Load(), f.lists.Load(), f.bindings.Load())
	}
}

func TestPublishedCombinedLookupDirectoryTakenOverDuringContinuation(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	reached := sync.OnceFunc(func() { close(entered) })
	f := newHeadMissFixture(t, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
		t.Error("directory lookup unexpectedly sent HEAD")
		http.NotFound(w, req)
	}, func(_ *headMissFixture, w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/v1/fs"+headMissTarget {
			replyCombined(t, w, req, false, combinedEntry("go", syscall.S_IFDIR|0o555, "bound_root", 0), nil, "")
			return
		}
		entry := combinedEntry("tool", syscall.S_IFDIR|0o555, "bound_remote_dir", 0)
		if req.URL.Query().Get("after") == "" {
			replyCombined(t, w, req, false, entry,
				[]client.FileInfo{combinedEntry("remote-first", syscall.S_IFREG|0o444, "bound_first", 5)}, combinedCursor)
			return
		}
		reached()
		select {
		case <-resume:
		case <-req.Context().Done():
			return
		}
		replyCombined(t, w, req, false, entry,
			[]client.FileInfo{combinedEntry("remote-tail", syscall.S_IFREG|0o444, "bound_tail", 5)}, "")
	})
	defer release()
	ino := f.lookup(f.goDir, "tool", gofuse.OK).NodeId
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	h := f.header(ino)
	var opened gofuse.OpenOut
	done := make(chan gofuse.Status, 1)
	go func() { done <- f.callbacks.OpenDir(ctx.Done(), &gofuse.OpenIn{InHeader: h}, &opened) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("remote continuation did not start")
	}
	if err := f.backing.Mkdir(headMissTarget, 0o755); err != nil {
		t.Fatal(err)
	}
	file, err := f.backing.OpenFile(headMissTarget+"/local", syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(file, "local")
	if closeErr := file.Close(); err != nil || closeErr != nil {
		t.Fatalf("create backing child: write=%v close=%v", err, closeErr)
	}
	f.ownsLocal.Store(true)
	release()
	select {
	case st := <-done:
		if st != gofuse.OK || opened.Fh == 0 {
			t.Fatalf("OPENDIR after local takeover=%v (fh=%d)", st, opened.Fh)
		}
	case <-ctx.Done():
		t.Fatal("OPENDIR did not return")
	}
	f.readCombinedDirHandle(h, opened.Fh, []string{".", "..", "local"})
	f.fs.viewMu.RLock()
	page := f.fs.publishedBatch.dirs[headMissTarget]
	f.fs.viewMu.RUnlock()
	if page != nil && page.complete {
		t.Fatal("late remote continuation published a complete directory after local takeover")
	}
}
