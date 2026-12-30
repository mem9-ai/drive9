package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

func pinFixture(t *testing.T, cfg func(*Config)) (*FS, *fullCountingFS) {
	t.Helper()
	e := candidateEntry(2, 4)
	e.Attr.Mode = 0644
	c, b := newCandidateCache(t, []inofs.DirEntry{e}, cfg)
	seedPinFile(t, b, 2, []byte("data"))
	c.data.put(2, 0, 2, 4, []byte("data"), time.Now())
	return c, b
}
func seedPinFile(t *testing.T, b *fullCountingFS, ino uint64, content []byte) {
	t.Helper()
	ctx := t.Context()
	a, f, err := b.mem.Create(ctx, 1, fmt.Sprint(ino), 0644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil || a.Ino != ino {
		t.Fatal("create", a, err)
	}
	if n, err := f.WriteAt(ctx, 0, content); err != nil || n != len(content) {
		t.Fatal(n, err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatal(err)
	}
}
func openPinFile(t *testing.T, c *FS, ino uint64) *cachedFile {
	t.Helper()
	f, err := c.Open(t.Context(), ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Release(context.Background()) })
	return f.(*cachedFile)
}
func checkPinRead(t *testing.T, f inofs.File, want string) {
	t.Helper()
	buf := bytes.Repeat([]byte{'?'}, len(want)+1)
	n, err := f.ReadAt(t.Context(), 0, buf)
	if err != nil || n != len(want) || string(buf) != want+"?" {
		t.Fatalf("n=%d err=%v got=%q expected %q", n, err, buf, want)
	}
}

func TestPublishedPinBudget(t *testing.T) {
	for _, mode := range []membudget.Mode{membudget.ModeEnforce, membudget.ModeWarn, "off"} {
		for _, action := range []string{"evict", "reset", "replace", "release", "stop"} {
			t.Run(string(mode)+"/"+action, func(t *testing.T) {
				var budget *membudget.Budget
				if mode != "off" {
					limit := int64(8)
					if mode == membudget.ModeWarn {
						limit = 3
					}
					budget = membudget.New(limit, mode, nil)
				}
				c, b := pinFixture(t, func(cfg *Config) { cfg.Budget = budget; cfg.MaxDataBytes = 8 })
				d := c.data
				f, g := openPinFile(t, c, 2), openPinFile(t, c, 2)
				block := f.block
				if block == nil || block != g.block || block.users != 2 || block.buf.refs.Load() != 1 {
					t.Fatal("expected one shared block")
				}
				buf := block.buf
				check := func(resident, detached int64) {
					t.Helper()
					if d.usedBytes != resident || d.detachedBytes != detached || (budget != nil && budget.UsedBy(membudget.ClassReadCache) != resident+detached) {
						t.Fatalf("resident=%d detached=%d charge=%d expected %d/%d", d.usedBytes, d.detachedBytes, budget.Used(), resident, detached)
					}
				}
				check(4, 0)
				ctx := t.Context()
				if action == "release" {
					for _, fd := range []*cachedFile{f, g} {
						if err := fd.Release(ctx); err != nil {
							t.Fatal(err)
						}
						check(4, 0)
					}
					if d.reclaim(4) != 4 || buf.refs.Load() != 0 {
						t.Fatal("release before eviction")
					}
					check(0, 0)
					return
				}
				switch action {
				case "reset":
					d.resetL1()
				case "stop":
					if err := c.Stop(ctx); err != nil {
						t.Fatal(err)
					}
				case "replace":
					d.put(2, 0, 2, 4, []byte("next"), time.Now())
				case "evict":
					if d.reclaim(4) != 0 {
						t.Fatal("reported held bytes as freed")
					}
				}
				if block.inoElem != nil || buf.refs.Load() != 1 || block.users != 2 {
					t.Fatal("detached block not protected")
				}
				resident := int64(0)
				if action == "replace" {
					resident = 4
				}
				check(resident, 4)
				checkPinRead(t, f, "data")
				if err := f.Release(ctx); err != nil {
					t.Fatal(err)
				}
				check(resident, 4)
				if action == "replace" {
					newer := openPinFile(t, c, 2)
					if newer.block == nil || newer.block == block {
						t.Fatal("same key must be a new instance")
					}
					checkPinRead(t, newer, "next")
					if err := newer.Release(ctx); err != nil {
						t.Fatal(err)
					}
				}
				checkPinRead(t, g, "data")
				if err := g.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if err := g.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if block.buf != nil || buf.refs.Load() != 0 || b.readAts.Load() != 0 {
					t.Fatal("unexpected retain or fallback")
				}
				check(resident, 0)
				if err := c.Stop(ctx); err != nil {
					t.Fatal(err)
				}
				check(0, 0)
			})
		}
	}
}

func TestPublishedPinCapacity(t *testing.T) {
	for _, mode := range []membudget.Mode{membudget.ModeEnforce, membudget.ModeWarn, "off"} {
		t.Run(string(mode), func(t *testing.T) {
			var budget *membudget.Budget
			if mode != "off" {
				budget = membudget.New(8, mode, nil)
			}
			c, _ := pinFixture(t, func(cfg *Config) { cfg.MaxDataBytes = 8; cfg.Budget = budget })
			f := openPinFile(t, c, 2)
			d := c.data
			d.put(3, 0, 2, 4, []byte("free"), time.Now())
			if d.reclaim(4) != 4 || d.detachedBytes != 4 || d.usedBytes != 0 || d.lru.Len() != 0 {
				t.Fatal("eviction failed to skip a held block")
			}
			d.put(2, 0, 2, 4, []byte("next"), time.Now())
			next := openPinFile(t, c, 2)
			d.put(4, 0, 2, 4, []byte("full"), time.Now())
			if d.hasBlock(4, 0) || d.usedBytes+d.detachedBytes != 8 || budget != nil && budget.Used() != 8 {
				t.Fatal("resident+detached cap exceeded")
			}
			checkPinRead(t, f, "data")
			checkPinRead(t, next, "next")
			if err := next.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := f.Release(t.Context()); err != nil {
				t.Fatal(err)
			}
			d.put(4, 0, 2, 4, []byte("back"), time.Now())
			if !d.hasBlock(4, 0) || d.detachedBytes != 0 {
				t.Fatal("space not returned")
			}
		})
	}
}

type failedPinRelease struct {
	inofs.File
	calls int
}

func (f *failedPinRelease) Release(ctx context.Context) error {
	f.calls++
	if err := f.File.Release(ctx); err != nil {
		return err
	}
	return inofs.ErrStale
}

type holdPinRead struct {
	context.Context
	pause func()
}

func (c holdPinRead) Err() error { c.pause(); return c.Context.Err() }

func TestPublishedPinReadRelease(t *testing.T) {
	budget := membudget.New(4, membudget.ModeEnforce, nil)
	c, _ := pinFixture(t, func(cfg *Config) { cfg.Budget = budget })
	f := openPinFile(t, c, 2)
	inner := &failedPinRelease{File: f.inner}
	f.inner = inner
	ctx := t.Context()
	if n, err := f.ReadAt(ctx, -1, nil); n != 0 || !errors.Is(err, inofs.ErrInvalid) {
		t.Error("negative offset", n, err)
	}
	if n, err := f.ReadAt(ctx, 0, nil); n != 0 || err != nil {
		t.Error("empty", n, err)
	}
	if n, err := f.ReadAt(ctx, 4, make([]byte, 1)); n != 0 || err != nil {
		t.Error("EOF", n, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if n, err := f.ReadAt(canceled, 0, make([]byte, 1)); n != 0 || !errors.Is(err, context.Canceled) {
		t.Error("cancel", n, err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	blocked := holdPinRead{ctx, sync.OnceFunc(func() { close(entered); <-release })}
	done := make(chan error, 1)
	go func() {
		dst := []byte("????")
		n, err := f.ReadAt(blocked, 2, dst)
		if n != 2 || string(dst) != "ta??" {
			err = fmt.Errorf("wrong copy n=%d bytes=%q err=%v", n, dst, err)
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("read not entered")
	}
	c.data.resetL1()
	if err := f.Release(ctx); !errors.Is(err, inofs.ErrStale) {
		t.Fatal("inner release not propagated", err)
	}
	if budget.Used() != 4 || c.data.detachedBytes != 4 {
		t.Fatal("release while copying freed content")
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx); err != nil || inner.calls != 1 || budget.Used() != 0 || c.data.detachedBytes != 0 {
		t.Fatal("release imbalance", err, inner.calls, budget.Used())
	}
}

func TestPublishedPinTTL(t *testing.T) {
	for _, kind := range []string{"Dir", "Attr", "Entry", "Negative", "Data"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entries := []inofs.DirEntry{candidateEntry(2, 4), candidateEntry(3, 50001)}
				for _, e := range entries {
					e.Attr.Mode = 0644
				}
				var batches int
				budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
				c, b := newCandidateCache(t, entries, func(cfg *Config) {
					cfg.DisableLookupDirPrefetch = true
					cfg.PreparePublishedPage = func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
						t.Fatal("expected full directory entry point")
						return inofs.DirPage{}, nil, inofs.ErrNoSys
					}
					cfg.Budget = budget
					switch kind {
					case "Dir":
						cfg.DirTTL = time.Second
					case "Attr":
						cfg.AttrTTL = time.Second
					case "Entry":
						cfg.EntryTTL = time.Second
						cfg.DirTTL = -1
					case "Negative":
						cfg.NegativeTTL = time.Second
						cfg.DirTTL = -1
					case "Data":
						cfg.DataTTL = time.Second
					}
					cfg.PublishedBatchRead = func(_ context.Context, files []inofs.PublishedRead, demand bool, emit func([]inofs.PublishedResult)) error {
						batches++
						if !demand || len(files) != 1 || files[0].Ino != 2 {
							t.Error("unexpected request", files)
						}
						emit([]inofs.PublishedResult{{PublishedRead: files[0], Data: []byte("data")}})
						return nil
					}
				})
				seedPinFile(t, b, 2, []byte("data"))
				large := bytes.Repeat([]byte("L"), 50001)
				seedPinFile(t, b, 3, large)
				c.Inner = &candidateListing{b, entries}
				var names []string
				b.onLookup = func(_ context.Context, _ uint64, name string) { names = append(names, name) }
				ctx := t.Context()
				early := openPinFile(t, c, 2)
				list := func() {
					t.Helper()
					if es, err := c.ReadDir(ctx, 1); err != nil || len(es) != 2 {
						t.Fatal("listing", err)
					}
				}
				list()
				h := c.data.published.byIno[2]
				if h == nil || early.block != nil {
					t.Fatal("initial hint/FD")
				}
				probe := func() {
					t.Helper()
					a, err := c.Lookup(ctx, 1, "2")
					if err != nil || a.Ino != 2 || a.Mode != 0644 {
						t.Fatal("permissions", a, err)
					}
					for range 2 {
						if _, err := c.Lookup(ctx, 1, "absent"); !errors.Is(err, inofs.ErrNotFound) {
							t.Fatal("negative", err)
						}
					}
				}
				probe()
				held := openPinFile(t, c, 2)
				big := openPinFile(t, c, 3)
				if held.block == nil || big.block != nil || batches != 1 {
					t.Fatal("unexpected FD admission")
				}
				checkPinRead(t, big, string(large))
				initialLookup := int64(0)
				if kind == "Entry" || kind == "Negative" {
					initialLookup = 1
				}
				if b.readDirs.Load() != 1 || b.lookups.Load() != initialLookup || b.getAttrs.Load() != 0 || b.readAts.Load() != 1 {
					t.Fatalf("before list=%d lookup=%d attr=%d read=%d", b.readDirs.Load(), b.lookups.Load(), b.getAttrs.Load(), b.readAts.Load())
				}
				time.Sleep(1100 * time.Millisecond)
				checkPinRead(t, held, "data")
				if batches != 1 || b.readAts.Load() != 1 || c.data.published.byIno[2] != h {
					t.Fatal("pin or hint expired with metadata")
				}
				probe()
				reopened := openPinFile(t, c, 2)
				checkPinRead(t, reopened, "data")
				checkPinRead(t, early, "data")
				checkPinRead(t, big, string(large))
				list()
				lists, attrs, lookups, plans, want := int64(1), int64(0), initialLookup, int64(1), 1
				switch kind {
				case "Dir":
					// An absent name is proved by the listing, not stored as its own negative.
					lookups++
					lists++
				case "Attr":
					attrs++
				case "Entry", "Negative":
					lookups++
					lists++
				case "Data":
					plans++
					want++
				}
				expected := map[string][]string{"Dir": {"absent"}, "Negative": {"absent", "absent"}, "Entry": {"absent", "2"}}
				if !slices.Equal(names, expected[kind]) {
					t.Fatalf("unexpected lookups: %q", names)
				}
				t.Logf("%s TTL list=%d lookup=%d getattr=%d batch=%d single=%d", kind, b.readDirs.Load(), b.lookups.Load(), b.getAttrs.Load(), batches, b.readAts.Load())
				if b.readDirs.Load() != lists || b.getAttrs.Load() != attrs || b.lookups.Load() != lookups || b.readAts.Load() != plans || batches != want {
					t.Fatal("unexpected expiry behavior")
				}
				if reopened.block == nil || (held.block == reopened.block) != (kind != "Data") || c.data.published.byIno[2] != h {
					t.Fatal("wrong block instance or hint")
				}
				for _, fd := range []*cachedFile{early, held, big, reopened} {
					if err := fd.Release(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if err := c.Stop(ctx); err != nil || budget.Used() != 0 {
					t.Fatal(err, budget.Used())
				}
			})
		})
	}
}

func TestPublishedPinFinalValidation(t *testing.T) {
	budget := membudget.New(1024, membudget.ModeEnforce, nil)
	c, b := pinFixture(t, func(cfg *Config) { cfg.Budget = budget })
	d := c.data
	old := d.blocks[blockKey{ino: 2}].Value.(*cachedBlock)
	snapshot := c.cfg.PublishedSnapshot
	advanced := false
	c.cfg.PublishedSnapshot = func(ino uint64) (string, inofs.Attr, bool) {
		id, a, ok := snapshot(ino)
		if !advanced && old.users > 0 {
			advanced = true
			a.Revision = 7
			c.RefreshPublished(a)
			d.put(2, 0, 7, 4, []byte("new!"), time.Now())
		}
		if advanced {
			a.Revision = 7
		}
		return id, a, ok
	}
	f := openPinFile(t, c, 2)
	checkPinRead(t, f, "new!")
	if !advanced || old.buf != nil || old.users != 0 || d.detachedBytes != 0 || budget.Used() != 4 || b.readAts.Load() != 0 {
		t.Fatal("stale tentative pin or replacement dropped")
	}
}

func TestPublishedPinGlobalBudgetIsolation(t *testing.T) {
	b := membudget.New(8, membudget.ModeEnforce, nil)
	c, back := pinFixture(t, func(cfg *Config) { cfg.Budget = b })
	held := openPinFile(t, c, 2)
	other, otherBack := pinFixture(t, func(cfg *Config) { cfg.Budget = b })
	twin := openPinFile(t, other, 2)
	if err := b.Acquire(membudget.ClassWriteBuffer, 1); !errors.Is(err, membudget.ErrExceeded) || b.Used() != 8 {
		t.Fatal("reclaimed a held block", err)
	}
	checkPinRead(t, held, "data")
	checkPinRead(t, twin, "data")
	denied := openPinFile(t, c, 2)
	if denied.block != nil {
		t.Fatal("pinned a detached block")
	}
	checkPinRead(t, denied, "data")
	if back.readAts.Load() != 1 || otherBack.readAts.Load() != 0 || b.Used() != 8 || b.Refusals() == 0 {
		t.Fatal("fallback crossed cache budget")
	}
	if err := held.Release(t.Context()); err != nil || b.Used() != 4 {
		t.Fatal("first target", err, b.Used())
	}
	if err := c.Stop(t.Context()); err != nil || b.Used() != 4 {
		t.Fatal("second target over-release", err, b.Used())
	}
	checkPinRead(t, twin, "data")
	if err := twin.Release(t.Context()); err != nil || b.Used() != 0 {
		t.Fatal("release", err, b.Used())
	}
}

func TestPublishedPinSharedMainReclaim(t *testing.T) {
	b := membudget.New(8, membudget.ModeEnforce, nil)
	c, _ := pinFixture(t, func(cfg *Config) { cfg.Budget = b })
	pinned := openPinFile(t, c, 2)
	main := New(newCountingFS(), Config{Budget: b})
	defer func() { _ = main.Stop(t.Context()) }()
	main.data.put(2, 0, 2, 4, []byte("main"), time.Now())
	if b.Used() != 8 {
		t.Fatal("incorrect initial budget")
	}
	if err := b.Acquire(membudget.ClassWriteBuffer, 4); err != nil {
		t.Fatal(err)
	}
	if c.data.detachedBytes != 4 || main.data.hasBlock(2, 0) || b.UsedBy(membudget.ClassReadCache) != 4 {
		t.Fatal("false pinned reclaim or unvisited Main")
	}
	checkPinRead(t, pinned, "data")
	b.Release(membudget.ClassWriteBuffer, 4)
	main.data.put(2, 0, 2, 4, []byte("main"), time.Now())
	if err := pinned.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if data, hit, _ := main.data.get(2, 0, 2, time.Now()); !hit || string(data) != "main" || b.Used() != 4 {
		t.Fatal("Main affected by Published close", b.Used())
	}
	if err := b.Acquire(membudget.ClassWriteBuffer, 8); err != nil {
		t.Fatal(err)
	}
	b.Release(membudget.ClassWriteBuffer, 8)
	if b.Used() != 0 {
		t.Fatal("Main reclaimer removed")
	}
}

func TestPublishedPinRefreshPastLimit(t *testing.T) {
	old := candidateEntry(2, 1024)
	c, b := newCandidateCache(t, []inofs.DirEntry{old}, func(cfg *Config) { cfg.PrefetchMaxFileBytes = 1024 })
	content := bytes.Repeat([]byte("N"), 1300)
	seedPinFile(t, b, 2, content)
	original := c.cfg.PublishedSnapshot
	advanced := false
	c.cfg.PublishedSnapshot = func(ino uint64) (string, inofs.Attr, bool) {
		id, a, ok := original(ino)
		if !advanced {
			advanced = true
			old.Attr.Size, old.Attr.Revision = 1300, 7
			c.RefreshPublished(*old.Attr)
			c.data.put(2, 0, 7, 1300, content, time.Now())
		}
		return id, a, ok
	}
	block := c.pinPublished(2)
	if block != nil {
		t.Error("old eligibility pinned an oversized new file")
	}
	dst := make([]byte, 262145)
	if n, err := c.ReadAt(t.Context(), 2, 0, dst); err != nil || n != 1300 || !bytes.Equal(dst[:n], content) || b.readAts.Load() != 1 {
		t.Error("over-limit bypass", n, err, b.readAts.Load())
	}
	if freed := c.data.reclaim(1300); freed != 1300 || c.data.detachedBytes != 0 {
		t.Errorf("oversized block held: freed=%d detached=%d", freed, c.data.detachedBytes)
	}
}
