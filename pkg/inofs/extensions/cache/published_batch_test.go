package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

func TestDemandMainCacheControl(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		for _, active := range []bool{false, true} {
			t.Run(fmt.Sprintf("exclusive=%v/active=%v", exclusive, active), func(t *testing.T) {
				ctx := t.Context()
				b := newCountingFS()
				a, f, err := b.mem.Create(ctx, inofs.RootIno, "f0001", 0644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteAt(ctx, 0, []byte("main")); err != nil {
					t.Fatal(err)
				}
				if err := f.Release(ctx); err != nil {
					t.Fatal(err)
				}
				c := New(b, Config{Exclusive: exclusive, PrefetchOnReadDir: &active, PrefetchMaxFiles: 32, PrefetchMaxFileBytes: 50000, PrefetchMaxBytes: 1048576, MaxDataBytes: 1 << 20, DiskCacheDir: t.TempDir(), DiskCacheMaxBytes: 4 << 20})
				defer func() { _ = c.Stop(context.Background()) }()
				cfg := c.cfg
				if c.data.published != nil || cfg.DemandSlots != nil {
					t.Fatal("Main enabled demand state")
				}
				if *cfg.PrefetchOnReadDir != active || cfg.PrefetchMaxFiles != 32 || cfg.PrefetchMaxFileBytes != 50000 || cfg.PrefetchMaxBytes != 1048576 || c.data.cfg.MaxDataBytes != 1<<20 || c.data.disk == nil || c.data.disk.maxBytes != 4<<20 {
					t.Fatal("effective cache limits changed")
				}
				if _, err := c.ReadDir(ctx, inofs.RootIno); err != nil {
					t.Fatal(err)
				}
				c.bgWG.Wait()
				var batches int64
				if active {
					batches = 1
				}
				check := func(stage string, reads int64) {
					t.Helper()
					t.Logf("%s: readdir=%d batch=%d single=%d", stage, b.readDirs.Load(), b.batchReads.Load(), b.readAts.Load())
					if b.readDirs.Load() != 1 || b.batchReads.Load() != batches || b.readAts.Load() != reads {
						t.Fatalf("unexpected Main requests at %s", stage)
					}
				}
				check("list", 0)
				f, err = c.Open(ctx, a.Ino, 0)
				if err != nil {
					t.Fatal(err)
				}
				check("open", 0)
				buf := make([]byte, 4)
				if n, err := f.ReadAt(ctx, 0, buf); err != nil || n != 4 || string(buf) != "main" {
					t.Fatalf("read n=%d err=%v", n, err)
				}
				if err := f.Release(ctx); err != nil {
					t.Fatal(err)
				}
				c.bgWG.Wait()
				check("release", 1-batches)
			})
		}
	}
}

func TestPublishedNameOnlyDoesNotRenewPermissions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		b := newFullCountingFS()
		a, f, err := b.mem.Create(ctx, 1, "x", 0644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatal(err)
		}
		c := New(b, Config{Exclusive: true, AttrTTL: time.Second, PreparePublishedPage: func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
			return inofs.DirPage{NextCursor: ""}, func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
				return inofs.DirPage{Entries: []inofs.DirEntry{{Ino: a.Ino, Kind: a.Kind, Name: "x"}}}, nil
			}, nil
		}})
		defer func() { _ = c.Stop(context.Background()) }()
		if _, err := c.Lookup(ctx, 1, "x"); err != nil {
			t.Fatal(err)
		}
		mode := uint32(0200)
		if _, err := b.mem.SetAttr(ctx, a.Ino, inofs.SetAttrRequest{Mode: &mode}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(700 * time.Millisecond)
		if _, err := c.ReadDirPage(ctx, 1, "", 128); err != nil {
			t.Fatal(err)
		}
		if got, err := c.GetAttr(ctx, a.Ino); err != nil || got.Mode != 0644 || b.getAttrs.Load() != 0 {
			t.Fatal("unexpected early revalidation", got, err)
		}
		time.Sleep(400 * time.Millisecond)
		if got, err := c.GetAttr(ctx, a.Ino); err != nil || got.Mode != 0200 || b.getAttrs.Load() != 1 {
			t.Fatal("permissions renewed by name", got, err)
		}
		synctest.Wait()
		if b.batchReads.Load() != 0 {
			t.Fatal("name triggered prefetch")
		}
	})
}

func candidateEntry(ino uint64, size int64) inofs.DirEntry {
	a := inofs.Attr{Ino: ino, Kind: inofs.KindRegular, Size: size, Revision: 2, StorageType: "db9", ContentLayout: "single"}
	return inofs.DirEntry{Ino: ino, Name: fmt.Sprint(ino), Kind: a.Kind, Attr: &a}
}

func newCandidateCache(t *testing.T, entries []inofs.DirEntry, mutate func(*Config)) (*FS, *fullCountingFS) {
	t.Helper()
	b := newFullCountingFS()
	off := false
	attrs := make(map[uint64]*inofs.Attr)
	for _, e := range entries {
		attrs[e.Ino] = e.Attr
	}
	cfg := Config{Exclusive: true, PrefetchOnReadDir: &off, PrefetchMaxFiles: 32, PrefetchMaxFileBytes: 50000, PrefetchMaxBytes: 1048576, MaxDataBytes: 1 << 20, BlockSize: 64 << 10, ParallelReadConcurrency: 2,
		PublishedBatchRead: func(context.Context, []inofs.PublishedRead, bool, func([]inofs.PublishedResult)) error {
			t.Error("unexpected batch request while indexing")
			return inofs.ErrNoSys
		},
		PublishedSnapshot: func(ino uint64) (string, inofs.Attr, bool) {
			if a := attrs[ino]; a != nil {
				return fmt.Sprint(ino), *a, true
			}
			return "", inofs.Attr{}, false
		}, DemandSlots: make(chan struct{}, 4)}
	if mutate != nil {
		mutate(&cfg)
	}
	c := New(b, cfg)
	t.Cleanup(func() {
		if err := c.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return c, b
}

func TestPublishedCandidateGroups(t *testing.T) {
	for _, tc := range []struct{ n, groups, last int }{{0, 0, 0}, {96, 3, 32}, {417, 14, 1}, {781, 25, 12}} {
		t.Run(fmt.Sprint(tc.n), func(t *testing.T) {
			var entries []inofs.DirEntry
			for i := 1; i <= tc.n; i++ {
				entries = append(entries, candidateEntry(uint64(i+1), 1024))
			}
			if tc.n == 781 {
				entries[780] = candidateEntry(782, 50001)
			}
			c, b := newCandidateCache(t, entries, nil)
			if cfg := c.cfg; *cfg.PrefetchOnReadDir || cfg.PrefetchMaxFiles != 32 || cfg.PrefetchMaxFileBytes != 50000 || cfg.PrefetchMaxBytes != 1048576 {
				t.Fatal("wrong fixture limits")
			}
			for range 2 {
				for start := 0; start < tc.n; start += 128 {
					c.rememberPublished(entries[start:min(start+128, tc.n)], c.cacheGen.Load())
				}
				idx := c.data.published
				if idx == nil || idx.groups.Len() != tc.groups {
					t.Fatal("incorrect group count")
				}
				if tc.n == 0 {
					if idx.used != 0 || len(idx.byIno) != 0 {
						t.Fatal("empty listing allocated hints")
					}
					continue
				}
				if len(idx.byIno) != (tc.groups-1)*32+tc.last {
					t.Fatalf("members=%d", len(idx.byIno))
				}
				n := 0
				for el := idx.groups.Front(); el != nil; el = el.Next() {
					g := el.Value.(*publishedGroup)
					want := 32
					if el.Next() == nil {
						want = tc.last
					}
					if len(g.files) != want {
						t.Fatalf("group at %d: %d files", n, len(g.files))
					}
					for _, f := range g.files {
						n++
						if f.Ino != uint64(n+1) || f.NodeID != fmt.Sprint(n+1) || idx.byIno[f.Ino].group != g {
							t.Fatalf("member %d: %+v", n, f)
						}
					}
				}
			}
			if b.readAts.Load() != 0 || b.batchReads.Load() != 0 || len(c.cfg.DemandSlots) > 0 {
				t.Fatal("grouping issued reads")
			}
		})
	}
}

func TestPublishedCandidateLimits(t *testing.T) {
	entries := []inofs.DirEntry{candidateEntry(2, 10), candidateEntry(2, 10), candidateEntry(3, 10), candidateEntry(4, 50), candidateEntry(5, 0), candidateEntry(6, 51)}
	for i := uint64(7); i <= 17; i++ {
		e := candidateEntry(i, 1)
		switch i {
		case 7:
			e.Attr.StorageType = "s3"
		case 8:
			e.Attr.ContentLayout = "extent"
		case 9:
			e.Attr.Kind = inofs.KindSymlink
		case 10:
			e.Attr.Kind = inofs.KindDir
		case 11:
			e.Attr.Virtual = true
		case 12:
			e.Attr.Revision = 0
		case 13:
			e.Attr.Size = -1
		case 14:
			e.Attr.Kind = inofs.KindFifo
		case 15:
			e.Attr.StorageType = ""
		case 16:
			e.Attr.ContentLayout = ""
		case 17:
			e.Attr = nil
		}
		entries = append(entries, e)
	}
	c, _ := newCandidateCache(t, entries, func(cfg *Config) { cfg.PrefetchMaxBytes = 100; cfg.MaxFileSize = 50 })
	c.rememberPublished(entries, c.cacheGen.Load())
	p := c.data.published
	if len(p.byIno) != 4 || p.groups.Len() != 2 || p.byIno[2].group != p.byIno[3].group || p.byIno[4].group != p.byIno[5].group || p.byIno[2].group == p.byIno[4].group {
		t.Fatalf("groups=%d hints=%+v", p.groups.Len(), p.byIno)
	}
	c.rememberPublished(entries, 0)
	if len(p.byIno) != 4 {
		t.Fatal("stale generation changed hints")
	}
	for _, test := range []struct {
		files    int
		size     int64
		expected int
	}{{200, 1, 128}, {128, 50000, 20}, {128, 50001, 0}} {
		var many []inofs.DirEntry
		for i := range 150 {
			many = append(many, candidateEntry(uint64(10+i), test.size))
		}
		c, _ := newCandidateCache(t, many, func(cfg *Config) {
			cfg.PrefetchMaxFiles = test.files
			cfg.PrefetchMaxBytes = 4 << 20
			cfg.PrefetchMaxFileBytes = 100000
		})
		c.rememberPublished(many, c.cacheGen.Load())
		if test.expected == 0 {
			if len(c.data.published.byIno) != 0 {
				t.Fatal("oversized file eligible")
			}
		} else if n := len(c.data.published.byIno[10].group.files); n != test.expected {
			t.Fatalf("group=%d want %d", n, test.expected)
		}
	}
}

type candidateListing struct {
	*fullCountingFS
	entries []inofs.DirEntry
}

func (b *candidateListing) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	b.readDirs.Add(1)
	return b.entries, ctx.Err()
}

func TestPublishedCandidateDirectorySources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries := []inofs.DirEntry{candidateEntry(2, 10), candidateEntry(3, 10), candidateEntry(4, 10)}
		c, b := newCandidateCache(t, entries, func(cfg *Config) { cfg.DirTTL = time.Second; cfg.AttrTTL = time.Second })
		c.Inner = &candidateListing{b, entries}
		ctx := t.Context()
		for _, name := range []string{"missing-a", "missing-b"} {
			if _, err := c.Lookup(ctx, 1, name); err == nil {
				t.Fatal("expected miss")
			}
		}
		synctest.Wait()
		p := c.data.published
		check := func(groups, members int, lists int64) {
			t.Helper()
			if p.groups.Len() != groups || len(p.byIno) != members || b.readDirs.Load() != lists || b.batchReads.Load() != 0 || b.readAts.Load() != 0 {
				t.Fatalf("groups=%d members=%d list=%d content=%d,%d", p.groups.Len(), len(p.byIno), b.readDirs.Load(), b.batchReads.Load(), b.readAts.Load())
			}
		}
		check(1, 3, 1)
		c.data.removeGroupLocked(p.byIno[2].group)
		if _, err := c.ReadDir(ctx, 1); err != nil {
			t.Fatal(err)
		}
		check(1, 3, 1)
		c.data.removeGroupLocked(p.byIno[2].group)
		page, accept, err := c.PreparePublishedPage(ctx, 1, "", 2)
		if err != nil || accept == nil || page.NextCursor == "" {
			t.Fatal(err)
		}
		check(0, 0, 1)
		if _, err := accept(false, nil); err != nil {
			t.Fatal(err)
		}
		check(0, 0, 1)
		if _, err := accept(true, nil); err != nil {
			t.Fatal(err)
		}
		check(1, 2, 1)
		time.Sleep(2 * time.Second)
		check(1, 2, 1)
		if _, ok := c.meta.getAttr(2, time.Now()); ok {
			t.Fatal("hint extended attribute TTL")
		}
		rest, err := c.ReadDirPage(ctx, 1, page.NextCursor, 2)
		if err != nil || len(rest.Entries) != 1 || rest.Entries[0].Ino != 4 {
			t.Fatalf("refresh %+v %v", rest, err)
		}
		check(2, 3, 2)
		c.data.removeGroupLocked(p.byIno[2].group)
		c.data.removeGroupLocked(p.byIno[4].group)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := c.ReadDir(canceled, 1); err == nil {
			t.Fatal("canceled cached listing accepted")
		}
		check(0, 0, 2)
	})
}

func TestPublishedCandidateBudgetAndRetirement(t *testing.T) {
	for _, mode := range []membudget.Mode{membudget.ModeWarn, membudget.ModeEnforce, "off"} {
		t.Run(string(mode), func(t *testing.T) {
			var budget *membudget.Budget
			if mode != "off" {
				budget = membudget.New(500, membudget.Mode(mode), nil)
			}
			entries := []inofs.DirEntry{candidateEntry(2, 1), candidateEntry(3, 1)}
			c, _ := newCandidateCache(t, entries, func(cfg *Config) { cfg.Budget = budget; cfg.PrefetchMaxFiles = 1 })
			p := c.data.published
			c.rememberPublished(entries, c.cacheGen.Load())
			count := 2
			if mode == membudget.ModeEnforce {
				count = 1
			}
			check := func(groups int, bytes int64) {
				t.Helper()
				if p.groups.Len() != groups || p.used != bytes || len(p.byIno) != groups || len(p.byID) != groups {
					t.Fatalf("resident=%d used=%d links=%d,%d", p.groups.Len(), p.used, len(p.byIno), len(p.byID))
				}
				if budget != nil && budget.UsedBy(membudget.ClassInodeTable) != bytes {
					t.Fatalf("charged=%d want=%d", budget.UsedBy(membudget.ClassInodeTable), bytes)
				}
			}
			check(count, int64(count)*257)
			if mode == membudget.ModeEnforce && budget.Refusals() != 1 {
				t.Fatal("missing refusal")
			}
			if mode == membudget.ModeWarn && budget.Overruns() != 1 {
				t.Fatal("warning not counted")
			}
			g := p.byIno[2].group
			g.refs++
			c.data.removeGroupLocked(g)
			check(count-1, int64(count)*257)
			c.data.releaseGroupLocked(g)
			check(count-1, int64(count-1)*257)
			c.rememberPublished(entries[:1], c.cacheGen.Load())
			check(count, int64(count)*257)
			if err := c.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			check(0, 0)
			c.rememberPublished(entries, c.cacheGen.Load())
			check(0, 0)
		})
	}
}

func TestPublishedCandidateFIFO(t *testing.T) {
	b := membudget.New(1<<20, membudget.ModeWarn, nil)
	c, _ := newCandidateCache(t, nil, func(cfg *Config) {
		cfg.Budget = b
		cfg.PublishedSnapshot = func(ino uint64) (string, inofs.Attr, bool) {
			n := 1024
			if ino == 2 {
				n = publishedIndexLimit
			}
			return fmt.Sprint(ino) + strings.Repeat("x", n), *candidateEntry(ino, 1).Attr, true
		}
	})
	p := c.data.published
	c.rememberPublished([]inofs.DirEntry{candidateEntry(2, 1)}, c.cacheGen.Load())
	if p.used != 0 || p.groups.Len() != 0 {
		t.Fatal("oversized group admitted")
	}
	c.data.put(3, 0, 2, 1, []byte("X"), time.Now())
	var cost int64
	for i := uint64(3); i < 9000; i++ {
		c.rememberPublished([]inofs.DirEntry{candidateEntry(i, 1)}, c.cacheGen.Load())
		if p.used > publishedIndexLimit || p.used != b.UsedBy(membudget.ClassInodeTable) {
			t.Fatalf("budget after %d: %d", i, p.used)
		}
	}
	if p.byIno[3] != nil || p.byIno[8999] == nil {
		t.Fatal("expected oldest group evicted")
	}
	var prev uint64
	for el := p.groups.Front(); el != nil; el = el.Next() {
		g := el.Value.(*publishedGroup)
		f := g.files[0]
		cost += 256 + int64(len(f.NodeID))
		if f.Ino <= prev || p.byIno[f.Ino].group != g || p.byID[f.NodeID] != f.Ino {
			t.Fatal("invalid group association")
		}
		prev = f.Ino
	}
	if cost != p.used || len(p.byIno) != len(p.byID) || len(p.byID) != p.groups.Len() {
		t.Fatal("mismatched reservations")
	}
	if data, hit, _ := c.data.get(3, 0, 2, time.Now()); !hit || string(data) != "X" {
		t.Fatal("index eviction dropped content")
	}
	if err := c.Stop(t.Context()); err != nil || b.Used() != 0 {
		t.Fatalf("stop %v, used=%d", err, b.Used())
	}
}

func TestPublishedCandidateReplacement(t *testing.T) {
	entries := []inofs.DirEntry{candidateEntry(2, 2), candidateEntry(3, 3)}
	c, _ := newCandidateCache(t, entries, nil)
	p := c.data.published
	c.rememberPublished(entries, 1)
	g := p.byIno[2].group
	entries[0].Attr.Revision = 7
	c.rememberPublished(entries, 1)
	newer := p.byIno[2].group
	if newer == g || p.byIno[3].group != g || g.live != 1 {
		t.Fatal("identity replacement detached a sibling")
	}
	c.rememberPublished([]inofs.DirEntry{candidateEntry(2, 2)}, 1)
	if p.byIno[2].group != newer {
		t.Fatal("stale listing replaced new identity")
	}
	c.data.removeGroupLocked(g)
	if p.byIno[2].group != newer || p.used != newer.cost {
		t.Fatal("old group removed new hint")
	}
	c.data.forgetPublishedLocked(2)
	if p.used != 0 || p.groups.Len() != 0 || len(p.byID) != 0 {
		t.Fatal("empty group not reclaimed")
	}
	disabled, _ := newCandidateCache(t, entries, func(cfg *Config) { cfg.MaxDataBytes = -1 })
	if disabled.data.published != nil {
		t.Fatal("disabled cache allocated index")
	}
}

func TestPublishedCandidateDuplicatesAndInvalidation(t *testing.T) {
	entries := []inofs.DirEntry{candidateEntry(2, 1), candidateEntry(3, 1), candidateEntry(4, 1), candidateEntry(2, 1), candidateEntry(5, 1)}
	c, _ := newCandidateCache(t, entries, func(cfg *Config) { cfg.PrefetchMaxFiles = 2 })
	c.rememberPublished(entries, 1)
	p := c.data.published
	if p.groups.Len() != 2 || len(p.byIno) != 4 || p.byIno[4].group != p.byIno[5].group {
		t.Fatalf("non-adjacent alias split the last group: %d", p.groups.Len())
	}
	c.data.invalidateInodeL1(2)
	if p.byIno[2] != nil || p.byIno[3] == nil || len(p.byID) != 3 {
		t.Fatal("version invalidation left stale ownership")
	}
	e := candidateEntry(2, 1)
	e.Attr.Revision = 7
	entries[0].Attr.Revision = 7
	entries[3].Attr.Revision = 7
	c.rememberPublished([]inofs.DirEntry{e}, 1)
	if h := p.byIno[2]; h == nil || h.group.files[h.at].Revision != 7 {
		t.Fatal("new version not reindexed")
	}
}

func TestPublishedCandidateEpochAndRemap(t *testing.T) {
	e := candidateEntry(2, 9)
	entered, release := make(chan struct{}), make(chan struct{})
	c, _ := newCandidateCache(t, nil, func(cfg *Config) {
		cfg.PublishedSnapshot = func(ino uint64) (string, inofs.Attr, bool) {
			if ino == 2 {
				close(entered)
				<-release
			}
			return "same", *candidateEntry(ino, 9).Attr, true
		}
	})
	done := make(chan struct{})
	go func() { c.rememberPublished([]inofs.DirEntry{e}, 1); close(done) }()
	<-entered
	c.data.bumpInodeReadGen(2)
	close(release)
	<-done
	p := c.data.published
	if len(p.byIno) != 0 || p.used != 0 {
		t.Fatal("late epoch installed")
	}
	for _, ino := range []uint64{3, 4} {
		c.rememberPublished([]inofs.DirEntry{candidateEntry(ino, 9)}, 1)
	}
	if p.groups.Len() != 1 || len(p.byIno) != 1 || p.byID["same"] != 4 || p.byIno[3] != nil || p.used != 260 {
		t.Fatal("remap left old group charged")
	}
}

func TestPublishedCandidateLateLocalRemap(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var old atomic.Bool
	old.Store(true)
	budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
	c, _ := newCandidateCache(t, nil, func(cfg *Config) {
		cfg.Budget = budget
		cfg.PublishedSnapshot = func(ino uint64) (string, inofs.Attr, bool) {
			if ino == 2 {
				if !old.Load() {
					return "", inofs.Attr{}, false
				}
				close(entered)
				<-release
			}
			return "same", *candidateEntry(ino, 9).Attr, true
		}
	})
	done := make(chan struct{})
	go func() { c.rememberPublished([]inofs.DirEntry{candidateEntry(2, 9)}, 1); close(done) }()
	<-entered
	old.Store(false)
	c.rememberPublished([]inofs.DirEntry{candidateEntry(4, 9)}, 1)
	close(release)
	<-done
	p := c.data.published
	if len(p.byIno) != 1 || p.byID["same"] != 4 || p.byIno[2] != nil || p.byIno[4] == nil || p.used != 260 || budget.UsedBy(membudget.ClassInodeTable) != 260 {
		t.Fatalf("late remap overwrote current hint: %+v used=%d", p.byID, p.used)
	}
}

type directoryReset struct{ reset func() }

func (p *directoryReset) RecordCacheHit(kind string, hit bool) {
	if kind == "dir" && !hit && p.reset != nil {
		p.reset()
		p.reset = nil
	}
}

func TestDemandMainDirectoryMissAfterReset(t *testing.T) {
	for _, paged := range []bool{false, true} {
		t.Run(fmt.Sprint(paged), func(t *testing.T) {
			ctx := t.Context()
			b := newFullCountingFS()
			_, f, err := b.mem.Create(ctx, 1, "x", 0644, uint32(os.O_CREATE|os.O_RDWR))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt(ctx, 0, []byte("x")); err != nil {
				t.Fatal(err)
			}
			if err := f.Release(ctx); err != nil {
				t.Fatal(err)
			}
			perf := &directoryReset{}
			c := New(b, Config{Perf: perf})
			defer func() { _ = c.Stop(context.Background()) }()
			perf.reset = func() { c.onEvent(inofs.CacheEvent{Kind: inofs.EventResetAll}) }
			for range 2 {
				if paged {
					_, err = c.ReadDirPage(ctx, 1, "", 10)
				} else {
					_, err = c.ReadDir(ctx, 1)
				}
				if err != nil {
					t.Fatal(err)
				}
				c.bgWG.Wait()
			}
			if got := b.readDirs.Load() + b.readDirPages.Load(); got != 1 || b.batchReads.Load() != 1 {
				t.Fatalf("Main lists=%d prefetch=%d", got, b.batchReads.Load())
			}
		})
	}
}

func TestPublishedCandidateExpiredCursorKeepsPageBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries := []inofs.DirEntry{candidateEntry(2, 1), candidateEntry(3, 1), candidateEntry(4, 1), candidateEntry(5, 1), candidateEntry(6, 1)}
		c, b := newCandidateCache(t, entries, func(cfg *Config) { cfg.DirTTL = time.Second })
		c.Inner = &candidateListing{b, entries}
		ctx := t.Context()
		if _, err := c.ReadDir(ctx, 1); err != nil {
			t.Fatal(err)
		}
		p := c.data.published
		c.data.removeGroupLocked(p.byIno[2].group)
		page, err := c.ReadDirPage(ctx, 1, "", 2)
		if err != nil || len(p.byIno) != 2 {
			t.Fatal("first page", err)
		}
		time.Sleep(2 * time.Second)
		next, accept, err := c.PreparePublishedPage(ctx, 1, page.NextCursor, 2)
		if err != nil || len(next.Entries) != 2 || len(p.byIno) != 2 || accept == nil {
			t.Fatalf("premature continuation: hints=%d err=%v", len(p.byIno), err)
		}
		if _, err := accept(true, nil); err != nil {
			t.Fatal(err)
		}
		if len(p.byIno) != 4 || p.byIno[6] != nil || len(p.byIno[4].group.files) != 2 {
			t.Fatal("group crossed page boundary")
		}
		if _, err := c.ReadDirPage(ctx, 1, next.NextCursor, 2); err != nil || len(p.byIno) != 5 || len(p.byIno[6].group.files) != 1 {
			t.Fatal("tail", err)
		}
	})
}

func TestPublishedPageEvidenceHeldThroughCommit(t *testing.T) {
	c, _ := newCandidateCache(t, nil, func(cfg *Config) {
		cfg.PreparePublishedPage = func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
			t.Fatal("unexpected page RPC")
			return inofs.DirPage{}, nil, inofs.ErrNoSys
		}
	})
	committed := false
	err := c.WithPublishedPage(1, func(check inofs.PublishedNameCheck) error {
		if !check("x", "id", *candidateEntry(2, 1).Attr) {
			t.Fatal("fresh entry rejected")
		}
		// A separate stream cannot replace the evidence after the last check.
		if c.meta.mu.TryLock() {
			c.meta.mu.Unlock()
			t.Fatal("unprotected interval before commit")
		}
		committed = true
		return nil
	})
	if err != nil || !committed || !c.meta.mu.TryLock() {
		t.Fatal("page commit", err)
	}
	c.meta.mu.Unlock()
}

func TestPublishedCandidateRequiresBatchEntry(t *testing.T) {
	c, _ := newCandidateCache(t, nil, func(cfg *Config) { cfg.PublishedBatchRead = nil })
	if c.data.published != nil {
		t.Fatal("allocated a demand index without a strict reader")
	}
}

func TestPublishedRefreshFencesOldResult(t *testing.T) {
	e := candidateEntry(2, 3)
	budget := membudget.New(1<<20, membudget.ModeEnforce, nil)
	c, _ := newCandidateCache(t, []inofs.DirEntry{e}, func(cfg *Config) { cfg.Budget = budget })
	d := c.data
	gen := c.cacheGen.Load()
	remember := func() (inofs.PublishedRead, inflightKey) {
		t.Helper()
		c.rememberPublished([]inofs.DirEntry{e}, gen)
		file, ok := c.publishedFile(2)
		if !ok || d.published.byIno[2] == nil {
			t.Fatal("missing hint")
		}
		return file, d.currentInflightKeyLocked(2, 0)
	}
	old, key := remember()
	c.meta.putAttrIfNewer(*e.Attr, time.Now())
	exp := c.meta.attrMap[2].Value.(*attrEntry).expiresAt
	c.installPublished(old, key, gen, []byte("old"), time.Now())
	buf, hit, _ := d.getRef(2, 0, 2, time.Now())
	if !hit {
		t.Fatal("missing initial block")
	}
	flight := &inflightFetch{done: make(chan struct{}), remaining: 2, published: &old}
	d.inflight[key] = flight
	leader, err := c.finishInflight(key, flight, buf, nil)
	if err != nil {
		t.Fatal(err)
	}
	leader.Release()
	e.Attr.Revision = 7
	c.RefreshPublished(*e.Attr)
	if d.published.byIno[2] != nil || budget.Used() != 0 || buf.refs.Load() != 1 || len(d.inflight) != 0 {
		t.Fatal("refresh left obsolete state", budget.Used(), buf.refs.Load())
	}
	item := c.meta.attrMap[2].Value.(*attrEntry)
	if item.attr.Revision != 7 || !item.expiresAt.Equal(exp) {
		t.Fatal("incorrect refresh of TTL/attributes")
	}
	next, nextKey := remember()
	if key == nextKey {
		t.Fatal("unchanged epoch")
	}
	c.installPublished(next, nextKey, gen, []byte("new"), time.Now())
	c.installPublished(old, key, gen, []byte("old"), time.Now())
	c.installPublished(old, nextKey, gen, []byte("old"), time.Now())
	c.installPublished(next, key, gen, []byte("bad"), time.Now())
	c.RefreshPublished(*candidateEntry(2, 3).Attr)
	wait, err := c.waitInflight(t.Context(), flight)
	wait, err = c.deliverBlock(t.Context(), key, flight, wait, err)
	if wait != nil || !errors.Is(err, inofs.ErrConflictRevision) || flight.buf != nil || flight.remaining != 0 || buf.refs.Load() != 0 {
		t.Fatalf("late waiter err=%v remaining=%d refs=%d", err, flight.remaining, buf.refs.Load())
	}
	if _, hit, _ := d.get(2, 0, 2, time.Now()); hit {
		t.Error("old caller received a new version")
	}
	if data, hit, _ := d.get(2, 0, 7, time.Now()); !hit || string(data) != "new" || d.published.byIno[2] == nil || budget.UsedBy(membudget.ClassReadCache) != 3 || budget.UsedBy(membudget.ClassInodeTable) != 257 {
		t.Fatal("new version displaced", hit, budget.Used())
	}
	if err := c.Stop(t.Context()); err != nil || budget.Used() != 0 {
		t.Error("unbalanced stop", err, budget.Used())
	}
}

func TestPublishedSingleDeliveryRequiresLiveVersion(t *testing.T) {
	for _, stage := range []string{"same-size", "unknown", "evicted", "canceled", "reset"} {
		t.Run(stage, func(t *testing.T) {
			e := candidateEntry(2, 3)
			c, _ := newCandidateCache(t, []inofs.DirEntry{e}, nil)
			file, _ := c.publishedFile(2)
			key := c.data.currentInflightKeyLocked(2, 0)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			want := inofs.ErrConflictRevision
			switch stage {
			case "same-size":
				e.Attr.Revision = 7
			case "unknown":
				e.Attr.Revision = 0
			case "evicted":
				c.cfg.PublishedSnapshot = func(uint64) (string, inofs.Attr, bool) { return "", inofs.Attr{}, false }
			case "canceled":
				cancel()
				want = context.Canceled
			case "reset":
				c.data.resetL1()
			}
			b := c.data.pool.copyFrom([]byte("old"))
			got, err := c.deliverBlock(ctx, key, &inflightFetch{published: &file}, b, nil)
			if got != nil || !errors.Is(err, want) || b.refs.Load() != 0 {
				t.Errorf("delivery err=%v refs=%d", err, b.refs.Load())
			}
		})
	}
}

func TestPublishedRefreshRejectsStalePageWithoutAttrEntry(t *testing.T) {
	old := candidateEntry(2, 3)
	old.Attr.Mode = 0644
	live := candidateEntry(2, 3)
	live.Attr.Mode = 0644
	c, _ := newCandidateCache(t, []inofs.DirEntry{live}, func(cfg *Config) {
		cfg.PreparePublishedPage = func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
			return inofs.DirPage{}, nil, inofs.ErrNoSys
		}
	})
	fence := c.meta.dirPrefetchSnapshot(1)
	live.Attr.Revision = 7
	live.Attr.Mode = 0
	c.RefreshPublished(*live.Attr)
	if _, accepted := c.meta.putDirIfUnchanged(1, []inofs.DirEntry{old}, fence, time.Now(), false); accepted {
		t.Error("accepted old page after refresh")
	}
	if _, ok := c.meta.getAttr(2, time.Now()); ok {
		t.Error("reinstalled old permissions")
	}
}

type firstReadHit struct{ onHit func() }

func (p *firstReadHit) RecordCacheHit(kind string, hit bool) {
	if kind == "read" && hit && p.onHit != nil {
		fn := p.onHit
		p.onHit = nil
		fn()
	}
}

func TestPublishedWholeRead(t *testing.T) {
	const bs = 64 << 10
	for _, workers := range []int{1, 2} {
		for _, scenario := range []string{"refresh", "parallel-misses", "reset", "short-second-block", "stable"} {
			t.Run(fmt.Sprintf("%d/%s", workers, scenario), func(t *testing.T) {
				size := 2 * bs
				if scenario == "parallel-misses" {
					size = 3 * bs
				}
				e := candidateEntry(2, int64(size))
				hook := &firstReadHit{}
				c, backend := newCandidateCache(t, []inofs.DirEntry{e}, func(cfg *Config) {
					cfg.Perf = hook
					cfg.ParallelReadConcurrency = workers
					cfg.ReadaheadBlocks = -1
				})
				data := strings.Repeat("b", size)
				if scenario == "short-second-block" {
					data = data[:len(data)-1]
				}
				seedPinFile(t, backend, 2, []byte(data))
				old := strings.Repeat("a", bs)
				c.meta.putAttrIfNewer(*e.Attr, time.Now())
				c.data.put(2, 0, 2, int64(size), []byte(old), time.Now())
				switch scenario {
				case "reset":
					hook.onHit = c.data.resetL1
				case "refresh", "parallel-misses":
					hook.onHit = func() {
						e.Attr.Revision = 7
						c.RefreshPublished(*e.Attr)
					}
				}
				dst := make([]byte, size)
				n, err := c.ReadAt(t.Context(), 2, 0, dst)
				if scenario == "stable" {
					if err != nil || n != len(dst) || string(dst) != old+data[bs:] {
						t.Fatalf("stable read n=%d err=%v", n, err)
					}
					return
				}
				if hook.onHit != nil || n != 0 || !errors.Is(err, inofs.ErrConflictRevision) || !bytes.Equal(dst, make([]byte, size)) {
					t.Fatalf("read n=%d err=%v first=%q second=%q", n, err, dst[0], dst[bs])
				}
			})
		}
	}
}

func TestPublishedDeferredCacheHit(t *testing.T) {
	for _, stage := range []string{"before-first", "before-second", "reset"} {
		t.Run(stage, func(t *testing.T) {
			entries := []inofs.DirEntry{candidateEntry(2, 3), candidateEntry(3, 4)}
			c, backend := newCandidateCache(t, entries, func(cfg *Config) {
				cfg.PreparePublishedPage = func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
					t.Fatal("unexpected page fetch")
					return inofs.DirPage{}, nil, inofs.ErrNoSys
				}
			})
			seedPinFile(t, backend, 2, []byte("old"))
			seedPinFile(t, backend, 3, []byte("data"))
			c.meta.putDir(1, entries, time.Now())
			page, accept, err := c.PreparePublishedPage(t.Context(), 1, "", 2)
			if err != nil || accept == nil || len(page.Entries) != 2 || page.Entries[0].Attr == nil || page.Entries[0].Attr.Revision != 2 {
				t.Fatalf("prepare cached page: %+v %v", page, err)
			}
			if stage == "before-second" {
				if got, err := accept(true, nil); err != nil || len(got.Entries) != 2 || len(c.data.published.byIno) != 2 {
					t.Fatalf("first receiver: %+v %v", got, err)
				}
			}
			if stage == "reset" {
				c.meta.resetAll()
			} else {
				entries[0].Attr.Revision = 7
				c.RefreshPublished(*entries[0].Attr)
			}
			if got, err := accept(true, nil); !errors.Is(err, inofs.ErrAgain) || len(got.Entries) != 0 {
				t.Errorf("stale page delivered: %+v err=%v", got, err)
			}
			if stage != "before-second" && len(c.data.published.byIno) != 0 {
				t.Error("rejected page created candidates")
			}
			if stage == "before-second" && c.data.published.byIno[3] == nil {
				t.Error("second receiver removed a valid sibling")
			}
		})
	}
}

func TestPublishedDeferredPageReceivers(t *testing.T) {
	for _, content := range []bool{true, false} {
		for _, refill := range []bool{false, true} {
			t.Run(fmt.Sprintf("content=%t/refill=%t", content, refill), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					entries := []inofs.DirEntry{candidateEntry(2, 3), candidateEntry(3, 4)}
					c, backend := newCandidateCache(t, entries, func(cfg *Config) {
						cfg.DirTTL = time.Second
						if !content {
							cfg.MaxDataBytes = -1
						}
						cfg.PreparePublishedPage = func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error) {
							t.Fatal("unexpected backend cursor")
							return inofs.DirPage{}, nil, inofs.ErrNoSys
						}
					})
					seedPinFile(t, backend, 2, []byte("old"))
					seedPinFile(t, backend, 3, []byte("data"))
					c.meta.putDir(1, entries, time.Now())
					first, err := c.ReadDirPage(t.Context(), 1, "", 1)
					if err != nil || first.NextCursor == "" {
						t.Fatal("missing synthetic cursor", err)
					}
					// Keep the returned listing independent of the live node's attributes.
					c.Inner = &candidateListing{backend, []inofs.DirEntry{candidateEntry(2, 3), candidateEntry(3, 4)}}
					var wantReads int64
					if refill {
						time.Sleep(2 * time.Second)
						wantReads = 1
					}
					_, accept, err := c.PreparePublishedPage(t.Context(), 1, first.NextCursor, 1)
					if err != nil || accept == nil {
						t.Fatalf("missing deferred action: %v", err)
					}
					for range 2 {
						p, err := accept(true, nil)
						if err != nil || len(p.Entries) != 1 || p.Entries[0].Ino != 3 || p.Entries[0].Attr == nil || p.Entries[0].Attr.Revision != 2 || p.NextCursor != "" {
							t.Fatalf("valid delivery: %+v %v", p, err)
						}
					}
					entries[1].Attr.Revision, entries[1].Attr.Size = 7, 9
					c.RefreshPublished(*entries[1].Attr)
					if p, err := accept(true, nil); !errors.Is(err, inofs.ErrAgain) || len(p.Entries) != 0 {
						t.Errorf("stale delivery: %+v %v", p, err)
					}
					if (c.data.published != nil) != content || backend.readDirs.Load() != wantReads || backend.batchReads.Load() != 0 || backend.readAts.Load() != 0 {
						t.Fatalf("index=%t listings=%d batches=%d reads=%d", c.data.published != nil, backend.readDirs.Load(), backend.batchReads.Load(), backend.readAts.Load())
					}
				})
			})
		}
	}
}
