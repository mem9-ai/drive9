package cache

import (
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
)

func TestPublishedCacheBypassesOnlyItsOwnTTL(t *testing.T) {
	c, err := New(Options{TTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	const key = "/deps/go/tool\x00published_version"
	data := []byte("pinned")
	c.StoreOwned("/deps/go/tool", []byte("mutable"), 3)
	c.StorePublishedOwned(key, data, 3)

	c.mem.mu.Lock()
	c.mem.items["/deps/go/tool"].expires = time.Unix(1, 0)
	expires := c.mem.items[key].expires
	c.mem.mu.Unlock()
	if !expires.IsZero() {
		t.Fatalf("published entry expires at %v", expires)
	}
	if _, ok := c.ReadCached("/deps/go/tool", 3); ok {
		t.Fatal("ordinary TTL was bypassed")
	}
	if got, ok := c.ReadPublishedCached(key, 3); !ok || string(got) != "pinned" || &got[0] != &data[0] {
		t.Fatalf("published hit = %q, %v, want owned bytes", got, ok)
	}
	if _, ok := c.ReadPublishedCached(key, 0); ok {
		t.Fatal("read allowed an unknown revision")
	}
	if _, ok := c.ReadPublishedCached(key, 4); ok {
		t.Fatal("read allowed mismatched revision")
	}
	c.StorePublishedOwned(key, data, 0)
	if _, ok := c.ReadPublishedCached(key, 3); ok {
		t.Fatal("store admitted bytes without a positive revision")
	}
	c.StorePublishedOwned(key, nil, 4)
	if got, ok := c.ReadPublishedCached(key, 4); !ok || len(got) != 0 {
		t.Fatalf("zero-length published hit = %v, %v", got, ok)
	}
}

func TestPublishedCacheSharesOrdinaryLRUAndBudget(t *testing.T) {
	budget := membudget.New(6, membudget.ModeEnforce, nil)
	c, err := New(Options{MaxSize: 8, MaxFileSize: 3, MemoryBudget: budget})
	if err != nil {
		t.Fatal(err)
	}
	const published, ordinary = "/deps/go/a\x00published_v1", "/ordinary"
	c.StorePublishedOwned("/oversize\x00published_v1", []byte("long"), 1)
	c.StorePublishedOwned(published, []byte("old"), 1)
	c.StoreOwned(ordinary, []byte("new"), 1)
	if _, ok := c.ReadPublishedCached(published, 1); !ok {
		t.Fatal("published entry missing")
	}
	c.StoreOwned("/later", []byte("row"), 1)
	if _, ok := c.ReadCached(ordinary, 1); ok {
		t.Fatal("a published read did not promote its entry in the existing LRU")
	}
	if got := budget.UsedBy(membudget.ClassReadCache); got != 6 {
		t.Fatalf("shared read cache budget = %d, want 6", got)
	}
	if _, ok := c.ReadPublishedCached("/oversize\x00published_v1", 1); ok {
		t.Fatal("published entry bypassed per-file admission")
	}

	c.InvalidatePrefix("/deps/go/")
	if _, ok := c.ReadPublishedCached(published, 1); ok {
		t.Fatal("published entry survived prefix invalidation")
	}
	if got := budget.UsedBy(membudget.ClassReadCache); got != 3 {
		t.Fatalf("read cache budget after invalidation = %d, want 3", got)
	}
}

func TestPublishedCacheSkipsEntriesLargerThanTotalCapacity(t *testing.T) {
	c, err := New(Options{MaxSize: 4, MaxFileSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	c.StoreOwned("/file", []byte("warm"), 1)
	c.StorePublishedOwned("/large\x00published_v1", []byte("large"), 1)
	if _, ok := c.ReadCached("/file", 1); !ok {
		t.Fatal("inadmissible published entry evicted ordinary bytes")
	}
}

func TestPublishedBlockSizeHonorsCacheLimits(t *testing.T) {
	var missing *Cache
	for _, absent := range []*Cache{missing, {}} {
		if size := absent.PublishedBlockSize(); size != 0 {
			t.Fatalf("absent cache block size = %d", size)
		}
		absent.StorePublishedOwned("key", []byte("data"), 1)
		if _, ok := absent.ReadPublishedCached("key", 1); ok {
			t.Fatal("absent cache returned a hit")
		}
	}
	for _, tc := range []struct {
		name string
		opts Options
		want int64
	}{
		{name: "default", want: 1 << 20},
		{name: "configured", opts: Options{ParallelReadBlockSize: 32 << 10}, want: 32 << 10},
		{name: "standard cap", opts: Options{ParallelReadBlockSize: 2 << 20}, want: 1 << 20},
		{name: "file cap", opts: Options{MaxFileSize: 50_000}, want: 50_000},
		{name: "total cap", opts: Options{MaxSize: 4096}, want: 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			if got := c.PublishedBlockSize(); got != tc.want {
				t.Fatalf("published block size = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestEmptyPublishedEntriesCountAgainstReadCacheBudget(t *testing.T) {
	const capacity = 512
	budget := membudget.New(capacity, membudget.ModeEnforce, nil)
	c, err := New(Options{MaxSize: capacity, MemoryBudget: budget})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 8 {
		c.StorePublishedOwned("/tool\x00published_"+string(rune('a'+i)), nil, 1)
	}
	c.mem.mu.Lock()
	entries := len(c.mem.items)
	c.mem.mu.Unlock()
	if used := budget.UsedBy(membudget.ClassReadCache); entries >= 8 || used <= 0 || used != c.mem.Size() {
		t.Fatalf("empty cache retained %d entries, charged %d bytes", entries, used)
	}
	if got, ok := c.ReadPublishedCached("/tool\x00published_h", 1); !ok || len(got) != 0 {
		t.Fatalf("most recent empty file = %v / %t", got, ok)
	}
	c.mem.InvalidateAll()
	if used := budget.UsedBy(membudget.ClassReadCache); used != 0 {
		t.Fatalf("cache invalidation left %d bytes charged", used)
	}
}
