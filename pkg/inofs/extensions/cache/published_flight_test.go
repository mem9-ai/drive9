package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

func TestPublishedFlightLifetime(t *testing.T) {
	for _, stage := range []string{"stop", "timeout", "finish", "no-slot", "prefetch"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := membudget.New(2048, membudget.ModeEnforce, nil)
				entries := []inofs.DirEntry{candidateEntry(2, 4), candidateEntry(3, 4)}
				var calls atomic.Int32
				release := make(chan struct{})
				inspected := make(chan struct{})
				c, _ := newCandidateCache(t, entries, func(cfg *Config) {
					cfg.DemandSlots = make(chan struct{}, 1)
					cfg.Budget = b
					cfg.PublishedBatchRead = func(ctx context.Context, files []inofs.PublishedRead, demand bool, emit func([]inofs.PublishedResult)) error {
						calls.Add(1)
						deadline, ok := ctx.Deadline()
						want := 5 * time.Second
						if stage == "prefetch" {
							want = 2 * time.Second
						}
						if !ok || time.Until(deadline) != want || demand == (stage == "prefetch") || len(files) != 2 {
							t.Error("incorrect admission", len(files), time.Until(deadline))
						}
						<-inspected
						select {
						case <-ctx.Done():
							if errors.Is(ctx.Err(), context.DeadlineExceeded) {
								return &client.PublishedError{Kind: client.PublishedErrorTransient, Errno: syscall.ETIMEDOUT}
							}
							return inofs.ErrLocalCanceled
						case <-release:
							emit([]inofs.PublishedResult{{PublishedRead: files[0], Data: []byte("file")}, {PublishedRead: files[1], Data: []byte("text")}})
							return nil
						}
					}
				})
				d, p := c.data, c.data.published
				c.rememberPublished(entries, c.cacheGen.Load())
				g := p.byIno[2].group
				if stage == "no-slot" {
					c.cfg.DemandSlots <- struct{}{}
				}
				trigger := g.files[0]
				if stage == "prefetch" {
					trigger = inofs.PublishedRead{}
				}
				f, _, err := c.startPublished(trigger, g.files, c.cacheGen.Load(), nil)
				if f == nil || err != nil {
					t.Fatal("no flight", err)
				}
				synctest.Wait()
				if stage == "no-slot" {
					<-c.cfg.DemandSlots
					if g.refs != 1 || calls.Load() != 0 || len(p.flights) != 0 {
						t.Fatal("registration not rolled back")
					}
				} else {
					if len(p.flights) != 2 || calls.Load() != 1 || len(c.bgCancels) != 1 {
						t.Fatal("missing registrations")
					}
					if stage != "prefetch" {
						if g.refs != 2 || len(c.cfg.DemandSlots) != 1 {
							t.Fatal("expected retained group")
						}
						d.inflightMu.Lock()
						d.removeGroupLocked(g)
						d.inflightMu.Unlock()
						if b.UsedBy(membudget.ClassInodeTable) != 386 || g.refs != 1 {
							t.Fatal("premature group credit")
						}
					} else if len(c.cfg.DemandSlots) != 0 || len(c.bgSem) != 1 {
						t.Fatal("active used demand slots")
					}
				}
				close(inspected)
				switch stage {
				case "stop":
					if err := c.Stop(context.Background()); err != nil {
						t.Fatal(err)
					}
				case "timeout":
					time.Sleep(5 * time.Second)
				default:
					close(release)
				}
				synctest.Wait()
				select {
				case <-f.done:
				default:
					t.Fatal("missed notification")
				}
				if len(c.bgCancels)+len(c.bgSem)+len(c.cfg.DemandSlots)+len(p.flights)+len(d.inflight) != 0 {
					t.Fatal("residual flight state")
				}
				if stage == "finish" || stage == "timeout" {
					if g.refs != 0 || b.UsedBy(membudget.ClassInodeTable) != 0 {
						t.Fatal("slow waiter pinned group")
					}
				}
				if stage == "finish" || stage == "prefetch" {
					if d.reclaim(8) != 8 || len(f.items) != 2 {
						t.Fatal("slow waiter retained content or lost status")
					}
				}
				for _, ino := range []uint64{2, 3} {
					err := f.wait(t.Context(), ino)
					if stage == "stop" && !errors.Is(err, inofs.ErrLocalCanceled) || stage != "stop" && err != nil {
						t.Fatal("incorrect task outcome", stage, err)
					}
				}
				if err := c.Stop(context.Background()); err != nil || b.Used() != 0 || p.used != 0 || g.refs != 0 {
					t.Fatal("stop residue", b.Used(), g.refs)
				}
				if _, _, err := c.startPublished(g.files[0], nil, c.cacheGen.Load(), nil); !errors.Is(err, inofs.ErrStale) {
					t.Fatal("admission after stop", err)
				}
			})
		})
	}
}

func TestPublishedFlightCompletionWinsCancel(t *testing.T) {
	for _, code := range []int{499, 504} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			errno := syscall.ECANCELED
			if code == 504 {
				errno = syscall.ETIMEDOUT
			}
			f := &publishedFlight{done: make(chan struct{}), err: &client.PublishedError{Kind: client.PublishedErrorTransient, StatusCode: code, Errno: errno}}
			close(f.done)
			cancel()
			for range 20 {
				if err := f.wait(ctx, 2); err != f.err {
					t.Fatalf("lost completed server error %v", err)
				}
			}
		})
	}
}

func TestPublishedFlightNewEpoch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := candidateEntry(2, 3)
		var calls atomic.Int32
		gates := map[int64]chan struct{}{2: make(chan struct{}), 7: make(chan struct{})}
		c, _ := newCandidateCache(t, []inofs.DirEntry{e}, func(cfg *Config) {
			cfg.PublishedBatchRead = func(_ context.Context, files []inofs.PublishedRead, _ bool, emit func([]inofs.PublishedResult)) error {
				calls.Add(1)
				f := files[0]
				<-gates[f.Revision]
				emit([]inofs.PublishedResult{{PublishedRead: f, Data: bytes.Repeat([]byte{byte(f.Revision)}, 3)}})
				return nil
			}
		})
		start := func() *publishedFlight {
			t.Helper()
			c.rememberPublished([]inofs.DirEntry{e}, c.cacheGen.Load())
			file, ok := c.publishedFile(2)
			if !ok {
				t.Fatal("missing snapshot")
			}
			f, _, err := c.startPublished(file, nil, c.cacheGen.Load(), nil)
			if f == nil || err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			return f
		}
		a := start()
		e.Attr.Revision = 7
		c.RefreshPublished(*e.Attr)
		b := start()
		if calls.Load() != 2 || a == b || len(c.data.published.flights) != 2 {
			t.Fatal("epochs joined")
		}
		close(gates[2])
		synctest.Wait()
		if len(c.data.published.flights) != 1 || c.data.hasBlock(2, 0) || len(c.cfg.DemandSlots) != 1 {
			t.Fatal("old completion removed new ownership")
		}
		close(gates[7])
		synctest.Wait()
		if data, ok, _ := c.data.get(2, 0, 7, time.Now()); !ok || !bytes.Equal(data, []byte{7, 7, 7}) || len(c.data.published.flights) != 0 || len(c.cfg.DemandSlots) != 0 {
			t.Fatal("new content and notifications")
		}
	})
}

func TestDemandLargeBufferControls(t *testing.T) {
	for _, kind := range []string{"main", "no-cache", "non-inline", "large"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			b := newCountingFS()
			a, h, err := b.mem.Create(ctx, 1, "f", 0644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatal(err)
			}
			content := []byte("data")
			if kind == "large" {
				content = bytes.Repeat([]byte("L"), 1<<17)
			}
			if _, err := h.WriteAt(ctx, 0, content); err != nil {
				t.Fatal(err)
			}
			if err := h.Release(ctx); err != nil {
				t.Fatal(err)
			}
			e := candidateEntry(a.Ino, int64(len(content)))
			if kind == "non-inline" {
				e.Attr.StorageType = "s3"
			}
			cfg := Config{MaxDataBytes: 1 << 20, BlockSize: 64 << 10, ParallelReadConcurrency: 2, Exclusive: true}
			if kind != "main" {
				cfg.PublishedSnapshot = func(uint64) (string, inofs.Attr, bool) { return "f", *e.Attr, true }
				cfg.PublishedBatchRead = func(context.Context, []inofs.PublishedRead, bool, func([]inofs.PublishedResult)) error {
					t.Error("unexpected POST")
					return inofs.ErrNoSys
				}
				cfg.DemandSlots = make(chan struct{}, 1)
			}
			if kind == "no-cache" {
				cfg.MaxDataBytes = -1
			}
			c := New(b, cfg)
			defer func() { _ = c.Stop(ctx) }()
			c.rememberPublished([]inofs.DirEntry{e}, c.cacheGen.Load())
			if c.data.published != nil && len(c.data.published.byIno) != 0 {
				t.Error("non-candidate indexed")
			}
			for range 2 {
				dst := make([]byte, 262145)
				n, err := c.ReadAt(ctx, a.Ino, 0, dst)
				if err != nil || n != len(content) || !bytes.Equal(content, dst[:n]) {
					t.Fatal(n, err)
				}
			}
			if b.readAts.Load() != 2 || c.data.hasBlock(a.Ino, 0) {
				t.Fatal("changed bypass", b.readAts.Load())
			}
		})
	}
}

func TestPublishedFlightStopRegistration(t *testing.T) {
	for range 20 {
		b := membudget.New(1024, membudget.ModeEnforce, nil)
		e := candidateEntry(2, 4)
		c, _ := newCandidateCache(t, []inofs.DirEntry{e}, func(cfg *Config) {
			cfg.Budget = b
			cfg.PublishedBatchRead = func(ctx context.Context, _ []inofs.PublishedRead, _ bool, _ func([]inofs.PublishedResult)) error {
				<-ctx.Done()
				return inofs.ErrLocalCanceled
			}
		})
		gen := c.cacheGen.Load()
		c.rememberPublished([]inofs.DirEntry{e}, gen)
		file, _ := c.publishedFile(2)
		start, done := make(chan struct{}), make(chan error, 1)
		go func() {
			<-start
			f, _, err := c.startPublished(file, nil, gen, nil)
			if err == nil && f != nil {
				err = f.wait(t.Context(), 2)
			}
			done <- err
		}()
		close(start)
		if err := c.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if !errors.Is(err, inofs.ErrStale) && !errors.Is(err, inofs.ErrLocalCanceled) {
				t.Fatal("incorrect stop status", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("blocked admission on stop")
		}
		if b.Used() != 0 || len(c.cfg.DemandSlots) != 0 || len(c.data.published.flights) != 0 || len(c.bgCancels) != 0 {
			t.Fatal("leaked stopped task")
		}
	}
}

func TestPublishedLateShardTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries := []inofs.DirEntry{candidateEntry(2, 4), candidateEntry(3, 4)}
		c, _ := newCandidateCache(t, entries, func(cfg *Config) {
			cfg.PublishedBatchRead = func(ctx context.Context, files []inofs.PublishedRead, _ bool, emit func([]inofs.PublishedResult)) error {
				emit([]inofs.PublishedResult{{PublishedRead: files[0], Data: []byte("good")}})
				<-ctx.Done()
				return &client.PublishedError{Kind: client.PublishedErrorTransient, Errno: syscall.ETIMEDOUT}
			}
		})
		c.rememberPublished(entries, c.cacheGen.Load())
		if retry, err := c.demandPublished(t.Context(), 2, nil); retry || err != nil {
			t.Fatal(err)
		}
		if data, ok, _ := c.data.get(2, 0, 2, time.Now()); !ok || string(data) != "good" || c.data.hasBlock(3, 0) || c.data.published.byIno[2].hot {
			t.Fatal("earlier success lost to later deadline")
		}
	})
}

func TestPublishedNonCandidateWithSingle(t *testing.T) {
	for _, kind := range []string{"s3", "over-limit"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := candidateEntry(2, 1024)
				if kind == "s3" {
					e.Attr.StorageType = "s3"
				}
				c, b := newCandidateCache(t, []inofs.DirEntry{e}, func(cfg *Config) {
					if kind == "over-limit" {
						cfg.PrefetchMaxFileBytes = 512
					}
				})
				ctx := t.Context()
				a, f, err := b.mem.Create(ctx, 1, "file", 0644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil || a.Ino != 2 {
					t.Fatal(a, err)
				}
				if _, err := f.WriteAt(ctx, 0, make([]byte, 1024)); err != nil {
					t.Fatal(err)
				}
				if err := f.Release(ctx); err != nil {
					t.Fatal(err)
				}
				release := make(chan struct{})
				b.onReadAt = func(_ context.Context, _ uint64, _ int64) {
					if b.readAts.Load() == 1 {
						<-release
					}
				}
				read := func(size int, done chan error) {
					n, err := c.ReadAt(ctx, 2, 0, make([]byte, size))
					if n != min(1024, size) {
						err = fmt.Errorf("unexpected count %d", n)
					}
					done <- err
				}
				first, second := make(chan error, 1), make(chan error, 1)
				go read(4, first)
				synctest.Wait()
				go read(262145, second)
				synctest.Wait()
				if len(second) != 1 || b.readAts.Load() != 2 {
					t.Error("non-candidate joined unrelated single read")
				}
				close(release)
				if err := <-first; err != nil {
					t.Error(err)
				}
				if err := <-second; err != nil {
					t.Error(err)
				}
			})
		})
	}
}

func TestPublishedConcurrentHotReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := candidateEntry(2, 4)
		var calls atomic.Int32
		var f *cachedFile
		gate := make(chan struct{})
		var paused atomic.Bool
		c, b := newCandidateCache(t, []inofs.DirEntry{e}, func(cfg *Config) {
			orig := cfg.PublishedSnapshot
			cfg.PublishedSnapshot = func(ino uint64) (string, inofs.Attr, bool) {
				if f != nil && !f.retry.Load() && !paused.Swap(true) {
					<-gate
				}
				return orig(ino)
			}
			cfg.PublishedBatchRead = func(_ context.Context, files []inofs.PublishedRead, _ bool, emit func([]inofs.PublishedResult)) error {
				calls.Add(1)
				emit([]inofs.PublishedResult{{PublishedRead: files[0], Data: []byte("good")}})
				return nil
			}
		})
		c.rememberPublished([]inofs.DirEntry{e}, c.cacheGen.Load())
		c.data.published.byIno[2].hot = true
		f = &cachedFile{fs: c, ino: 2}
		f.retry.Store(true)
		read := func(done chan error) {
			buf := make([]byte, 4)
			n, err := f.ReadAt(t.Context(), 0, buf)
			if n != 4 || string(buf) != "good" {
				err = fmt.Errorf("bad result n=%d err=%v", n, err)
			}
			done <- err
		}
		done := make(chan error, 2)
		go read(done)
		synctest.Wait()
		go read(done)
		synctest.Wait()
		close(gate)
		for range 2 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		if calls.Load() != 1 || b.readAts.Load() != 0 {
			t.Errorf("batches=%d singles=%d", calls.Load(), b.readAts.Load())
		}
	})
}

func TestPublishedShardDoesNotRenewTTL(t *testing.T) {
	for _, capacity := range []int64{4, 8} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entries := []inofs.DirEntry{candidateEntry(2, 4), candidateEntry(3, 4)}
				elapsed := 1500 * time.Millisecond
				if capacity == 4 {
					elapsed = 500 * time.Millisecond
				}
				c, b := newCandidateCache(t, entries, func(cfg *Config) {
					cfg.DataTTL = time.Second
					cfg.MaxDataBytes = capacity
					cfg.PublishedBatchRead = func(_ context.Context, files []inofs.PublishedRead, _ bool, emit func([]inofs.PublishedResult)) error {
						emit([]inofs.PublishedResult{{PublishedRead: files[0], Data: []byte("good")}})
						time.Sleep(elapsed)
						emit([]inofs.PublishedResult{{PublishedRead: files[1], Data: []byte("also")}})
						return nil
					}
				})
				ctx := t.Context()
				a, h, err := b.mem.Create(ctx, 1, "f", 0644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil || a.Ino != 2 {
					t.Fatal(a, err)
				}
				if _, err := h.WriteAt(ctx, 0, []byte("good")); err != nil {
					t.Fatal(err)
				}
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
				c.rememberPublished(entries, c.cacheGen.Load())
				if _, err := c.demandPublished(ctx, 2, nil); err != nil {
					t.Fatal(err)
				}
				if capacity == 4 {
					if !c.data.hasBlock(2, 0) {
						t.Fatal("fresh opener was evicted")
					}
					time.Sleep(750 * time.Millisecond)
				}
				if _, ok, _ := c.data.get(2, 0, 2, time.Now()); ok {
					t.Error("later shard renewed the first response")
				}
				dst := make([]byte, 4)
				n, err := c.ReadAt(ctx, 2, 0, dst)
				if n != 4 || err != nil || string(dst) != "good" || b.readAts.Load() != 1 {
					t.Fatalf("expired unpinned read n=%d err=%v fetches=%d", n, err, b.readAts.Load())
				}
			})
		})
	}
}
