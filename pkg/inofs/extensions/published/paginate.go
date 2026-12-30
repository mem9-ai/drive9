package published

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/remote"
)

const (
	defaultPublishedDirPageLimit = 500
	mergedCursorPrefix           = "mp1:"
)

type mergedDirCursor struct {
	Version  int    `json:"v"`
	Main     string `json:"m,omitempty"`
	Injected bool   `json:"i,omitempty"`
	Done     bool   `json:"d,omitempty"`
}

func encodeMergedDirCursor(cursor mergedDirCursor) string {
	cursor.Version = 1
	raw, _ := json.Marshal(cursor)
	return mergedCursorPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func decodeMergedDirCursor(raw string) (mergedDirCursor, bool) {
	if raw == "" {
		return mergedDirCursor{Version: 1}, true
	}
	if !strings.HasPrefix(raw, mergedCursorPrefix) {
		return mergedDirCursor{}, false
	}
	data, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(raw, mergedCursorPrefix))
	if err != nil {
		return mergedDirCursor{}, false
	}
	var cursor mergedDirCursor
	if err := json.Unmarshal(data, &cursor); err != nil || cursor.Version != 1 {
		return mergedDirCursor{}, false
	}
	return cursor, true
}

func projectionDirEntry(name string, attr inofs.Attr) inofs.DirEntry {
	entry := inofs.DirEntry{Ino: attr.Ino, Name: name, Kind: attr.Kind}
	if attr.Ino != 0 {
		entry.Attr = &attr
	}
	return entry
}

// ReadDirPage implements DirStreamFS, including merged Main/Published paging
// for the mount root and real Main ancestors of the live binding path.
func (r *Router) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	return r.ReadDirPageInStream(ctx, ino, cursor, limit, nil, nil)
}

// ReadDirPageInStream checks the continuation against this handle's history
// before publishing a page shared with other handles.
func (r *Router) ReadDirPageInStream(ctx context.Context, ino uint64, cursor string, limit int, seen, names map[string]bool) (inofs.DirPage, error) {
	if limit <= 0 {
		limit = defaultPublishedDirPageLimit
	}
	if inofs.IsPublishedIno(ino) {
		m, target, branch, ok := r.mappingSnapshot(ino)
		if !ok || target == nil {
			return inofs.DirPage{}, inofs.ErrStale
		}
		if branch == 0 {
			if cursor != "" {
				return inofs.DirPage{}, nil
			}
			name, attr, childOK, err := r.syntheticNextChild(ctx, target, m.synthPath)
			if err != nil {
				return inofs.DirPage{}, err
			}
			if !childOK {
				return inofs.DirPage{}, nil
			}
			return inofs.DirPage{Entries: []inofs.DirEntry{projectionDirEntry(name, attr)}}, nil
		}
		return r.readBranchDirPage(ctx, target, branch, cursor, limit, seen, names, false)
	}
	if r.main == nil {
		return inofs.DirPage{}, inofs.ErrNoSys
	}
	if b, ok := r.activeBindingSnapshot(); ok {
		pos, err := r.projectionParent(ctx, b, ino)
		if err != nil {
			return inofs.DirPage{}, err
		}
		if pos.real {
			attr, err := r.projectedChildAttr(ctx, b, pos)
			if errors.Is(err, inofs.ErrAccess) && errors.Is(r.checkProjectedAccess(ctx, ino, inofs.AccessX), inofs.ErrAccess) {
				// Read without search allows names only. Do not publish a lookup pin.
				attr = inofs.Attr{Kind: inofs.KindDir}
			} else if err != nil {
				return inofs.DirPage{}, err
			}
			return r.readMergedDirPage(ctx, ino, b.components[pos.depth], attr, cursor, limit)
		}
	}
	return r.readMainPageRaw(ctx, ino, cursor, limit)
}

func (r *Router) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if inofs.IsPublishedIno(ino) {
		if _, target, branch, ok := r.mappingSnapshot(ino); ok && branch != 0 {
			page, err := r.readBranchDirPage(ctx, target, branch, "", defaultPublishedDirPageLimit, make(map[string]bool), make(map[string]bool), true)
			return page.Entries, err
		}
	}
	var entries []inofs.DirEntry
	cursor := ""
	for {
		page, err := r.ReadDirPage(ctx, ino, cursor, defaultPublishedDirPageLimit)
		if err != nil {
			return nil, err
		}
		entries = append(entries, page.Entries...)
		if page.NextCursor == "" || page.NextCursor == cursor {
			return entries, nil
		}
		cursor = page.NextCursor
	}
}

type dirPageKey struct {
	ino    uint64
	cursor string
	limit  int
}

type dirPageFlight struct {
	done   chan struct{}
	page   inofs.DirPage
	accept inofs.PublishedPageAction
	err    error
	retry  bool
}

// Only share overlapping reads of the same immutable target. The leader runs
// inline so a FUSE interrupt can still cancel its HTTP request.
func (t *Target) readPage(ctx context.Context, ds inofs.DirStreamFS, key dirPageKey) (*dirPageFlight, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t.router.mu.Lock()
		if t.closing.Load() {
			t.router.mu.Unlock()
			return nil, inofs.ErrStale
		}
		if f := t.pages[key]; f != nil {
			t.router.mu.Unlock()
			select {
			case <-ctx.Done():
				// A completed server error takes precedence over a later interrupt.
				select {
				case <-f.done:
				default:
					return nil, ctx.Err()
				}
			case <-f.done:
			}
			if f.retry {
				continue
			}
			if f.err != nil {
				return nil, f.err
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return f, nil
		}
		if t.pages == nil {
			t.pages = make(map[dirPageKey]*dirPageFlight)
		}
		f := &dirPageFlight{done: make(chan struct{})}
		t.pages[key] = f
		t.router.mu.Unlock()

		defer func() {
			t.router.mu.Lock()
			delete(t.pages, key)
			close(f.done)
			t.router.mu.Unlock()
		}()
		if c, ok := ds.(*cache.FS); ok {
			f.page, f.accept, f.err = c.PreparePublishedPage(ctx, key.ino, key.cursor, key.limit)
		} else {
			f.page, f.err = ds.ReadDirPage(ctx, key.ino, key.cursor, key.limit)
		}
		// A late interrupt must not turn a server 499/504 into a retry.
		if cause := ctx.Err(); cause != nil && errors.Is(f.err, cause) {
			var pe *client.PublishedError
			f.retry = !errors.As(f.err, &pe) || pe.StatusCode == 0
		}
		return f, f.err
	}
}

func (r *Router) readBranchDirPage(ctx context.Context, target *Target, branch uint64, cursor string, limit int, seen, names map[string]bool, full bool) (inofs.DirPage, error) {
	if err := target.ensureStarted(ctx); err != nil {
		return inofs.DirPage{}, err
	}
	var page inofs.DirPage
	if ds, ok := inofs.As[inofs.DirStreamFS](target.branch); ok {
		// A full listing cannot publish a prefix if a subsequent page fails.
		var pages []*dirPageFlight
		for {
			f, err := target.readPage(ctx, ds, dirPageKey{ino: branch, cursor: cursor, limit: limit})
			if err != nil {
				return inofs.DirPage{}, err
			}
			if err := ctx.Err(); err != nil {
				return inofs.DirPage{}, err
			}
			next := f.page.NextCursor
			if next != "" && (next == cursor || seen[next]) {
				return inofs.DirPage{}, remote.ErrPublishedCursor
			}
			for _, entry := range f.page.Entries {
				if names[entry.Name] {
					return inofs.DirPage{}, remote.ErrPublishedDirEntry
				}
				if full {
					names[entry.Name] = true
				}
			}
			pages = append(pages, f)
			if !full || next == "" {
				page.NextCursor = next
				break
			}
			seen[next] = true
			cursor = next
		}
		// Check the entire walk before its first page can displace a later name.
		if len(pages) > 1 {
			aliases := make(map[string]inofs.Attr)
			for _, f := range pages {
				if f.accept != nil {
					if _, err := f.accept(false, aliases); err != nil {
						return inofs.DirPage{}, err
					}
				}
			}
		}
		for _, f := range pages {
			if target.closing.Load() {
				return inofs.DirPage{}, inofs.ErrStale
			}
			if err := ctx.Err(); err != nil {
				return inofs.DirPage{}, err
			}
			p := f.page
			if f.accept != nil {
				var err error
				p, err = f.accept(true, nil)
				if err != nil {
					return inofs.DirPage{}, err
				}
			}
			// Transfer branch pins before interning the next page can evict this one.
			entries, err := r.globalizeBranchEntries(ctx, target, p.Entries)
			if err != nil {
				return inofs.DirPage{}, err
			}
			if page.Entries == nil {
				page.Entries = entries
			} else {
				page.Entries = append(page.Entries, entries...)
			}
		}
		return page, nil
	}
	if cursor != "" {
		return inofs.DirPage{}, nil
	}
	entries, err := target.branch.ReadDir(ctx, branch)
	if err != nil {
		return inofs.DirPage{}, err
	}
	entries, err = r.globalizeBranchEntries(ctx, target, entries)
	if err != nil {
		return inofs.DirPage{}, err
	}
	page.Entries = entries
	return page, nil
}

func (r *Router) readMainPageRaw(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	if ds, ok := inofs.As[inofs.DirStreamFS](r.main); ok {
		page, err := ds.ReadDirPage(ctx, ino, cursor, limit)
		if err != nil {
			return inofs.DirPage{}, err
		}
		for _, entry := range page.Entries {
			r.observeMainEntry(ino, entry)
		}
		return page, nil
	}
	if cursor != "" {
		return inofs.DirPage{}, nil
	}
	entries, err := r.main.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	for _, entry := range entries {
		r.observeMainEntry(ino, entry)
	}
	return inofs.DirPage{Entries: entries}, nil
}

func (r *Router) readMergedDirPage(
	ctx context.Context,
	mainIno uint64,
	projectedName string,
	projectedAttr inofs.Attr,
	rawCursor string,
	limit int,
) (inofs.DirPage, error) {
	cursor, ok := decodeMergedDirCursor(rawCursor)
	if !ok {
		return inofs.DirPage{}, inofs.ErrInvalid
	}
	if cursor.Done {
		return inofs.DirPage{}, nil
	}
	projectedEntry := projectionDirEntry(projectedName, projectedAttr)
	if !cursor.Injected {
		if limit == 1 {
			next := encodeMergedDirCursor(mergedDirCursor{Injected: true})
			return inofs.DirPage{Entries: []inofs.DirEntry{projectedEntry}, NextCursor: next}, nil
		}
		mainEntries, nextMain, exhausted, err := r.collectMainDirEntries(ctx, mainIno, "", limit-1, projectedName)
		if err != nil {
			return inofs.DirPage{}, err
		}
		entries := append(mainEntries, projectedEntry)
		if exhausted || nextMain == "" {
			return inofs.DirPage{Entries: entries}, nil
		}
		next := encodeMergedDirCursor(mergedDirCursor{Main: nextMain, Injected: true})
		return inofs.DirPage{Entries: entries, NextCursor: next}, nil
	}

	entries, nextMain, exhausted, err := r.collectMainDirEntries(ctx, mainIno, cursor.Main, limit, projectedName)
	if err != nil {
		return inofs.DirPage{}, err
	}
	if exhausted || nextMain == "" {
		return inofs.DirPage{Entries: entries}, nil
	}
	next := encodeMergedDirCursor(mergedDirCursor{Main: nextMain, Injected: true})
	return inofs.DirPage{Entries: entries, NextCursor: next}, nil
}

func (r *Router) collectMainDirEntries(
	ctx context.Context,
	mainIno uint64,
	startCursor string,
	want int,
	filteredName string,
) ([]inofs.DirEntry, string, bool, error) {
	if want <= 0 {
		return nil, "", true, nil
	}
	cursor := startCursor
	out := make([]inofs.DirEntry, 0, want)
	for {
		page, err := r.readMainPageRaw(ctx, mainIno, cursor, want-len(out))
		if err != nil {
			return nil, "", false, err
		}
		for _, entry := range page.Entries {
			if entry.Name == filteredName {
				continue
			}
			if len(out) >= want {
				break
			}
			out = append(out, entry)
		}
		next := page.NextCursor
		if next == "" || next == cursor {
			return out, "", true, nil
		}
		if len(out) >= want {
			return out, next, false, nil
		}
		cursor = next
	}
}
