package fs

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

const (
	liveIndexTTL          = 2 * time.Second
	liveIndexMaxFiles     = 100000
	liveIndexMaxNameBytes = 16 << 20
	liveBuildTimeout      = 30 * time.Second
)

// liveIndex caches a source's directory listing for liveIndexTTL. An unsuccessful
// refresh falls back to walking the source and is never published.
type liveIndex struct {
	mu         sync.Mutex
	now        func() time.Time
	closed     bool
	files      []liveIndexEntry
	disk       *liveDiskIndex
	expires    time.Time
	refreshing chan struct{}
	diskTimer  *time.Timer
	diskUntil  time.Time
}

type liveIndexEntry struct {
	name       string
	size, born int64
	modified   time.Time
}

func (i *liveIndex) clock() time.Time {
	if i.now != nil {
		return i.now()
	}
	return time.Now()
}

func (i *liveIndex) invalidate() {
	if i == nil {
		return
	}
	i.mu.Lock()
	i.expires = time.Time{}
	i.mu.Unlock()
}

func (i *liveIndex) close() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.closed = true
	if i.diskTimer != nil {
		i.diskTimer.Stop()
		i.diskTimer = nil
	}
	var err error
	if i.disk != nil {
		err = i.disk.file.Close()
		i.disk = nil
	}
	i.files = nil
	i.expires = time.Time{}
	i.diskUntil = time.Time{}
	return err
}

func (h *LiveFiles) indexedSource(ctx context.Context, source string, req strata.NodeFilesRequest, yield func(strata.FileInfo, error) bool) bool {
	prefix := strata.LiveFileCursor(source, "")
	after, sameSource := strings.CutPrefix(req.After, prefix)
	if !sameSource {
		if prefix < req.After {
			return true
		}
		after = ""
	}
	files, disk := h.snapshot(ctx, source, liveIndexMaxFiles, req.After != "")
	if files == nil && disk == nil {
		return h.listSourceWithWalk(ctx, source, req, yield, walkLiveIndex)
	}
	remaining := req.Limit
	keepGoing := true
	visit := func(f liveIndexEntry) bool {
		if req.Name != "" && f.name != req.Name || !strings.Contains(f.name, req.Contains) || !req.TimeRange.Overlaps(f.born, f.modified.Unix()) {
			return true
		}
		keepGoing = yield(f.file(source), nil)
		remaining--
		return keepGoing && (req.Limit <= 0 || remaining > 0)
	}
	if disk != nil {
		defer disk.file.Close()
		if err := disk.list(ctx, after, visit); err != nil {
			return yield(strata.FileInfo{}, err)
		}
		return keepGoing
	}
	start, found := slices.BinarySearchFunc(files, after, func(f liveIndexEntry, name string) int {
		return strings.Compare(f.name, name)
	})
	if found {
		start++
	}
	for _, f := range files[start:] {
		if err := ctx.Err(); err != nil {
			return yield(strata.FileInfo{}, err)
		}
		if !visit(f) {
			break
		}
	}
	return keepGoing
}

func (f liveIndexEntry) file(source string) strata.FileInfo {
	return strata.FileInfo{Location: strata.LocationLive, Source: source, Name: f.name, Size: f.size, BirthTime: f.born, ModifyTime: f.modified}
}

// retainDisk is called with the index locked. Only the owner descriptor is
// closed at expiration; active readers own duplicated descriptors.
func (i *liveIndex) retainDisk() {
	i.diskUntil = i.clock().Add(liveDiskIdle)
	if i.diskTimer == nil {
		i.diskTimer = time.AfterFunc(liveDiskIdle, i.expireDisk)
	}
}

func (i *liveIndex) expireDisk() {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed {
		return
	}
	if wait := i.diskUntil.Sub(i.clock()); wait > 0 {
		if i.diskTimer != nil {
			i.diskTimer.Reset(wait)
		}
		return
	}
	i.diskTimer = nil
	if i.disk != nil {
		_ = i.disk.file.Close()
		i.disk = nil
	}
}

func (h *LiveFiles) snapshot(ctx context.Context, source string, maxFiles int, continuing bool) ([]liveIndexEntry, *liveDiskIndex) {
	index := h.indexes[source]
	for ctx.Err() == nil {
		index.mu.Lock()
		if index.closed {
			index.mu.Unlock()
			return nil, nil
		}
		now := h.now()
		fresh := now.Before(index.expires)
		diskFresh := index.disk != nil && now.Before(index.diskUntil)
		if diskFresh && (fresh || continuing) {
			disk, err := index.disk.borrow()
			if err != nil {
				index.mu.Unlock()
				return nil, nil
			}
			if continuing {
				index.retainDisk()
			}
			index.mu.Unlock()
			return nil, disk
		}
		if fresh && index.files != nil {
			files := index.files
			index.mu.Unlock()
			return files, nil
		}
		if pending := index.refreshing; pending != nil {
			// Stale-while-revalidate: serve existing snapshot immediately rather
			// than blocking concurrent callers during a background rebuild.
			if index.files != nil {
				files := index.files
				index.mu.Unlock()
				return files, nil
			}
			index.mu.Unlock()
			select {
			case <-pending:
				continue
			case <-ctx.Done():
				return nil, nil
			}
		}
		done := make(chan struct{})
		index.refreshing = done
		index.mu.Unlock()

		base := h.baseCtx
		if base == nil {
			base = context.Background()
		}
		buildCtx, cancelBuild := context.WithTimeout(base, liveBuildTimeout)
		files, disk := h.buildSnapshot(buildCtx, source, maxFiles)
		valid := buildCtx.Err() == nil
		cancelBuild()

		index.mu.Lock()
		if index.closed {
			if disk != nil {
				_ = disk.file.Close()
			}
			index.refreshing = nil
			close(done)
			index.mu.Unlock()
			return nil, nil
		}
		var reader *liveDiskIndex
		if valid && disk != nil {
			var borrowErr error
			reader, borrowErr = disk.borrow()
			if borrowErr != nil {
				_ = disk.file.Close()
				valid = false
				disk = nil
			}
		}
		if valid {
			now := h.now()
			if index.disk != nil {
				_ = index.disk.file.Close()
			}
			index.disk = disk
			index.files = files
			index.expires = now.Add(liveIndexTTL)
			if disk != nil {
				index.retainDisk()
			} else {
				if index.diskTimer != nil {
					index.diskTimer.Stop()
					index.diskTimer = nil
				}
				index.diskUntil = time.Time{}
			}
		} else if disk != nil {
			_ = disk.file.Close()
		}
		index.refreshing = nil
		close(done)
		index.mu.Unlock()
		return files, reader
	}
	return nil, nil
}

func (h *LiveFiles) buildSnapshot(ctx context.Context, source string, maxFiles int) ([]liveIndexEntry, *liveDiskIndex) {
	files := []liveIndexEntry{}
	var disk *liveDiskIndex
	nameBytes := 0
	complete := h.listSourceWithWalk(ctx, source, strata.NodeFilesRequest{}, func(f strata.FileInfo, err error) bool {
		if err != nil {
			return false
		}
		if len(files) >= maxFiles || nameBytes+len(f.Name) > liveIndexMaxNameBytes {
			if disk == nil {
				disk, err = h.newDiskIndex()
				if err != nil {
					return false
				}
			}
			if disk.appendRun(ctx, files) != nil {
				return false
			}
			clear(files)
			files = files[:0]
			nameBytes = 0
		}
		files = append(files, liveIndexEntry{f.Name, f.Size, f.BirthTime, f.ModifyTime})
		nameBytes += len(f.Name)
		return true
	}, walkLiveIndex)
	if complete && ctx.Err() == nil {
		if disk == nil {
			slices.SortFunc(files, func(a, b liveIndexEntry) int { return strings.Compare(a.name, b.name) })
			return files, nil
		}
		if disk.appendRun(ctx, files) == nil {
			return nil, disk
		}
	}
	if disk != nil {
		_ = disk.file.Close()
	}
	return nil, nil
}
