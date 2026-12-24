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
	hotIndexTTL          = 2 * time.Second
	hotIndexMaxFiles     = 100000
	hotIndexMaxNameBytes = 16 << 20
	hotBuildTimeout      = 30 * time.Second
)

// hotIndex caches a source's directory listing for hotIndexTTL. An unsuccessful
// refresh falls back to walking the source and is never published.
type hotIndex struct {
	mu         sync.Mutex
	now        func() time.Time
	closed     bool
	files      []hotIndexEntry
	disk       *hotDiskIndex
	expires    time.Time
	refreshing chan struct{}
	diskTimer  *time.Timer
	diskUntil  time.Time
}

type hotIndexEntry struct {
	name       string
	size, born int64
	modified   time.Time
}

func (i *hotIndex) clock() time.Time {
	if i.now != nil {
		return i.now()
	}
	return time.Now()
}

func (i *hotIndex) close() error {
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

func (h *HotFiles) indexedSource(ctx context.Context, source string, req strata.LocalFilesRequest, yield func(strata.FileInfo, error) bool) bool {
	prefix := strata.LocalFileCursor(source, "")
	after, sameSource := strings.CutPrefix(req.After, prefix)
	if !sameSource {
		if prefix < req.After {
			return true
		}
		after = ""
	}
	files, disk := h.snapshot(ctx, source, hotIndexMaxFiles, req.After != "")
	if files == nil && disk == nil {
		return h.listSourceWithWalk(ctx, source, req, yield, walkHotIndex)
	}
	remaining := req.Limit
	keepGoing := true
	visit := func(f hotIndexEntry) bool {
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
	start, found := slices.BinarySearchFunc(files, after, func(f hotIndexEntry, name string) int {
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

func (f hotIndexEntry) file(source string) strata.FileInfo {
	return strata.FileInfo{Location: strata.LocationLocal, Source: source, Name: f.name, Size: f.size, BirthTime: f.born, ModifyTime: f.modified}
}

// retainDisk is called with the index locked. Only the owner descriptor is
// closed at expiration; active readers own duplicated descriptors.
func (i *hotIndex) retainDisk() {
	i.diskUntil = i.clock().Add(hotDiskIdle)
	if i.diskTimer == nil {
		i.diskTimer = time.AfterFunc(hotDiskIdle, i.expireDisk)
	}
}

func (i *hotIndex) expireDisk() {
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

func (h *HotFiles) snapshot(ctx context.Context, source string, maxFiles int, continuing bool) ([]hotIndexEntry, *hotDiskIndex) {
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
		buildCtx, cancelBuild := context.WithTimeout(base, hotBuildTimeout)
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
		var reader *hotDiskIndex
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
			index.expires = now.Add(hotIndexTTL)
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

func (h *HotFiles) buildSnapshot(ctx context.Context, source string, maxFiles int) ([]hotIndexEntry, *hotDiskIndex) {
	files := []hotIndexEntry{}
	var disk *hotDiskIndex
	nameBytes := 0
	complete := h.listSourceWithWalk(ctx, source, strata.LocalFilesRequest{}, func(f strata.FileInfo, err error) bool {
		if err != nil {
			return false
		}
		if len(files) >= maxFiles || nameBytes+len(f.Name) > hotIndexMaxNameBytes {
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
		files = append(files, hotIndexEntry{f.Name, f.Size, f.BirthTime, f.ModifyTime})
		nameBytes += len(f.Name)
		return true
	}, walkHotIndex)
	if complete && ctx.Err() == nil {
		if disk == nil {
			slices.SortFunc(files, func(a, b hotIndexEntry) int { return strings.Compare(a.name, b.name) })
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
