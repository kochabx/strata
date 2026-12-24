package fs

import (
	"context"
	"crypto/rand"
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

// Each source retains one complete, immutable snapshot. An unsuccessful
// refresh falls back to walking the source and is never published as complete.
type hotIndex struct {
	mu         sync.Mutex
	now        func() time.Time
	files      []hotIndexEntry
	disk       *hotDiskIndex
	expires    time.Time
	refreshing chan struct{}
	diskTimer  *time.Timer
	diskUntil  time.Time
	version    string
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
	i.version = ""
	return err
}

func (h *HotFiles) indexedSource(ctx context.Context, source string, req strata.LocalFilesRequest, snapshot func(source, version string), yield func(strata.FileInfo, error) bool) bool {
	prefix := strata.LocalFileCursor(source, "")
	after, sameSource := strings.CutPrefix(req.After, prefix)
	if !sameSource {
		if prefix < req.After {
			return true
		}
		after = ""
	}
	expected := ""
	if sameSource {
		expected = req.Snapshot
	}
	files, disk, version := h.snapshot(ctx, source, hotIndexMaxFiles, req.After != "", expected)
	if expected != "" && expected != version {
		if ctx.Err() != nil {
			return yield(strata.FileInfo{}, ctx.Err())
		}
		return yield(strata.FileInfo{}, strata.ErrFileSnapshotExpired)
	}
	if files == nil && disk == nil {
		// The query layer selects the page from these candidates. Use the
		// same bounded directory enumeration if the disk cannot cache them.
		if req.TrackSnapshot && snapshot != nil {
			// A streaming fallback has no retained version to resume.
			snapshot(source, rand.Text())
		}
		return h.listSourceWithWalk(ctx, source, req, yield, walkHotIndex)
	}
	if snapshot != nil {
		snapshot(source, version)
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

func (h *HotFiles) snapshot(ctx context.Context, source string, maxFiles int, continuing bool, expected string) ([]hotIndexEntry, *hotDiskIndex, string) {
	index := h.indexes[source]
	for ctx.Err() == nil {
		index.mu.Lock()
		now := h.now()
		fresh := now.Before(index.expires)
		diskFresh := index.disk != nil && now.Before(index.diskUntil)
		version := index.version
		if expected != "" && (version != expected || !diskFresh && (!fresh || index.files == nil)) {
			index.mu.Unlock()
			return nil, nil, ""
		}
		if diskFresh {
			disk, err := index.disk.borrow()
			if err != nil {
				index.mu.Unlock()
				return nil, nil, ""
			}
			if continuing {
				index.retainDisk()
			}
			index.mu.Unlock()
			return nil, disk, version
		}
		if fresh && (expected == "" || index.files != nil) {
			files := index.files
			if expected != "" {
				index.expires = now.Add(hotIndexTTL)
			}
			index.mu.Unlock()
			return files, nil, version
		}
		if expected != "" {
			index.mu.Unlock()
			return nil, nil, ""
		}
		if pending := index.refreshing; pending != nil {
			index.mu.Unlock()
			select {
			case <-pending:
				continue
			case <-ctx.Done():
				return nil, nil, ""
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
		version = ""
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
			if files != nil || disk != nil {
				version = rand.Text()
			}
			index.version = version
			if index.disk != nil {
				_ = index.disk.file.Close()
			}
			index.disk = disk
			index.files = files
			index.expires = h.now().Add(hotIndexTTL)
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
		return files, reader, version
	}
	return nil, nil, ""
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
