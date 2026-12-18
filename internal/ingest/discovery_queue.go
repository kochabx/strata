package ingest

import (
	"cmp"
	"context"
	"slices"

	"github.com/kochabx/strata/internal/strata"
)

func sendFile(ctx context.Context, fileCh chan<- *strata.LockedFile, file *strata.LockedFile) bool {
	select {
	case fileCh <- file:
		return true
	case <-ctx.Done():
		return false
	}
}

func releaseLockedFiles(files []*strata.LockedFile) {
	for _, file := range files {
		releaseLockedFile(file)
	}
}

func releaseLockedFile(file *strata.LockedFile) {
	file.Release()
}

// keepLRUFile maintains a max-heap; callers must not reorder it between inserts.
func keepLRUFile(files []*strata.LockedFile, file *strata.LockedFile, maxFiles int) []*strata.LockedFile {
	h := lruHeap(files)
	if maxFiles <= 0 {
		return append(files, file)
	}
	if len(h) < maxFiles {
		h = append(h, file)
		for child := len(h) - 1; child > 0; {
			parent := (child - 1) / 2
			if !h.Less(child, parent) {
				break
			}
			h.Swap(child, parent)
			child = parent
		}
		return h
	}
	if compareLRUFiles(file, h[0]) < 0 {
		releaseLockedFile(h[0])
		h[0] = file
		for parent := 0; ; {
			left := 2*parent + 1
			if left >= len(h) {
				break
			}
			child := left
			if right := left + 1; right < len(h) && h.Less(right, left) {
				child = right
			}
			if !h.Less(child, parent) {
				break
			}
			h.Swap(child, parent)
			parent = child
		}
	} else {
		releaseLockedFile(file)
	}
	return h
}

type lruHeap []*strata.LockedFile

func (h lruHeap) Len() int           { return len(h) }
func (h lruHeap) Less(i, j int) bool { return compareLRUFiles(h[j], h[i]) < 0 }
func (h lruHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *lruHeap) Push(v any)        { *h = append(*h, v.(*strata.LockedFile)) }

func (h *lruHeap) Pop() any {
	files := *h
	last := files[len(files)-1]
	*h = files[:len(files)-1]
	return last
}

func sortLRUFiles(files []*strata.LockedFile) {
	slices.SortFunc(files, compareLRUFiles)
}

func compareLRUFiles(left, right *strata.LockedFile) int {
	if order := cmp.Compare(left.File.Metadata.AccessTime, right.File.Metadata.AccessTime); order != 0 {
		return order
	}
	return cmp.Compare(left.File.Metadata.ChangeTime, right.File.Metadata.ChangeTime)
}
