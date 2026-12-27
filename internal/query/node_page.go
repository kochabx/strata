package query

import (
	"cmp"
	"container/heap"

	"github.com/kochabx/strata/internal/strata"
)

type liveFileHeap []strata.FileInfo

func compareLiveFiles(a, b strata.FileInfo) int {
	return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.Name, b.Name))
}

func (h liveFileHeap) Len() int           { return len(h) }
func (h liveFileHeap) Less(i, j int) bool { return compareLiveFiles(h[i], h[j]) > 0 }
func (h liveFileHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *liveFileHeap) Push(v any)        { *h = append(*h, v.(strata.FileInfo)) }
func (h *liveFileHeap) Pop() any {
	last := len(*h) - 1
	file := (*h)[last]
	(*h)[last] = strata.FileInfo{}
	*h = (*h)[:last]
	return file
}

func (h *liveFileHeap) keep(f strata.FileInfo) {
	if compareLiveFiles(f, (*h)[0]) < 0 {
		(*h)[0] = f
		heap.Fix(h, 0)
	}
}
