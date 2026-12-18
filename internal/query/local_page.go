package query

import (
	"cmp"
	"container/heap"

	"github.com/kochabx/strata/internal/strata"
)

type localFileHeap []strata.FileInfo

func compareLocalFiles(a, b strata.FileInfo) int {
	return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.Name, b.Name))
}

func (h localFileHeap) Len() int           { return len(h) }
func (h localFileHeap) Less(i, j int) bool { return compareLocalFiles(h[i], h[j]) > 0 }
func (h localFileHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *localFileHeap) Push(v any)        { *h = append(*h, v.(strata.FileInfo)) }
func (h *localFileHeap) Pop() any {
	last := len(*h) - 1
	file := (*h)[last]
	(*h)[last] = strata.FileInfo{}
	*h = (*h)[:last]
	return file
}

func (h *localFileHeap) keep(f strata.FileInfo) {
	if compareLocalFiles(f, (*h)[0]) < 0 {
		(*h)[0] = f
		heap.Fix(h, 0)
	}
}
