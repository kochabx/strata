package ingest

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

func TestLRUHeapKeepsOldestAndReleasesAllOtherLocks(t *testing.T) {
	locker := fs.NewFileLocker()
	var files []*strata.LockedFile
	for _, n := range rand.Perm(1000) {
		files = keepLRUFile(files, testFileWithAccess(t, locker, fmt.Sprint(n), int64(n)), 32)
	}
	sortLRUFiles(files)
	for i, file := range files {
		if file.File.Metadata.AccessTime != int64(i) {
			t.Fatalf("candidate %d: %+v", i, file.File.Metadata)
		}
	}
	releaseLockedFiles(files)
	for i := range 1000 {
		if locker.IsLocked(fmt.Sprint(i)) {
			t.Fatalf("lock leaked: %d", i)
		}
	}
}

func BenchmarkLRUHeap(b *testing.B) {
	inputs := make([]*strata.LockedFile, 10000)
	for i := range inputs {
		inputs[i] = &strata.LockedFile{File: &strata.SourceFile{Metadata: strata.FileMetadata{AccessTime: int64(len(inputs) - i)}}}
	}
	for b.Loop() {
		var files []*strata.LockedFile
		for _, file := range inputs {
			files = keepLRUFile(files, file, 256)
		}
	}
}
