package fs_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
	"testing"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type benchmarkStore struct{ *fs.LiveFiles }

func (s benchmarkStore) Open(ctx context.Context, source, name string) (query.LiveFile, error) {
	return s.LiveFiles.Open(ctx, source, name)
}

func BenchmarkAgentFiles(b *testing.B) {
	b.Run("indexed", func(b *testing.B) { benchmarkAgentFiles(b, 12000, true) })
	b.Run("over-capacity", func(b *testing.B) { benchmarkAgentFiles(b, 105000, true) })
}
func benchmarkAgentFiles(b *testing.B, count int, continuous bool) {
	const pageSize = 512
	dir := b.TempDir()
	for i := range count {
		subdir := filepath.Join(dir, fmt.Sprintf("pod-%03d", i/100))
		if i%100 == 0 {
			if err := os.Mkdir(subdir, 0700); err != nil {
				b.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(subdir, fmt.Sprintf("log-%04d.log", i)), nil, 0600); err != nil {
			b.Fatal(err)
		}
	}
	cases := []string{"cold-first-page"}
	if continuous {
		cases = append(cases, "continuous-pages")
	}
	for _, name := range cases {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				store := benchmarkStore{fs.NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)}
				local := query.NewNodeReader("agent", store)
				req := strata.NodeFilesRequest{Source: "logs", Limit: pageSize}
				total := 0
				previous := ""
				for {
					listing, err := local.Files(b.Context(), req)
					if err != nil {
						b.Fatal(err)
					}
					files := listing.Files
					for _, f := range files {
						if f.Name <= previous {
							b.Fatalf("duplicate or out-of-order result: %q after %q", f.Name, previous)
						}
						previous = f.Name
					}
					total += len(files)
					if name == "cold-first-page" || len(files) < pageSize {
						break
					}
					last := files[len(files)-1]
					req.After = strata.LiveFileCursor(last.Source, last.Name)
				}
				if (name == "cold-first-page" && total != pageSize) || (name == "continuous-pages" && total != count) {
					b.Fatalf("listed %d files", total)
				}
			}
		})
	}
}

// BenchmarkFlatMillionPages expects log-0000000.log through log-0999999.log
// in a single directory. Build the fixture outside the benchmark process so
// process peak RSS covers the scan and pagination, not fixture creation.
func BenchmarkFlatMillionPages(b *testing.B) {
	benchmarkFlatMillion(b, func(local *query.NodeReader) func(context.Context) ([]strata.FileInfo, bool, error) {
		req := strata.NodeFilesRequest{Source: "logs", Limit: flatPageSize}
		return func(ctx context.Context) ([]strata.FileInfo, bool, error) {
			listing, err := local.Files(ctx, req)
			files := listing.Files
			more := len(files) == req.Limit
			if more {
				req.After = strata.LiveFileCursor("logs", files[len(files)-1].Name)
			}
			return files, more, err
		}
	})
}

// BenchmarkFlatMillionQueryPages walks the same fixture through Router.Files
// and passes its opaque continuation back unchanged.
func BenchmarkFlatMillionQueryPages(b *testing.B) {
	benchmarkFlatMillion(b, func(local *query.NodeReader) func(context.Context) ([]strata.FileInfo, bool, error) {
		router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{Nodes: query.NewDirectNodes(local)})
		req := query.FilesRequest{Filter: strata.Filter{SourceName: "logs"}, Limit: flatPageSize}
		return func(ctx context.Context) ([]strata.FileInfo, bool, error) {
			page, err := router.Files(ctx, req)
			req.Cursor = page.NextCursor
			return page.Files, page.NextCursor != "", err
		}
	})
}

const flatPageSize = 512

func benchmarkFlatMillion(b *testing.B, pager func(*query.NodeReader) func(context.Context) ([]strata.FileInfo, bool, error)) {
	dir := os.Getenv("STRATA_BENCH_FLAT_DIR")
	if dir == "" {
		b.Skip("set STRATA_BENCH_FLAT_DIR to the million-entry fixture")
	}
	readers, err := strconv.Atoi(os.Getenv("STRATA_BENCH_READERS"))
	if err != nil || readers < 1 {
		b.Fatal("set STRATA_BENCH_READERS to a positive integer")
	}
	const count = 1_000_000
	b.ReportAllocs()
	var peakDisk atomic.Int64
	for b.Loop() {
		store := benchmarkStore{fs.NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)}
		local := query.NewNodeReader("agent", store)
		stop := make(chan struct{})
		sampled := make(chan struct{})
		go func() {
			defer close(sampled)
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					peakDisk.Store(max(peakDisk.Load(), liveIndexDiskBytes()))
				case <-stop:
					peakDisk.Store(max(peakDisk.Load(), liveIndexDiskBytes()))
					return
				}
			}
		}()
		var group sync.WaitGroup
		for range readers {
			group.Go(func() {
				next := pager(local)
				total := 0
				for {
					files, more, err := next(b.Context())
					if err != nil {
						b.Error(err)
						return
					}
					for _, f := range files {
						n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(f.Name, "log-"), ".log"))
						if err != nil || n != total || len(f.Name) != len("log-0000000.log") {
							b.Errorf("result %d: got %q", total, f.Name)
							return
						}
						total++
					}
					if !more {
						break
					}
				}
				if total != count {
					b.Errorf("listed %d files, want %d", total, count)
				}
			})
		}
		group.Wait()
		close(stop)
		<-sampled
	}
	b.ReportMetric(float64(peakDisk.Load()), "index-disk-B/peak")
}

func liveIndexDiskBytes() int64 {
	entries, _ := os.ReadDir("/proc/self/fd")
	seen := make(map[[2]uint64]bool)
	var bytes int64
	for _, entry := range entries {
		name := filepath.Join("/proc/self/fd", entry.Name())
		target, err := os.Readlink(name)
		if err != nil || !strings.HasPrefix(filepath.Base(target), "strata-hot-index-") {
			continue
		}
		var stat unix.Stat_t
		if unix.Stat(name, &stat) != nil {
			continue
		}
		key := [2]uint64{uint64(stat.Dev), stat.Ino}
		if !seen[key] {
			seen[key] = true
			bytes += stat.Blocks * 512
		}
	}
	return bytes
}
