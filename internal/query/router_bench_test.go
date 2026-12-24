package query

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// slowObjects adds a fixed delay to every ranged read, like S3 GETs.
type slowObjects struct {
	data  map[string][]byte
	delay time.Duration
	reads *atomic.Int64
}

func (s slowObjects) ReaderAt(_ context.Context, key string, _ int64) io.ReaderAt {
	return slowReaderAt{bytes.NewReader(s.data[key]), s.delay, s.reads}
}

type slowReaderAt struct {
	r     io.ReaderAt
	delay time.Duration
	reads *atomic.Int64
}

func (s slowReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if s.reads != nil {
		s.reads.Add(1)
	}
	time.Sleep(s.delay)
	return s.r.ReadAt(p, off)
}

// BenchmarkArchivedSearchRemote searches four ~16 MiB seekable archives
// through a cold cache with 20ms per range read.
func BenchmarkArchivedSearchRemote(b *testing.B) {
	benchmarkArchivedSearchRemote(b, 1)
}

func BenchmarkArchivedSearchColdClients(b *testing.B) {
	benchmarkArchivedSearchRemote(b, 4)
}

func benchmarkArchivedSearchRemote(b *testing.B, clients int) {
	const files = 4
	var reads atomic.Int64
	objects := slowObjects{data: map[string][]byte{}, delay: 20 * time.Millisecond, reads: &reads}
	archives := &memArchives{}
	var raw int64
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range files {
		var text bytes.Buffer
		for j := 0; text.Len() < 16<<20; j++ {
			fmt.Fprintf(&text, "2026-12-03T10:00:00Z INFO request id=%d trace=%016x user=%08x path=/api/v1/orders status=200 took=%dms\n",
				j, rng.Uint64(), rng.Uint32(), j%500)
			if j == 100000 {
				text.WriteString("2026-12-03T10:00:00Z ERROR needle-7f3a failed\n")
			}
		}
		var buf bytes.Buffer
		w, _ := content.NewSeekableWriter(&buf, 3, content.DefaultFrameSize)
		w.Write(text.Bytes())
		w.Close()
		key := fmt.Sprintf("k/%d", i)
		objects.data[key] = buf.Bytes()
		raw += int64(text.Len())
		archives.files = append(archives.files, &strata.File{
			ID: int64(i + 1), SourceName: "api", Name: fmt.Sprintf("app-%d.log", i),
			Metadata: strata.FileMetadata{Size: int64(text.Len()), BirthTime: int64(100 + i)},
			Object:   strata.ArchivedObject{Key: key, Size: int64(buf.Len()), Compressed: true, Seekable: true},
		})
	}
	b.SetBytes(raw * int64(clients))
	for b.Loop() {
		router := NewRouter(Config{CacheBytes: 256 << 20, CacheTTL: time.Minute}, Deps{Archives: archives, Objects: objects})
		search := func() {
			result, err := router.Search(b.Context(), SearchRequest{
				Scope: strata.ScopeArchived, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "needle-7f3a",
			})
			if err != nil || len(result.Files) != files {
				b.Errorf("files=%d err=%v", len(result.Files), err)
				return
			}
			for _, f := range result.Files {
				if len(f.Matches) != 1 || f.Error != "" {
					b.Errorf("file %s: matches=%d err=%s", f.Name, len(f.Matches), f.Error)
				}
			}
		}
		if clients == 1 {
			search()
		} else {
			var wg sync.WaitGroup
			for range clients {
				wg.Go(search)
			}
			wg.Wait()
		}
	}
	b.ReportMetric(float64(reads.Load())/float64(b.N), "range/op")
}

type measuredRangeReader struct {
	data            []byte
	requests, bytes int64
}

func (r *measuredRangeReader) ReadAt(p []byte, off int64) (int, error) {
	r.requests++
	n, err := bytes.NewReader(r.data).ReadAt(p, off)
	r.bytes += int64(n)
	return n, err
}

func BenchmarkFrameCacheBlockSize(b *testing.B) {
	const objectSize = 16 << 20
	data := make([]byte, objectSize)
	for _, access := range []string{"random-small", "sequential"} {
		for _, block := range []int64{64 << 10, 256 << 10, cacheBlockBytes} {
			b.Run(fmt.Sprintf("%s/block=%d", access, block), func(b *testing.B) {
				source := &measuredRangeReader{data: data}
				step := 8 << 10
				if access == "sequential" {
					step = 64 << 10
				}
				buf := make([]byte, step)
				var hits, misses int64
				for b.Loop() {
					cache := newFrameCache(4<<20, time.Minute, block)
					reader := cache.ReaderAt("archive", source, objectSize)
					for i := range 256 {
						offset := i * step
						if access == "random-small" {
							offset = (i * 499979) % (objectSize - step)
						}
						if _, err := reader.ReadAt(buf, int64(offset)); err != nil {
							b.Fatal(err)
						}
					}
					h, m, _ := cache.Stats()
					hits, misses = hits+h, misses+m
				}
				b.SetBytes(int64(256 * step))
				b.ReportMetric(float64(source.requests)/float64(b.N), "range/op")
				b.ReportMetric(float64(source.bytes)/float64(b.N), "remote-B/op")
				b.ReportMetric(float64(source.bytes)/float64(b.N*256*step), "read-amplification")
				b.ReportMetric(float64(hits)/float64(hits+misses)*100, "hit-%")
			})
		}
	}
}
