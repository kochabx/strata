package query

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// slowObjects adds a fixed delay to every ranged read, like S3 GETs.
type slowObjects struct {
	data  map[string][]byte
	delay time.Duration
}

func (s slowObjects) ReaderAt(_ context.Context, key string, _ int64) io.ReaderAt {
	return slowReaderAt{bytes.NewReader(s.data[key]), s.delay}
}

type slowReaderAt struct {
	r     io.ReaderAt
	delay time.Duration
}

func (s slowReaderAt) ReadAt(p []byte, off int64) (int, error) {
	time.Sleep(s.delay)
	return s.r.ReadAt(p, off)
}

// BenchmarkArchivedSearchRemote searches four ~16 MiB seekable archives
// through a cold cache with 20ms per range read.
func BenchmarkArchivedSearchRemote(b *testing.B) {
	const files = 4
	objects := slowObjects{data: map[string][]byte{}, delay: 20 * time.Millisecond}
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
	b.SetBytes(raw)
	for b.Loop() {
		router := NewRouter(Config{CacheBytes: 256 << 20, CacheTTL: time.Minute}, Deps{Archives: archives, Objects: objects})
		result, err := router.Search(b.Context(), SearchRequest{
			Scope: strata.ScopeArchived, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "needle-7f3a",
		})
		if err != nil || len(result.Files) != files {
			b.Fatalf("files=%d err=%v", len(result.Files), err)
		}
		for _, f := range result.Files {
			if len(f.Matches) != 1 || f.Error != "" {
				b.Fatalf("file %s: matches=%d err=%s", f.Name, len(f.Matches), f.Error)
			}
		}
	}
}
