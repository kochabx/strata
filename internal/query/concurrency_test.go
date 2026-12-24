package query

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// pageLog records every page of a search, cursors included.
func pageLog(t *testing.T, router *Router, req SearchRequest) string {
	t.Helper()
	var b strings.Builder
	for calls := 0; ; calls++ {
		if calls > 500 {
			t.Fatal("cursor does not advance")
		}
		result, err := router.Search(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "page %d\n", calls)
		for _, f := range result.Files {
			fmt.Fprintf(&b, "  %s/%s/%d err=%q more=%v:", f.Location, f.Name, f.ID, f.Error, f.MoreMatches)
			for _, m := range f.Matches {
				fmt.Fprintf(&b, " %d", m.Line)
			}
			b.WriteString("\n")
		}
		state, err := decodeCursor(result.NextCursor)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "  next=%+v\n", state)
		if req.Cursor = result.NextCursor; req.Cursor == "" {
			return b.String()
		}
	}
}

// Concurrent scanning must return exactly the pages a serial scan returns.
func TestConcurrentSearchPagesMatchSerial(t *testing.T) {
	dir := t.TempDir()
	for i := range 7 {
		text := lines(fmt.Sprintf("ERROR live%d", i), 5+i*7)
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("live-%d.log", i)), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	objects := &memObjects{data: map[string][]byte{}}
	archives := &memArchives{}
	for i := range 9 {
		text := lines(fmt.Sprintf("ERROR cold%d", i), 3+i*11)
		key := fmt.Sprintf("k/%d", i)
		if i%4 != 3 { // every fourth object is missing and reports an error
			objects.data[key] = seekable(t, text, 128)
		}
		archives.files = append(archives.files, &strata.File{
			ID: int64(i + 1), MachineID: "m1", SourceName: "api", Name: fmt.Sprintf("cold-%d.log", i),
			Metadata: strata.FileMetadata{Size: int64(len(text)), BirthTime: int64(1000 - i)},
			Object:   strata.ArchivedObject{Key: key, Size: int64(len(objects.data[key])), Compressed: true, Seekable: true},
		})
	}
	nodes := NewLocalNodes(NewLocal("m1", dirStore{"api": dir}))
	for _, chunk := range []int64{150, 400, 0} {
		for _, limit := range []int{1, 3, 10} {
			req := SearchRequest{Scope: strata.ScopeAll, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR", MaxMatches: limit}
			var want string
			for _, workers := range []int{1, 2, 4, 10} {
				router := NewRouter(Config{ScanChunkBytes: chunk, SearchConcurrency: workers, CacheBytes: 1 << 20, CacheTTL: time.Minute},
					Deps{Archives: archives, Objects: objects, Nodes: nodes})
				got := pageLog(t, router, req)
				if workers == 1 {
					want = got
					if !strings.Contains(got, "cold-8.log") || !strings.Contains(got, "live-6.log") {
						t.Fatalf("serial scan missed files:\n%s", got)
					}
					continue
				}
				if got != want {
					t.Fatalf("chunk=%d limit=%d workers=%d differs\nserial:\n%s\nconcurrent:\n%s", chunk, limit, workers, want, got)
				}
			}
		}
	}
}

// ctxObjects fails reads once the request context is cancelled.
type ctxObjects struct{ data map[string][]byte }

func (o ctxObjects) ReaderAt(ctx context.Context, key string, _ int64) io.ReaderAt {
	return ctxReaderAt{ctx: ctx, r: bytes.NewReader(o.data[key])}
}

type ctxReaderAt struct {
	ctx context.Context
	r   *bytes.Reader
}

func (c ctxReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.ReadAt(p, off)
}

// Once a file stops inside its slice the page ends there; later files in the
// page are cancelled and never reported.
func TestConcurrentSearchStopsAtFirstUnfinishedFile(t *testing.T) {
	objects := ctxObjects{data: map[string][]byte{}}
	archives := &memArchives{}
	for i := range 5 {
		text := lines(fmt.Sprintf("ERROR f%d", i), 200)
		key := fmt.Sprintf("k/%d", i)
		objects.data[key] = []byte(text)
		archives.files = append(archives.files, &strata.File{
			ID: int64(i + 1), SourceName: "api", Name: fmt.Sprintf("f%d.log", i),
			Metadata: strata.FileMetadata{Size: int64(len(text)), BirthTime: int64(100 - i)},
			Object:   strata.ArchivedObject{Key: key, Size: int64(len(text))},
		})
	}
	router := NewRouter(Config{ScanChunkBytes: 64 << 10, SearchConcurrency: 4}, Deps{Archives: archives, Objects: objects})
	result, err := router.Search(t.Context(), SearchRequest{
		Scope: strata.ScopeArchived, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR", MaxMatches: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Files) != 1 || result.Files[0].Name != "f0.log" || !result.Files[0].MoreMatches || result.NextCursor == "" {
		t.Fatalf("result=%+v", result)
	}
}

// Parallel frame decoding asks for the same cache block at once; it must be
// read from storage only once.
func TestFrameCacheSharesConcurrentMisses(t *testing.T) {
	cache := NewFrameCache(8*cacheBlockBytes, time.Minute)
	data := bytes.Repeat([]byte("y"), 2*cacheBlockBytes)
	var reads atomic.Int64
	slow := slowCounting{r: bytes.NewReader(data), n: &reads}
	ra := cache.ReaderAt("obj", slow, int64(len(data)))
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			buf := make([]byte, 100)
			if _, err := ra.ReadAt(buf, int64(i*1000)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if reads.Load() != 1 {
		t.Fatalf("reads=%d, want one shared read", reads.Load())
	}
}

type slowCounting struct {
	r *bytes.Reader
	n *atomic.Int64
}

func (s slowCounting) ReadAt(p []byte, off int64) (int, error) {
	s.n.Add(1)
	time.Sleep(20 * time.Millisecond)
	return s.r.ReadAt(p, off)
}

// The agent compiles each distinct rule set once and reuses it.
func TestLocalReusesCompiledRedactors(t *testing.T) {
	local := NewLocal("m1", dirStore{})
	rules := []strata.RedactRule{{Name: "phone", Pattern: `1[3-9]\d{9}`, KeepPrefix: 3, KeepSuffix: 4, Searchable: true}}
	first, err := local.redactor(rules)
	if err != nil || first == nil {
		t.Fatalf("redactor=%v err=%v", first, err)
	}
	same, _ := local.redactor(slices.Clone(rules))
	other, _ := local.redactor([]strata.RedactRule{{Name: "phone", Pattern: `1[3-9]\d{9}`, KeepPrefix: 3, KeepSuffix: 3}})
	if same != first || other == first {
		t.Fatal("cache keyed incorrectly")
	}
	if r, err := local.redactor(nil); r != nil || err != nil {
		t.Fatalf("no rules: %v %v", r, err)
	}
	if _, err := local.redactor([]strata.RedactRule{{Name: "bad", Pattern: "("}}); err == nil {
		t.Fatal("invalid rule accepted")
	}
	for i := range maxCachedRedactors + 3 {
		if _, err := local.redactor([]strata.RedactRule{{Name: fmt.Sprint(i), Pattern: "x"}}); err != nil {
			t.Fatal(err)
		}
	}
	if len(local.redactors) > maxCachedRedactors {
		t.Fatalf("cache grew to %d", len(local.redactors))
	}
}

type blockingCacheRead struct {
	started chan struct{}
	release <-chan struct{}
}

func (r blockingCacheRead) ReadAt(p []byte, _ int64) (int, error) {
	close(r.started)
	<-r.release
	return len(p), nil
}

func TestFrameCacheLoadLimitCancellation(t *testing.T) {
	cache := NewFrameCache(1, time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := cache.ReaderAt("first", blockingCacheRead{started, release}, cacheBlockBytes).ReadAt(make([]byte, 1), 0)
		done <- err
	}()
	defer func() {
		close(release)
		if err := <-done; err != nil {
			t.Error(err)
		}
		_, _, _, active := cache.LoadStats()
		if active != 0 {
			t.Errorf("in-flight bytes after completion: %d", active)
		}
	}()
	<-started
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	reader := cache.ReaderAtContext(ctx, "second", panicReaderAt{shouldPanic: true}, cacheBlockBytes)
	if _, err := reader.ReadAt(make([]byte, 1), 0); err != context.DeadlineExceeded {
		t.Fatalf("queued read error = %v", err)
	}
	loads, _, _, active := cache.LoadStats()
	if loads != 1 || active != cacheBlockBytes {
		t.Fatalf("loads=%d in-flight bytes=%d", loads, active)
	}
}

type cancellableCacheLeader struct{}

func (cancellableCacheLeader) ReadAt([]byte, int64) (int, error) {
	return 0, fmt.Errorf("expected contextual read")
}

func (cancellableCacheLeader) ReadAtContext(ctx context.Context, _ []byte, _ int64) (int, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func TestFrameCacheWaiterRetriesCancelledLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := NewFrameCache(cacheBlockBytes, time.Minute)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		errorsFromReads := make(chan error, 2)
		go func() {
			r := cache.ReaderAtContext(ctx, "shared", cancellableCacheLeader{}, 1)
			_, err := r.ReadAt(make([]byte, 1), 0)
			errorsFromReads <- err
		}()
		synctest.Wait()
		go func() {
			r := cache.ReaderAtContext(t.Context(), "shared", bytes.NewReader([]byte("x")), 1)
			_, err := r.ReadAt(make([]byte, 1), 0)
			errorsFromReads <- err
		}()
		synctest.Wait()
		cancel()
		first, second := <-errorsFromReads, <-errorsFromReads
		if !((first == nil && second == context.Canceled) || (second == nil && first == context.Canceled)) {
			t.Fatalf("expected one successful retry: %v, %v", first, second)
		}
		loads, waiters, _, active := cache.LoadStats()
		if loads != 2 || waiters != 1 || active != 0 {
			t.Fatalf("loads=%d waiters=%d in-flight bytes=%d", loads, waiters, active)
		}
	})
}

func TestFrameCacheShortReadsReleaseBudget(t *testing.T) {
	cache := NewFrameCache(cacheBlockBytes, time.Minute)
	reader := cache.ReaderAt("object", bytes.NewReader([]byte("x")), 2)
	if _, err := reader.ReadAt(make([]byte, 2), 0); err != io.ErrUnexpectedEOF {
		t.Fatalf("short read error=%v", err)
	}
	loads, _, _, active := cache.LoadStats()
	if loads != 1 || active != 0 {
		t.Fatalf("loads=%d in-flight=%d", loads, active)
	}
	reader = cache.ReaderAt("object", bytes.NewReader([]byte("xy")), 2)
	data := make([]byte, 2)
	if _, err := reader.ReadAt(data, 0); err != nil || string(data) != "xy" {
		t.Fatalf("retry data=%q err=%v", data, err)
	}
}
