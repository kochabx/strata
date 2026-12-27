package query

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type aggregateTimeoutReader struct {
	io.ReaderAt
	blocked *atomic.Bool
}

func (r aggregateTimeoutReader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if off >= 256<<10 && r.blocked.CompareAndSwap(false, true) {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return r.ReadAt(p, off)
}

type aggregateTimeoutObjects struct {
	data    map[string][]byte
	blocked *atomic.Bool
}

func (s aggregateTimeoutObjects) ReaderAt(_ context.Context, key string, _ int64) io.ReaderAt {
	return aggregateTimeoutReader{bytes.NewReader(s.data[key]), s.blocked}
}

type aggregateTimeoutStore struct {
	dirStore
	blocked *atomic.Bool
}

func (s aggregateTimeoutStore) Open(ctx context.Context, source, name string) (LiveFile, error) {
	f, err := s.dirStore.Open(ctx, source, name)
	if err != nil {
		return nil, err
	}
	return aggregateTimeoutHotFile{f.(osLiveFile), s.blocked}, nil
}

type aggregateTimeoutHotFile struct {
	osLiveFile
	blocked *atomic.Bool
}

func (f aggregateTimeoutHotFile) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	return (aggregateTimeoutReader{f.osLiveFile, f.blocked}).ReadAtContext(ctx, p, off)
}

func TestAggregateResumesTimedOutFile(t *testing.T) {
	for _, scope := range []strata.Scope{strata.ScopeLive, strata.ScopeArchived, strata.ScopeAll} {
		t.Run(string(scope), func(t *testing.T) {
			const pairs = 12000
			a, b := "{\"status\":\"a\"}\n", "{\"status\":\"b\"}\n"
			log := []byte(strings.Repeat(a+b, pairs) + strings.TrimSpace(a))
			other := []byte(b)
			var blocked atomic.Bool
			dir := t.TempDir()
			for name, data := range map[string][]byte{"a.log": log, "z.log": other} {
				if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			store := dirStore{"api": dir}
			fingerprint := store.SnapshotFingerprint(t.Context(), strata.FileInfo{Source: "api", Name: "a.log"})
			archivedOnly := seekable(t, string(other), 64)
			archives := &memArchives{files: []*strata.File{
				{ID: 2, MachineID: "m1", SourceName: "api", Name: "a.log", Fingerprint: fingerprint,
					Metadata: strata.FileMetadata{Size: int64(len(log)), BirthTime: 2},
					Object:   strata.ArchivedObject{Key: "a", Size: int64(len(log))}},
				{ID: 1, MachineID: "m1", SourceName: "api", Name: "archive-only.log",
					Metadata: strata.FileMetadata{Size: int64(len(other)), BirthTime: 1},
					Object:   strata.ArchivedObject{Key: "only", Size: int64(len(archivedOnly)), Compressed: true}},
			}}
			router := NewRouter(Config{ScanChunkBytes: 16 << 10, ScanChunkTimeout: 150 * time.Millisecond}, Deps{
				Nodes:    NewDirectNodes(NewNodeReader("m1", aggregateTimeoutStore{store, &blocked})),
				Archives: archives,
				Objects:  aggregateTimeoutObjects{map[string][]byte{"a": log, "only": archivedOnly}, &blocked},
			})
			req := AggregateRequest{
				Scope: scope, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}},
				Spec: strata.AggregateSpec{GroupBy: []string{"status"}},
			}
			counts := make(map[string]int64)
			var total, scanned int64
			for page := 0; ; page++ {
				res, err := router.Aggregate(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				if len(res.Warnings) != 0 {
					t.Fatalf("unexpected warnings: %+v", res.Warnings)
				}
				if page == 0 && (!blocked.Load() || res.NextCursor == "" || res.Stats.StopReason != "deadline" ||
					res.TotalMatched <= 0 || res.TotalMatched >= pairs*2+1) {
					t.Fatalf("expected a partially counted first page: %+v", res)
				}
				total += res.TotalMatched
				scanned += res.Stats.ScannedBytes
				for _, bucket := range res.Buckets {
					counts[bucket.Values[0]] += bucket.Count
					if bucket.Files > int(res.Stats.ScannedFiles) {
						t.Fatalf("byte slices inflated bucket file count: %+v", bucket)
					}
				}
				if res.NextCursor == "" {
					if res.Stats.StopReason != "complete" {
						t.Fatalf("unexpected final stop: %+v", res.Stats)
					}
					break
				}
				if res.NextCursor == req.Cursor || page >= 5 {
					t.Fatalf("aggregation did not complete at page %d", page)
				}
				req.Cursor = res.NextCursor
			}
			wantB := int64(pairs)
			wantBytes := int64(len(log))
			if scope != strata.ScopeArchived {
				wantB++
				wantBytes += int64(len(other))
			}
			if scope != strata.ScopeLive {
				wantB++
				wantBytes += int64(len(other))
			}
			if counts["a"] != pairs+1 || counts["b"] != wantB || total != pairs+1+wantB || scanned != wantBytes {
				t.Fatalf("got counts %v total %d bytes %d, want a=%d b=%d bytes=%d", counts, total, scanned, pairs+1, wantB, wantBytes)
			}
		})
	}
}
