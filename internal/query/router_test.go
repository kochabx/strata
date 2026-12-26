package query

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

// memArchives is an in-memory ArchiveReader ordered like the repository.
type memArchives struct{ files []*strata.File }

func (m *memArchives) Query(_ context.Context, f strata.Filter, page strata.PageRequest) (strata.Page, error) {
	var out []*strata.File
	after, _ := strata.DecodeCursor(page.Cursor)
	for _, file := range m.files {
		if f.SourceName != "" && file.SourceName != f.SourceName || f.Name != "" && file.Name != f.Name ||
			f.MachineID != "" && file.MachineID != f.MachineID || f.Contains != "" && !strings.Contains(file.Name, f.Contains) {
			continue
		}
		if after != nil && !(file.Metadata.BirthTime < after.BirthTime || file.Metadata.BirthTime == after.BirthTime && file.ID < after.ID) {
			continue
		}
		out = append(out, file)
	}
	slices.SortFunc(out, func(a, b *strata.File) int {
		if a.Metadata.BirthTime != b.Metadata.BirthTime {
			return int(b.Metadata.BirthTime - a.Metadata.BirthTime)
		}
		return int(b.ID - a.ID)
	})
	limit := page.EffectiveLimit()
	result := strata.Page{Files: out[:min(limit, len(out))]}
	if len(out) > limit {
		result.NextCursor = strata.EncodeCursor(out[limit-1])
	}
	return result, nil
}

func (m *memArchives) FindByID(_ context.Context, id int64) (*strata.File, error) {
	for _, f := range m.files {
		if f.ID == id {
			return f, nil
		}
	}
	return nil, strata.ErrNotFound
}

type memObjects struct {
	data  map[string][]byte
	reads atomic.Int64
}

func (m *memObjects) ReaderAt(_ context.Context, key string, _ int64) io.ReaderAt {
	data, ok := m.data[key]
	if !ok {
		return errReaderAt{strata.ErrObjectArchived}
	}
	return countingReaderAt{bytes.NewReader(data), &m.reads}
}

type countingReaderAt struct {
	r *bytes.Reader
	n *atomic.Int64
}

func (c countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.n.Add(1)
	return c.r.ReadAt(p, off)
}

type errReaderAt struct{ err error }

func (e errReaderAt) ReadAt([]byte, int64) (int, error) { return 0, e.err }

// dirStore is a HotStore over a temp directory per source.
type dirStore map[string]string

func (d dirStore) Sources() []string {
	return slices.Sorted(func(yield func(string) bool) {
		for k := range d {
			if !yield(k) {
				return
			}
		}
	})
}

func (d dirStore) List(_ context.Context, req strata.LocalFilesRequest) iter.Seq2[strata.FileInfo, error] {
	return func(yield func(strata.FileInfo, error) bool) {
		for name, dir := range d {
			if req.Source != "" && name != req.Source {
				continue
			}
			entries, _ := os.ReadDir(dir)
			for _, e := range entries {
				if req.Name != "" && e.Name() != req.Name || !strings.Contains(e.Name(), req.Contains) {
					continue
				}
				info, _ := e.Info()
				if !yield(strata.FileInfo{Source: name, Name: e.Name(), Size: info.Size(), ModifyTime: info.ModTime()}, nil) {
					return
				}
			}
		}
	}
}

func (d dirStore) SnapshotFingerprint(_ context.Context, f strata.FileInfo) string {
	path := filepath.Join(d[f.Source], f.Name)
	stat, _ := fs.Stat(path)
	fingerprint, _ := fs.Fingerprint(path, stat)
	return fingerprint
}

type osHotFile struct {
	*os.File
	size int64
}

func (f osHotFile) Size() int64 { return f.size }

func (f osHotFile) FileIdentity(_ string) (string, error) {
	return f.Name(), nil
}

func (d dirStore) Open(_ context.Context, source, name string) (HotFile, error) {
	file, err := os.Open(filepath.Join(d[source], name))
	if errors.Is(err, os.ErrNotExist) {
		return nil, strata.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	info, _ := file.Stat()
	return osHotFile{file, info.Size()}, nil
}

func seekable(t *testing.T, text string, frame int) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := content.NewSeekableWriter(&buf, 1, frame)
	if err != nil {
		t.Fatal(err)
	}
	w.Write([]byte(text))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func lines(prefix string, n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "%s line %d\n", prefix, i)
	}
	return b.String()
}

type fixture struct {
	router   *Router
	dir      string
	archives *memArchives
	objects  *memObjects
}

// newFixture: machine m1 serves source api with live files; archives hold an
// old rotated file and the archived copy of a live file.
func newFixture(t *testing.T, cfg Config) *fixture {
	t.Helper()
	dir := t.TempDir()
	write := func(name, text string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("app.log", "INFO start\nERROR live boom\n")
	write("same.log", "ERROR archived already\n")
	old := lines("ERROR old", 50)
	objects := &memObjects{data: map[string][]byte{
		"k/old":  seekable(t, old, 64),
		"k/same": []byte("ERROR archived already\n"),
	}}
	archives := &memArchives{files: []*strata.File{
		{ID: 1, MachineID: "m1", SourceName: "api", Name: "old.log", Metadata: strata.FileMetadata{Size: int64(len(old)), BirthTime: 100},
			Object: strata.ArchivedObject{Key: "k/old", Size: int64(len(objects.data["k/old"])), Compressed: true}},
		{ID: 2, MachineID: "m1", SourceName: "api", Name: "same.log", Metadata: strata.FileMetadata{Size: 23, BirthTime: 200},
			Object: strata.ArchivedObject{Key: "k/same", Size: 23}},
		{ID: 3, MachineID: "m1", SourceName: "api", Name: "app.log", Metadata: strata.FileMetadata{Size: 5, BirthTime: 50},
			Object: strata.ArchivedObject{Key: "k/missing", Size: 5}},
	}}
	store := dirStore{"api": dir}
	archives.files[1].Fingerprint = store.SnapshotFingerprint(t.Context(), strata.FileInfo{Source: "api", Name: "same.log"})
	nodes := NewLocalNodes(NewLocal("m1", store))
	return &fixture{
		router:   NewRouter(cfg, Deps{Archives: archives, Objects: objects, Nodes: nodes}),
		dir:      dir,
		archives: archives,
		objects:  objects,
	}
}

func names(files []strata.FileInfo) []string {
	var out []string
	for _, f := range files {
		out = append(out, string(f.Location)+":"+f.Name)
	}
	return out
}

func TestFilesScopesAndHotColdDedup(t *testing.T) {
	f := newFixture(t, Config{})
	ctx := t.Context()
	for scope, want := range map[strata.Scope][]string{
		// same.log matches the archived fingerprint: only the archive is shown.
		// app.log grew past its archived copy: the live file stays visible.
		strata.ScopeAll:      {"local:app.log", "archived:same.log", "archived:old.log", "archived:app.log"},
		strata.ScopeLocal:    {"local:app.log", "local:same.log"},
		strata.ScopeArchived: {"archived:same.log", "archived:old.log", "archived:app.log"},
	} {
		result, err := f.router.Files(ctx, FilesRequest{Scope: scope, Filter: strata.Filter{SourceName: "api"}})
		if err != nil {
			t.Fatal(err)
		}
		if got := names(result.Files); !slices.Equal(got, want) {
			t.Errorf("scope %s: got %v, want %v", scope, got, want)
		}
	}
	// Paging one at a time walks the same sequence across phases.
	var got []string
	cursor := ""
	for range 10 {
		page, err := f.router.Files(ctx, FilesRequest{Filter: strata.Filter{SourceName: "api"}, Limit: 1, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, names(page.Files)...)
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	if want := []string{"local:app.log", "archived:same.log", "archived:old.log", "archived:app.log"}; !slices.Equal(got, want) {
		t.Fatalf("paged %v", got)
	}
}

func TestSearchAcrossLocationsWithColdErrors(t *testing.T) {
	f := newFixture(t, Config{})
	result, err := f.router.Search(t.Context(), SearchRequest{Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR", MaxMatches: 9})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, file := range result.Files {
		got = append(got, fmt.Sprintf("%s:%s:%d:%s", file.Location, file.Name, len(file.Matches), file.Error))
	}
	want := []string{
		"local:app.log:1:",

		"archived:same.log:1:",
		"archived:old.log:7:",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v", got)
	}
	// The page's 9 matches run out inside old.log; the cursor finishes it,
	// then reaches the cold object, whose error does not fail the search.
	if !result.Files[2].MoreMatches || result.NextCursor == "" {
		t.Fatalf("match limit must stop with a cursor: %+v", result)
	}
	var cold SearchedFile
	for cursor := result.NextCursor; cursor != ""; {
		next, err := f.router.Search(t.Context(), SearchRequest{Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR", Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range next.Files {
			if file.Name == "app.log" && file.Location == strata.LocationArchived {
				cold = file
			}
		}
		cursor = next.NextCursor
	}
	if cold.Error != "archive is in cold storage; thaw it with strata storage thaw before searching" {
		t.Fatalf("cold=%+v", cold)
	}
}

func TestSearchCursorResumesInsideFilesWithoutGaps(t *testing.T) {
	// A 300-byte budget forces several slices per file.
	f := newFixture(t, Config{ScanChunkBytes: 300, CacheBytes: 1 << 20, CacheTTL: time.Minute})
	req := SearchRequest{Scope: strata.ScopeArchived, Filter: strata.Filter{Name: "old.log", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR", MaxMatches: 7}
	var seen []int64
	for calls := 0; ; calls++ {
		if calls > 100 {
			t.Fatal("cursor does not advance")
		}
		result, err := f.router.Search(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range result.Files {
			for _, m := range file.Matches {
				seen = append(seen, m.Line)
			}
		}
		if req.Cursor = result.NextCursor; req.Cursor == "" {
			break
		}
	}
	if len(seen) != 50 || seen[0] != 1 || seen[49] != 50 || !slices.IsSorted(seen) {
		t.Fatalf("seen %d lines: %v", len(seen), seen)
	}
	if hits, _, _ := f.router.Cache().Stats(); hits == 0 {
		t.Fatal("frame cache unused while resuming")
	}
}

func TestLocalCursorResumesGrowingFile(t *testing.T) {
	f := newFixture(t, Config{ScanChunkBytes: 1})
	req := SearchRequest{Scope: strata.ScopeLocal, Filter: strata.Filter{Name: "app.log"}, Text: "ERROR"}
	first, err := f.router.Search(t.Context(), req)
	if err != nil || first.NextCursor == "" {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	var lines []int64
	req.Cursor = first.NextCursor
	for req.Cursor != "" {
		result, err := f.router.Search(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range result.Files {
			for _, m := range file.Matches {
				lines = append(lines, m.Line)
			}
		}
		req.Cursor = result.NextCursor
	}
	if !slices.Equal(lines, []int64{2}) {
		t.Fatalf("lines=%v", lines)
	}
}

func TestContextLinesAndTwoStageRedaction(t *testing.T) {
	redactor, err := content.NewRedactor([]string{"bearer"}, []strata.RedactRule{{
		Name: "phone", Searchable: true, Pattern: `\b(1[3-9]\d)\d{4}(\d{4})\b`, Replacement: "${1}****${2}",
	}})
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, Config{Redactor: redactor})
	os.WriteFile(filepath.Join(f.dir, "auth.log"), []byte(
		"user 13812345678 logged in\nAuthorization: Bearer abc.def.ghi\nERROR denied 13812345678\ntrailer\n"), 0o600)
	search := func(text string, raw bool) SearchedFile {
		t.Helper()
		result, err := f.router.Search(t.Context(), SearchRequest{Scope: strata.ScopeLocal, Filter: strata.Filter{Name: "auth.log"}, Text: text, Before: 2, After: 1, Raw: raw})
		if err != nil || len(result.Files) != 1 {
			t.Fatalf("result=%+v err=%v", result, err)
		}
		return result.Files[0]
	}
	// Unsearchable (default): the secret is masked before matching, so it cannot be probed.
	if file := search("abc.def", false); len(file.Matches) != 0 {
		t.Fatalf("secret matched: %+v", file.Matches)
	}
	// Searchable: the phone is located by its clear text but returned masked,
	// in the hit and in its context lines.
	file := search("13812345678", false)
	if len(file.Matches) != 2 {
		t.Fatalf("matches=%+v", file.Matches)
	}
	hit := file.Matches[1]
	if hit.Text != "ERROR denied 138****5678" || len(hit.Before) != 2 || len(hit.After) != 1 {
		t.Fatalf("hit=%+v", hit)
	}
	if hit.Before[0].Text != "user 138****5678 logged in" || !strings.Contains(hit.Before[1].Text, "[REDACTED]") || hit.After[0].Text != "trailer" {
		t.Fatalf("context=%+v %+v", hit.Before, hit.After)
	}
	if raw := search("abc.def", true); len(raw.Matches) != 1 {
		t.Fatal("raw search must skip redaction")
	}
	// Reads are redacted too.
	read, err := f.router.Read(t.Context(), ReadRequest{Source: "api", Name: "auth.log", Tail: 1, From: 0})
	if err != nil || len(read.Lines) != 1 || read.Lines[0].Text != "trailer" {
		t.Fatalf("read=%+v err=%v", read, err)
	}
	read, _ = f.router.Read(t.Context(), ReadRequest{Source: "api", Name: "auth.log", Count: 1})
	if read.Lines[0].Text != "user 138****5678 logged in" || read.File.Location != strata.LocationLocal {
		t.Fatalf("read=%+v", read)
	}
}

func TestReadPrefersLiveFileAndFallsBackToArchive(t *testing.T) {
	f := newFixture(t, Config{})
	ctx := t.Context()
	live, err := f.router.Read(ctx, ReadRequest{Source: "api", Name: "app.log", Tail: 1})
	if err != nil || live.File.Location != strata.LocationLocal || live.Lines[0].Text != "ERROR live boom" {
		t.Fatalf("live=%+v err=%v", live, err)
	}
	rotated, err := f.router.Read(ctx, ReadRequest{Source: "api", Name: "old.log", From: 49, Count: 5})
	if err != nil || rotated.File.Location != strata.LocationArchived || len(rotated.Lines) != 2 || rotated.Lines[0].Number != 49 {
		t.Fatalf("rotated=%+v err=%v", rotated, err)
	}
	tail, err := f.router.Read(ctx, ReadRequest{ArchiveID: 1, Tail: 3})
	if err != nil || len(tail.Lines) != 3 || tail.Lines[2].Text != "ERROR old line 50" {
		t.Fatalf("tail=%+v err=%v", tail, err)
	}
	if _, err := f.router.Read(ctx, ReadRequest{Location: strata.LocationLocal, Source: "api", Name: "old.log"}); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("local-only read of a rotated file: %v", err)
	}
	if _, err := f.router.Read(ctx, ReadRequest{Source: "api", Name: "app.log", MachineID: "elsewhere", Location: strata.LocationLocal}); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("unknown machine: %v", err)
	}
}

func TestFrameCacheHitsEvictsAndExpires(t *testing.T) {
	cache := NewFrameCache(2*cacheBlockBytes, time.Minute)
	now := time.Unix(0, 0)
	cache.now = func() time.Time { return now }
	data := bytes.Repeat([]byte("x"), 3*cacheBlockBytes)
	var reads atomic.Int64
	ra := cache.ReaderAt("obj", countingReaderAt{bytes.NewReader(data), &reads}, int64(len(data)))
	buf := make([]byte, 10)
	read := func(off int64) {
		t.Helper()
		if _, err := ra.ReadAt(buf, off); err != nil {
			t.Fatal(err)
		}
	}
	read(0)
	read(5)
	if reads.Load() != 1 {
		t.Fatalf("reads=%d, want a cache hit", reads.Load())
	}
	read(cacheBlockBytes)
	read(2 * cacheBlockBytes) // evicts block 0 (LRU, 2-block budget)
	read(0)
	if reads.Load() != 4 {
		t.Fatalf("reads=%d, want eviction", reads.Load())
	}
	if _, _, used := cache.Stats(); used != 2*cacheBlockBytes {
		t.Fatalf("used=%d", used)
	}
	now = now.Add(2 * time.Minute)
	read(0)
	if reads.Load() != 5 {
		t.Fatalf("reads=%d, want expiry", reads.Load())
	}
	// A read across the end returns the tail and io.EOF.
	n, err := ra.ReadAt(make([]byte, 20), int64(len(data))-5)
	if n != 5 || !errors.Is(err, io.EOF) {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if NewFrameCache(0, time.Minute) != nil {
		t.Fatal("zero size must disable the cache")
	}
}

func TestStandaloneLocalNodesNeedNoNetwork(t *testing.T) {
	f := newFixture(t, Config{})
	nodes, err := f.router.ListNodes(t.Context())
	if err != nil || len(nodes) != 1 || nodes[0].MachineID != "m1" || !nodes[0].Serves("api") {
		t.Fatalf("nodes=%+v err=%v", nodes, err)
	}
	// An unknown source yields no local files instead of an error.
	result, err := f.router.Files(t.Context(), FilesRequest{Scope: strata.ScopeLocal, Filter: strata.Filter{SourceName: "web"}})
	if err != nil || len(result.Files) != 0 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestSearchValidatesInput(t *testing.T) {
	f := newFixture(t, Config{})
	api := strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}
	for _, req := range []SearchRequest{
		{Text: "x"}, // no filter
		{Filter: api},
		{Filter: api, Text: "x", Regex: "y"},
		{Filter: api, Text: "x", MaxMatches: MaxMatchesLimit + 1},
		{Filter: api, Text: "x", Before: 6},
		{Filter: api, Text: "x", Cursor: "garbage!"},
		{Filter: strata.Filter{SourceName: "api", Pattern: strings.Repeat("a", strata.MaxPatternBytes+1)}, Text: "x"},
		// Archives are searched only with a window start or a filename pattern.
		{Filter: strata.Filter{SourceName: "api"}, Text: "x"},
		{Scope: strata.ScopeArchived, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{End: 1 << 40}}, Text: "x"},
	} {
		if _, err := f.router.Search(t.Context(), req); !errors.Is(err, strata.ErrInvalidInput) {
			t.Errorf("%+v: err=%v", req, err)
		}
	}
	for _, req := range []SearchRequest{
		{Scope: strata.ScopeLocal, Filter: strata.Filter{SourceName: "api"}, Text: "x"},
		{Filter: strata.Filter{SourceName: "api", Pattern: "log$"}, Text: "x"},
		{Scope: strata.ScopeArchived, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "x"},
	} {
		if _, err := f.router.Search(t.Context(), req); err != nil {
			t.Errorf("%+v: err=%v", req, err)
		}
	}
}

func TestCheckStatus(t *testing.T) {
	f := newFixture(t, Config{})
	f.router.deps.Thaw = thawStub{}
	status, err := f.router.CheckStatus(t.Context(), StatusRequest{ArchiveID: 1})
	if err != nil || status.Archive == nil || status.Archive.Thaw.State != strata.ThawArchived {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	if _, err := f.router.CheckStatus(t.Context(), StatusRequest{JobID: "x"}); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("job status without a reader: %v", err)
	}
}

type thawStub struct{}

func (thawStub) ThawStatus(context.Context, string) (strata.ThawStatus, error) {
	return strata.ThawStatus{StorageClass: "GLACIER", State: strata.ThawArchived}, nil
}

func BenchmarkCachedSeekableTail(b *testing.B) {
	var buf bytes.Buffer
	w, _ := content.NewSeekableWriter(&buf, 1, content.DefaultFrameSize)
	w.Write([]byte(lines("INFO", 200000)))
	w.Close()
	objects := &memObjects{data: map[string][]byte{"k": buf.Bytes()}}
	router := NewRouter(Config{CacheBytes: 64 << 20, CacheTTL: time.Minute}, Deps{
		Archives: &memArchives{files: []*strata.File{{ID: 1, SourceName: "s", Name: "n", Object: strata.ArchivedObject{Key: "k", Size: int64(buf.Len()), Compressed: true}}}},
		Objects:  objects,
	})
	for b.Loop() {
		if _, err := router.Read(b.Context(), ReadRequest{ArchiveID: 1, Tail: 50}); err != nil {
			b.Fatal(err)
		}
	}
}

// A cursor is self-contained: it keeps the first page's time window even
// when a lookback is re-evaluated, and refuses a different search.
func TestSearchCursorFreezesWindowAndBindsQuery(t *testing.T) {
	f := newFixture(t, Config{})
	req := SearchRequest{
		Scope: strata.ScopeLocal, Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}},
		Text: "ERROR", MaxMatches: 1,
	}
	first, err := f.router.Search(t.Context(), req)
	if err != nil || first.NextCursor == "" || len(first.Files) != 1 || first.Files[0].Name != "app.log" {
		t.Fatalf("first page: %+v, err: %v", first, err)
	}
	// A fresh router stands in for another replica or a new CLI process.
	other := NewRouter(Config{}, f.router.deps)
	req.Cursor = first.NextCursor
	req.Filter.TimeRange.Start = 2
	last, err := other.Search(t.Context(), req)
	if err != nil || last.NextCursor != "" || len(last.Files) != 1 || last.Files[0].Name != "same.log" || last.Window.Start != 1 {
		t.Fatalf("last page: %+v, err: %v", last, err)
	}
	req.Text = "WARN"
	if _, err := other.Search(t.Context(), req); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("changed query accepted: %v", err)
	}
}

// ResumeAfter rescans a file and skips the matches already returned.
func TestSearchResumeAfterSkipsReturnedMatches(t *testing.T) {
	f := newFixture(t, Config{CacheBytes: 1 << 20, CacheTTL: time.Minute})
	req := SearchRequest{Scope: strata.ScopeArchived, Filter: strata.Filter{Name: "old.log", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR", MaxMatches: 2}
	first, err := f.router.Search(t.Context(), req)
	if err != nil || len(first.Files) != 1 || len(first.Files[0].Matches) != 2 {
		t.Fatalf("first page: %+v, err: %v", first, err)
	}
	returned := first.Files[0].Matches[0]
	if req.Cursor, err = ResumeAfter(first.Files[0].Resume, returned.Line); err != nil {
		t.Fatal(err)
	}
	next, err := f.router.Search(t.Context(), req)
	if err != nil || len(next.Files) == 0 || len(next.Files[0].Matches) == 0 {
		t.Fatalf("resumed page: %+v, err: %v", next, err)
	}
	if got, want := next.Files[0].Matches[0].Line, first.Files[0].Matches[1].Line; got != want {
		t.Fatalf("resumed at line %d, want %d", got, want)
	}
}

type incompleteStore struct{ dirStore }

func (s incompleteStore) List(ctx context.Context, req strata.LocalFilesRequest) iter.Seq2[strata.FileInfo, error] {
	return func(yield func(strata.FileInfo, error) bool) {
		if !yield(strata.FileInfo{}, errors.New("directory not readable")) {
			return
		}
		s.dirStore.List(ctx, req)(yield)
	}
}

func TestSearchReportsIncompleteLocalDiscoveryAndRetainsHits(t *testing.T) {
	f := newFixture(t, Config{})
	f.router.deps.Nodes = NewLocalNodes(NewLocal("m1", incompleteStore{dirStore{"api": f.dir}}))
	result, err := f.router.Search(t.Context(), SearchRequest{
		Scope: strata.ScopeLocal, Filter: strata.Filter{SourceName: "api"}, Text: "ERROR",
	})
	if err != nil || len(result.Files) != 2 || len(result.Files[0].Matches) != 1 ||
		len(result.Warnings) != 1 || !strings.Contains(result.Warnings[0].Error, strata.ErrIncompleteFileList.Error()) {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestSearchMaxMatchesLimit(t *testing.T) {
	f := newFixture(t, Config{CacheBytes: 1 << 20, CacheTTL: time.Minute})
	req := SearchRequest{Scope: strata.ScopeArchived, Filter: strata.Filter{Name: "old.log", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR", MaxMatches: MaxMatchesLimit}
	if _, err := f.router.Search(t.Context(), req); err != nil {
		t.Fatalf("max_matches at limit: %v", err)
	}
	for _, n := range []int{-1, MaxMatchesLimit + 1} {
		req.MaxMatches = n
		if _, err := f.router.Search(t.Context(), req); !errors.Is(err, strata.ErrInvalidInput) {
			t.Fatalf("max_matches %d: %v", n, err)
		}
	}
}

// max_matches counts matches per call across files: pages cut inside a file
// resume there, and together they equal one unbounded call.
func TestSearchMaxMatchesIsPerCallTotal(t *testing.T) {
	f := newFixture(t, Config{CacheBytes: 1 << 20, CacheTTL: time.Minute})
	req := SearchRequest{Filter: strata.Filter{SourceName: "api", TimeRange: strata.TimeRange{Start: 1}}, Text: "ERROR"}
	flatten := func(req SearchRequest, perPage int) []string {
		var out []string
		for {
			page, err := f.router.Search(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, file := range page.Files {
				for _, m := range file.Matches {
					out = append(out, fmt.Sprintf("%s:%s:%d", file.Location, file.Name, m.Line))
				}
				count += len(file.Matches)
			}
			if perPage > 0 && count > perPage {
				t.Fatalf("page returned %d matches, limit %d", count, perPage)
			}
			if req.Cursor = page.NextCursor; req.Cursor == "" {
				return out
			}
		}
	}
	want := flatten(req, 0)
	if len(want) < 5 {
		t.Fatalf("fixture too small: %v", want)
	}
	for _, limit := range []int{1, 2, 3} {
		paged := req
		paged.MaxMatches = limit
		if got := flatten(paged, limit); !slices.Equal(got, want) {
			t.Fatalf("max_matches %d:\ngot  %v\nwant %v", limit, got, want)
		}
	}
}

func (m *memArchives) MatchingCopies(_ context.Context, filter strata.Filter, keys []strata.ArchiveIdentity) (map[strata.ArchiveIdentity]bool, error) {
	found := make(map[strata.ArchiveIdentity]bool)
	for _, file := range m.files {
		if filter.TimeRange.Overlaps(file.Metadata.BirthTime, file.Metadata.ModifyTime) && slices.Contains(keys, file.Identity()) {
			found[file.Identity()] = true
		}
	}
	return found, nil
}

type measuredArchives struct {
	*memArchives
	batches []int
}

func (m *measuredArchives) MatchingCopies(ctx context.Context, filter strata.Filter, keys []strata.ArchiveIdentity) (map[strata.ArchiveIdentity]bool, error) {
	m.batches = append(m.batches, len(keys))
	return m.memArchives.MatchingCopies(ctx, filter, keys)
}

func TestFilesDeduplicatesWithOneBatch(t *testing.T) {
	fixture := newFixture(t, Config{})
	archives := &measuredArchives{memArchives: fixture.router.deps.Archives.(*memArchives)}
	fixture.router.deps.Archives = archives
	result, err := fixture.router.Files(t.Context(), FilesRequest{Scope: strata.ScopeAll, Filter: strata.Filter{SourceName: "api"}})
	if err != nil || len(result.Files) == 0 || len(archives.batches) != 1 || archives.batches[0] < 2 {
		t.Fatalf("files=%+v batches=%v err=%v", result.Files, archives.batches, err)
	}
}

func TestRouterModeScopes(t *testing.T) {
	fixture := newFixture(t, Config{})
	online := NewRouter(Config{Mode: strata.ModeOnline}, fixture.router.deps)
	for _, scope := range []strata.Scope{"", strata.ScopeAll} {
		result, err := online.Search(t.Context(), SearchRequest{Scope: scope, Text: "ERROR"})
		if err != nil || len(result.Files) == 0 || result.Files[0].Location != strata.LocationLocal {
			t.Fatalf("online result=%+v err=%v", result, err)
		}
	}
	if _, err := online.CheckStatus(t.Context(), StatusRequest{JobID: "job"}); !errors.Is(err, errArchivesDisabled) {
		t.Fatalf("status: %v", err)
	}
	if _, err := online.Read(t.Context(), ReadRequest{ArchiveID: 1}); !errors.Is(err, errArchivesDisabled) {
		t.Fatalf("read: %v", err)
	}
	archive := NewRouter(Config{Mode: strata.ModeArchive}, fixture.router.deps)
	for _, scope := range []strata.Scope{"", strata.ScopeAll} {
		result, err := archive.Files(t.Context(), FilesRequest{Scope: scope})
		if err != nil || len(result.Files) == 0 || result.Files[0].Location != strata.LocationArchived {
			t.Fatalf("archive result=%+v err=%v", result, err)
		}
	}
	if nodes, err := archive.ListNodes(t.Context()); nodes == nil || len(nodes) != 0 || err != nil {
		t.Fatalf("nodes=%v err=%v", nodes, err)
	}
	if _, err := archive.Files(t.Context(), FilesRequest{Scope: strata.ScopeLocal}); !errors.Is(err, errOnlineDisabled) {
		t.Fatalf("files: %v", err)
	}
	if _, err := archive.Read(t.Context(), ReadRequest{Location: strata.LocationLocal}); !errors.Is(err, errOnlineDisabled) {
		t.Fatalf("read: %v", err)
	}
}

func TestRestrictedArchiveReadChecksSourceBeforeOpeningObject(t *testing.T) {
	objects := &memObjects{data: map[string][]byte{"secret.log": []byte("secret\n")}}
	router := NewRouter(Config{Mode: strata.ModeArchive}, Deps{
		Archives: &memArchives{files: []*strata.File{{
			ID: 1, SourceName: "secret", Name: "secret.log",
			Object: strata.ArchivedObject{Key: "secret.log", Size: 7},
		}}},
		Objects: objects,
	})
	ctx := strata.WithPrincipal(t.Context(), &strata.Principal{AllowedSources: []string{"allowed"}})
	_, err := router.Read(ctx, ReadRequest{ArchiveID: 1})
	if !errors.Is(err, strata.ErrNotFound) || objects.reads.Load() != 0 {
		t.Fatalf("read returned %v with %d object reads", err, objects.reads.Load())
	}
}

func TestFilesCursorKeepsOriginalWindow(t *testing.T) {
	f := newFixture(t, Config{})
	req := FilesRequest{Scope: strata.ScopeLocal, Limit: 1}
	first, err := f.router.Files(t.Context(), req)
	if err != nil || first.NextCursor == "" {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	req.Cursor = first.NextCursor
	req.Filter.TimeRange.Start = time.Now().Add(time.Hour).Unix()
	second, err := f.router.Files(t.Context(), req)
	if err != nil || len(second.Files) != 1 || second.Files[0].Name != "same.log" {
		t.Fatalf("second page: %+v, %v", second, err)
	}
	req.Filter.SourceName = "another"
	if _, err := f.router.Files(t.Context(), req); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("changed filter: %v", err)
	}
}

func TestSameSizeChangedLogRemainsVisible(t *testing.T) {
	f := newFixture(t, Config{})
	if err := os.WriteFile(filepath.Join(f.dir, "same.log"), []byte("ERROR altered content!\n"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err := f.router.Files(t.Context(), FilesRequest{Scope: strata.ScopeAll, Filter: strata.Filter{Name: "same.log"}})
	if err != nil || !slices.Contains(names(result.Files), "local:same.log") {
		t.Fatalf("changed file hidden: %+v, %v", result, err)
	}
	search, err := f.router.Search(t.Context(), SearchRequest{
		Scope: strata.ScopeAll, Text: "altered", Filter: strata.Filter{
			Name: "same.log", TimeRange: strata.TimeRange{Start: 1},
		},
	})
	if err != nil || len(search.Files) == 0 || search.Files[0].Location != strata.LocationLocal || len(search.Files[0].Matches) != 1 {
		t.Fatalf("changed log content hidden: %+v, %v", search, err)
	}
}

func TestArchiveOutsideWindowDoesNotHideLiveFile(t *testing.T) {
	f := newFixture(t, Config{})
	result, err := f.router.Files(t.Context(), FilesRequest{Scope: strata.ScopeAll, Filter: strata.Filter{
		Name: "same.log", TimeRange: strata.TimeRange{Start: 201},
	}})
	if err != nil || !slices.Contains(names(result.Files), "local:same.log") {
		t.Fatalf("live file hidden by archive outside query: %+v, %v", result, err)
	}
}

type panicReaderAt struct{ shouldPanic bool }

func (p panicReaderAt) ReadAt(dst []byte, off int64) (int, error) {
	if p.shouldPanic {
		panic("boom")
	}
	clear(dst)
	return len(dst), nil
}

func TestFrameCacheShardsByBlockAndPanicSafe(t *testing.T) {
	cache := NewFrameCache(16*cacheBlockBytes, time.Minute)
	if len(cache.shards) < 2 {
		t.Fatalf("expected multiple shards, got %d", len(cache.shards))
	}
	// Verify blocks of a single object span multiple shards.
	shardSeen := make(map[*frameCacheShard]bool)
	for i := range int64(16) {
		shardSeen[cache.shardFor(blockKey{object: "hot.log.zst", index: i})] = true
	}
	if len(shardSeen) < 2 {
		t.Fatalf("single object blocks mapped to only %d shard(s)", len(shardSeen))
	}
	// Verify panic during ReadAt cleans up inflight entry.
	ra := cache.ReaderAtContext(t.Context(), "hot.log.zst", panicReaderAt{shouldPanic: true}, cacheBlockBytes)
	func() {
		defer func() { _ = recover() }()
		_, _ = ra.ReadAt(make([]byte, 8), 0)
	}()
	raOK := cache.ReaderAtContext(t.Context(), "hot.log.zst", panicReaderAt{shouldPanic: false}, cacheBlockBytes)
	if _, err := raOK.ReadAt(make([]byte, 8), 0); err != nil {
		t.Fatalf("expected subsequent read after panic to succeed, got %v", err)
	}
}

func TestRestrictedCheckStatusHidesArchiveAndForbidsJobs(t *testing.T) {
	router := NewRouter(Config{Mode: strata.ModeArchive}, Deps{
		Archives: &memArchives{files: []*strata.File{{
			ID: 1, SourceName: "secret", Name: "secret.log",
			Object: strata.ArchivedObject{Key: "secret.log", Size: 7},
		}}},
	})
	ctx := strata.WithPrincipal(t.Context(), &strata.Principal{AllowedSources: []string{"allowed"}})
	if _, err := router.CheckStatus(ctx, StatusRequest{ArchiveID: 1}); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unauthorized archive_id, got %v", err)
	}
	if _, err := router.CheckStatus(ctx, StatusRequest{JobID: "job-1"}); !errors.Is(err, strata.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for restricted job_id, got %v", err)
	}
}

func TestSearchScansMoreThanTenFilesAndTracksProgress(t *testing.T) {
	dir := t.TempDir()
	for i := range 25 {
		name := fmt.Sprintf("f%02d.log", i)
		body := "ok\n"
		if i == 24 {
			body = "needle\n"
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	router := NewRouter(Config{Mode: strata.ModeOnline}, Deps{
		Nodes: NewLocalNodes(NewLocal("m1", dirStore{"api": dir})),
	})
	var progressCalls int
	var lastScanned, lastMatches int
	result, err := router.Search(t.Context(), SearchRequest{
		Scope:  strata.ScopeLocal,
		Filter: strata.Filter{SourceName: "api"},
		Text:   "needle",
		OnProgress: func(scannedFiles, matches int) {
			progressCalls++
			lastScanned, lastMatches = scannedFiles, matches
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.NextCursor != "" {
		t.Fatalf("expected all 25 files in one page, got NextCursor=%q", result.NextCursor)
	}
	if len(result.Files) != 25 || len(result.Files[24].Matches) != 1 {
		t.Fatalf("unexpected files count=%d", len(result.Files))
	}
	if progressCalls != 25 || lastScanned != 25 || lastMatches != 1 {
		t.Fatalf("progress=(%d, %d, %d)", progressCalls, lastScanned, lastMatches)
	}
}

func TestSearchMaxBytesStopsAndResumes(t *testing.T) {
	dir := t.TempDir()
	for i := range 5 {
		name := fmt.Sprintf("m%02d.log", i)
		body := fmt.Sprintf("hit-%d-%s\n", i, strings.Repeat("x", 180))
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	router := NewRouter(Config{Mode: strata.ModeOnline}, Deps{
		Nodes: NewLocalNodes(NewLocal("m1", dirStore{"api": dir})),
	})
	var seen []string
	cursor := ""
	pages := 0
	for {
		pages++
		if pages > 10 {
			t.Fatal("cursor did not finish")
		}
		res, err := router.Search(t.Context(), SearchRequest{
			Scope:    strata.ScopeLocal,
			Filter:   strata.Filter{SourceName: "api"},
			Text:     "hit-",
			MaxBytes: 300,
			Cursor:   cursor,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range res.Files {
			if len(f.Matches) > 0 {
				seen = append(seen, f.Name)
			}
		}
		if res.NextCursor == "" {
			break
		}
		cursor = res.NextCursor
	}
	if pages < 2 || len(seen) != 5 {
		t.Fatalf("pages=%d seen=%v", pages, seen)
	}
}

func TestSearchSkipsZeroByteFiles(t *testing.T) {
	dir := t.TempDir()
	for i := range 3 {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("empty-%d.log", i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "nonempty.log"), []byte("needle\n"), 0600); err != nil {
		t.Fatal(err)
	}
	router := NewRouter(Config{Mode: strata.ModeOnline}, Deps{
		Nodes: NewLocalNodes(NewLocal("m1", dirStore{"api": dir})),
	})
	var scanned int
	res, err := router.Search(t.Context(), SearchRequest{
		Scope:  strata.ScopeLocal,
		Filter: strata.Filter{SourceName: "api"},
		Text:   "needle",
		OnProgress: func(files, _ int) {
			scanned = files
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if scanned != 1 || len(res.Files) != 1 || res.Files[0].Name != "nonempty.log" {
		t.Fatalf("expected only 1 non-empty file scanned, scanned=%d files=%+v", scanned, res.Files)
	}
}

func TestCompactSearchAcrossScanChunks(t *testing.T) {
	f := newFixture(t, Config{ScanChunkBytes: 300})
	req := SearchRequest{
		Scope:  strata.ScopeArchived,
		Filter: strata.Filter{Name: "old.log", TimeRange: strata.TimeRange{Start: 1}},
		Text:   "no-such-match", CompactPage: true, MaxBytes: 1,
	}
	var scanned int
	req.OnProgress = func(files, _ int) { scanned = files }
	page, err := f.router.Search(t.Context(), req)
	if err != nil || page.NextCursor != "" || len(page.Files) != 0 || scanned != 1 {
		t.Fatalf("empty search: page=%+v scanned=%d err=%v", page, scanned, err)
	}
	req.Text, req.MaxBytes, req.MaxMatches = "ERROR", 0, 7
	var line int64
	for calls := 1; ; calls++ {
		page, err = f.router.Search(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range page.Files {
			for _, match := range file.Matches {
				line++
				if match.Line != line {
					t.Fatalf("got line %d, want %d", match.Line, line)
				}
			}
		}
		req.Cursor = page.NextCursor
		if req.Cursor == "" {
			if line != 50 || calls != 8 {
				t.Fatalf("got %d lines in %d calls, want 50 in 8", line, calls)
			}
			break
		}
		if calls >= 8 {
			t.Fatal("chunk boundaries caused extra pages")
		}
	}
}

func TestArchivedSummaryIgnoresMatchLimitAndReportsStats(t *testing.T) {
	f := newFixture(t, Config{ScanChunkBytes: 300})
	req := SearchRequest{
		Scope: strata.ScopeArchived, Filter: strata.Filter{Name: "old.log", TimeRange: strata.TimeRange{Start: 1}},
		Text: "ERROR", MaxMatches: 7, SummaryOnly: true, CompactPage: true,
	}
	result, err := f.router.Search(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if result.NextCursor != "" || result.StopReason != PageStopComplete {
		t.Fatalf("expected 1-page completion, got cursor=%q reason=%q", result.NextCursor, result.StopReason)
	}
	var total int
	for _, file := range result.Files {
		if file.Summary != nil {
			total += file.Summary.Count
		}
	}
	if total != 50 {
		t.Fatalf("expected 50 total matches in 1 page, got %d (%+v)", total, result.Files)
	}
	if result.Stats.ScannedFiles != 1 || result.Stats.MatchedFiles != 3 || result.Stats.ReturnedMatches != 50 || result.Stats.StopReason != string(PageStopComplete) {
		t.Fatalf("unexpected stats: %+v", result.Stats)
	}
}

func TestSearchFieldsAndRouterAggregate(t *testing.T) {
	dir := t.TempDir()
	localBody := strings.Join([]string{
		`{"ts":"2026-12-24T10:01:00Z","url":"/api/order","errno":500,"method":"POST","secret":"drop"}`,
		`{"ts":"2026-12-24T10:02:00Z","url":"/api/order","errno":500,"method":"POST","secret":"drop"}`,
		`{"ts":"2026-12-24T10:06:00Z","url":"/api/pay","errno":429,"method":"GET","secret":"drop"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(dir, "live.log"), []byte(localBody), 0600); err != nil {
		t.Fatal(err)
	}

	archivedBody := strings.Join([]string{
		`{"ts":"2026-12-24T09:01:00Z","url":"/api/order","errno":500,"method":"POST"}`,
		`{"ts":"2026-12-24T09:02:00Z","url":"/api/user","errno":404,"method":"GET"}`,
	}, "\n") + "\n"
	arch := &memArchives{files: []*strata.File{
		{
			ID: 1, MachineID: "m1", SourceName: "logs", Name: "arch.log",
			Fingerprint: "fp-arch",
			Metadata:    strata.FileMetadata{Size: int64(len(archivedBody)), BirthTime: 100},
			Object:      strata.ArchivedObject{Key: "k-arch", Size: int64(len(archivedBody))},
		},
	}}
	objs := &memObjects{data: map[string][]byte{"k-arch": []byte(archivedBody)}}
	local := NewLocal("m1", dirStore{"logs": dir})
	router := NewRouter(Config{Mode: strata.ModeHybrid}, Deps{
		Archives: arch,
		Objects:  objs,
		Nodes:    NewLocalNodes(local),
	})

	// 1. Search with Fields projection.
	searchRes, err := router.Search(t.Context(), SearchRequest{
		Scope:  strata.ScopeLocal,
		Filter: strata.Filter{SourceName: "logs"},
		Text:   "500",
		Fields: []string{"url", "errno"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(searchRes.Files) != 1 || len(searchRes.Files[0].Matches) != 2 {
		t.Fatalf("unexpected searchRes: %+v", searchRes)
	}
	m := searchRes.Files[0].Matches[0]
	if m.Text != "" || m.Fields["url"] != "/api/order" || m.Fields["errno"] != float64(500) {
		t.Fatalf("expected projected fields without raw text, got %+v", m)
	}
	if _, leaked := m.Fields["secret"]; leaked {
		t.Fatalf("unselected field leaked: %+v", m.Fields)
	}

	// 2. Aggregate across local + archived with group_by and time_bucket.
	aggRes, err := router.Aggregate(t.Context(), AggregateRequest{
		Scope:  strata.ScopeAll,
		Filter: strata.Filter{SourceName: "logs", TimeRange: strata.TimeRange{Start: 1}},
		Spec: strata.AggregateSpec{
			GroupBy:    []string{"url", "errno"},
			TimeBucket: "1h",
			TimeField:  "ts",
			TopN:       10,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if aggRes.TotalMatched != 5 || aggRes.Stats.ScannedFiles != 2 || aggRes.Stats.MatchedFiles != 2 {
		t.Fatalf("unexpected aggregate stats/total: %+v", aggRes)
	}
	if len(aggRes.Buckets) != 4 || aggRes.Buckets[0].Count != 2 || aggRes.Buckets[0].Key["url"] != "/api/order" {
		t.Fatalf("unexpected aggregate buckets: %+v", aggRes.Buckets)
	}

	// 3. Aggregate with time_bucket and no time_field fails fast when neither request nor source sets it.
	if _, err := router.Aggregate(t.Context(), AggregateRequest{
		Scope:  strata.ScopeLocal,
		Filter: strata.Filter{SourceName: "logs"},
		Spec: strata.AggregateSpec{
			GroupBy:    []string{"url"},
			TimeBucket: "1h",
		},
	}); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput without time_field, got %v", err)
	}

	// 4. Aggregate with Config.SourceTime resolves time_field without passing it in the request.
	configuredRouter := NewRouter(Config{
		Mode: strata.ModeHybrid,
		SourceTime: map[string]strata.TimeConfig{
			"logs": {Field: "ts", Layout: time.RFC3339},
		},
	}, Deps{
		Archives: arch,
		Objects:  objs,
		Nodes:    NewLocalNodes(local),
	})
	configuredRes, err := configuredRouter.Aggregate(t.Context(), AggregateRequest{
		Scope:  strata.ScopeAll,
		Filter: strata.Filter{SourceName: "logs", TimeRange: strata.TimeRange{Start: 1}},
		Spec: strata.AggregateSpec{
			GroupBy:    []string{"url", "errno"},
			TimeBucket: "1h",
			TopN:       10,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if configuredRes.TotalMatched != 5 || len(configuredRes.Buckets) != 4 {
		t.Fatalf("unexpected source-configured aggregate result: %+v", configuredRes)
	}
}

type captureTimeoutNodes struct {
	files   []strata.FileInfo
	timeout atomic.Int64
}

func (n *captureTimeoutNodes) Nodes(context.Context) ([]strata.NodeLease, error) {
	return nil, nil
}

func (n *captureTimeoutNodes) Files(context.Context, string, strata.LocalFilesRequest) (strata.NodeFileListing, error) {
	return strata.NodeFileListing{Files: n.files}, nil
}

func (n *captureTimeoutNodes) Scan(_ context.Context, _ string, req strata.LocalScanRequest) (strata.ScanResult, error) {
	n.timeout.Store(req.TimeoutMS)
	return strata.ScanResult{}, nil
}

func (n *captureTimeoutNodes) Read(context.Context, string, strata.LocalReadRequest) (strata.ReadResult, error) {
	return strata.ReadResult{}, nil
}

func (n *captureTimeoutNodes) Aggregate(context.Context, string, strata.NodeAggregateRequest) (strata.NodeAggregateResult, error) {
	return strata.NodeAggregateResult{}, nil
}

func TestChunkTimeoutBounds(t *testing.T) {
	r := NewRouter(Config{Mode: strata.ModeOnline, ScanChunkTimeout: 30 * time.Second}, Deps{})

	if got := r.chunkTimeout(time.Time{}); got != 30*time.Second {
		t.Fatalf("no deadline: got %v, want 30s", got)
	}
	if got := r.chunkTimeout(time.Now().Add(time.Minute)); got != 30*time.Second {
		t.Fatalf("far deadline: got %v, want 30s", got)
	}
	if got := r.chunkTimeout(time.Now().Add(2 * time.Second)); got <= 0 || got > 2*time.Second {
		t.Fatalf("near deadline: got %v, want (0, 2s]", got)
	}
	if got := r.chunkTimeout(time.Now().Add(-time.Second)); got != minChunkTimeout {
		t.Fatalf("expired deadline: got %v, want %v", got, minChunkTimeout)
	}

	tiny := NewRouter(Config{Mode: strata.ModeOnline, ScanChunkTimeout: 10 * time.Millisecond}, Deps{})
	if got := tiny.chunkTimeout(time.Now().Add(-time.Second)); got != 10*time.Millisecond {
		t.Fatalf("expired deadline with small ScanChunkTimeout: got %v, want 10ms", got)
	}
}

func TestSearchCapsLocalScanTimeoutBySoftDeadline(t *testing.T) {
	nodes := &captureTimeoutNodes{
		files: []strata.FileInfo{{
			Location:  strata.LocationLocal,
			MachineID: "m1",
			Source:    "logs",
			Name:      "app.log",
			Size:      100,
		}},
	}
	r := NewRouter(Config{Mode: strata.ModeOnline, ScanChunkTimeout: 30 * time.Second}, Deps{Nodes: nodes})

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := r.Search(ctx, SearchRequest{
		Scope:  strata.ScopeLocal,
		Filter: strata.Filter{SourceName: "logs"},
		Text:   "err",
	}); err != nil {
		t.Fatal(err)
	}
	got := nodes.timeout.Load()
	if got <= 0 || got > 2000 {
		t.Fatalf("expected TimeoutMS capped by softDeadline in (0, 2000], got %d", got)
	}
}
