package fs

import (
	"context"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

func TestLiveFilesSandboxAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "app", "a.log"), []byte("one\ntwo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(dir, "escape")); err != nil {
		t.Fatal(err)
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	var names []string
	for file, err := range hot.List(t.Context(), strata.NodeFilesRequest{Source: "logs"}) {
		if err != nil {
			t.Fatal(err)
		}
		if file.BirthTime <= 0 || file.BirthTime > file.ModifyTime.Unix() {
			t.Fatalf("birth=%d modify=%v", file.BirthTime, file.ModifyTime)
		}
		names = append(names, file.Name)
	}
	if len(names) != 1 || names[0] != "app/a.log" {
		t.Fatalf("listed %v", names)
	}
	for _, name := range []string{"../" + filepath.Base(outside) + "/secret", "escape", "/etc/passwd"} {
		if f, err := hot.Open(t.Context(), "logs", name); err == nil {
			f.Close()
			t.Fatalf("opened %q outside the sandbox", name)
		}
	}
	f, err := hot.Open(t.Context(), "logs", "app/a.log")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Appends after open are invisible to the snapshot.
	appendFile(t, filepath.Join(dir, "app", "a.log"), "three\n")
	data, err := io.ReadAll(io.NewSectionReader(f, 0, 1<<20))
	if err != nil || string(data) != "one\ntwo\n" {
		t.Fatalf("snapshot read %q err=%v", data, err)
	}
	if _, err := hot.Open(t.Context(), "nope", "a"); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("unknown source err=%v", err)
	}
}

func appendFile(t *testing.T, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
}

func TestLiveSnapshotFingerprintMatchesArchiveSampling(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "app.log")
	if err := os.WriteFile(name, []byte("old line\n"), 0600); err != nil {
		t.Fatal(err)
	}
	metadata, err := Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	want, err := Fingerprint(name, metadata)
	if err != nil {
		t.Fatal(err)
	}
	for _, sourcePath := range []string{dir, name} {
		hot := NewLiveFiles([]strata.SourceConfig{{Name: "api", Path: sourcePath}}, 0)
		for file, err := range hot.List(t.Context(), strata.NodeFilesRequest{}) {
			if err != nil {
				t.Fatal(err)
			}
			if got := hot.SnapshotFingerprint(t.Context(), file); got != want {
				t.Fatalf("%s fingerprint = %q, want %q", sourcePath, got, want)
			}
			// Second call should hit the fingerprint cache.
			if got := hot.SnapshotFingerprint(t.Context(), file); got != want {
				t.Fatalf("%s cached fingerprint = %q, want %q", sourcePath, got, want)
			}
		}
	}

	// Modifying the file must invalidate the cached fingerprint.
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "api", Path: dir}}, 0)
	var beforeFile strata.FileInfo
	for file, err := range hot.List(t.Context(), strata.NodeFilesRequest{}) {
		if err != nil {
			t.Fatal(err)
		}
		beforeFile = file
	}
	fp1 := hot.SnapshotFingerprint(t.Context(), beforeFile)
	if fp1 != want {
		t.Fatalf("initial fingerprint = %q, want %q", fp1, want)
	}
	if err := os.WriteFile(name, []byte("updated line with different content\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var afterFile strata.FileInfo
	for file, err := range hot.List(t.Context(), strata.NodeFilesRequest{}) {
		if err != nil {
			t.Fatal(err)
		}
		afterFile = file
	}
	fp2 := hot.SnapshotFingerprint(t.Context(), afterFile)
	if fp2 == "" || fp2 == fp1 {
		t.Fatalf("expected updated fingerprint after modification, got %q (same as %q)", fp2, fp1)
	}
}

func TestLiveIndexPagingAndRefresh(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "a"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a/x.log", "a-.log", "b.log"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("old"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	now := time.Now()
	hot.now = func() time.Time { return now }
	list := func(req strata.NodeFilesRequest) []strata.FileInfo {
		t.Helper()
		var files []strata.FileInfo
		for file, err := range hot.List(t.Context(), req) {
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, file)
		}
		return files
	}
	first := list(strata.NodeFilesRequest{Limit: 1})
	if len(first) != 1 || first[0].Name != "a-.log" {
		t.Fatalf("first: %+v", first)
	}
	second := list(strata.NodeFilesRequest{Limit: 1, After: "logs\x00a-.log"})
	if len(second) != 1 || second[0].Name != "a/x.log" {
		t.Fatalf("second: %+v", second)
	}
	if err := os.Rename(filepath.Join(dir, "b.log"), filepath.Join(dir, "c.log")); err != nil {
		t.Fatal(err)
	}
	appendFile(t, filepath.Join(dir, "a/x.log"), " appended")
	if err := os.Remove(filepath.Join(dir, "a-.log")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "z.log"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	exact := list(strata.NodeFilesRequest{Name: "a/x.log", Limit: 1})
	if len(exact) != 1 || exact[0].Size <= second[0].Size {
		t.Fatalf("exact lookup used stale metadata: %+v", exact)
	}
	now = now.Add(liveIndexTTL)
	fresh := list(strata.NodeFilesRequest{Limit: 10})
	var names []string
	for _, f := range fresh {
		names = append(names, f.Name)
	}
	if !slices.Equal(names, []string{"a/x.log", "c.log", "z.log"}) || fresh[0].Size != exact[0].Size {
		t.Fatalf("refreshed files: %+v", fresh)
	}
}

func TestLiveSnapshotOverflowContinuesWithoutWalkingSource(t *testing.T) {
	dir := t.TempDir()
	want := []string{"a.log", "b.log", "c.log", "d.log", "e.log"}
	for _, name := range want {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	now := time.Now()
	hot.now = func() time.Time { return now }
	files, disk := hot.snapshot(t.Context(), "logs", 2, false)
	if files != nil || disk == nil || len(disk.runs) != 3 {
		t.Fatal("oversized source did not spill into sorted runs")
	}
	disk.file.Close()
	now = now.Add(liveIndexTTL + time.Second)
	if err := os.Rename(dir, dir+"-renamed"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Rename(dir+"-renamed", dir) })
	got := []string{want[0]}
	for range want[1:] {
		req := strata.NodeFilesRequest{Source: "logs", Limit: 1, After: strata.LiveFileCursor("logs", got[len(got)-1])}
		for f, err := range hot.List(t.Context(), req) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, f.Name)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestLiveDiskSnapshotMutationAndExpiry(t *testing.T) {
	dir, scratch := t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", scratch)
	for _, name := range []string{"a.log", "c.log", "e.log"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
		_, reader := hot.snapshot(t.Context(), "logs", 2, false)
		if reader == nil {
			t.Fatal("missing disk snapshot")
		}
		owner := hot.indexes["logs"].disk.file
		router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
			Nodes: query.NewDirectNodes(query.NewNodeReader("agent", liveQueryStore{hot})),
		})
		req := query.FilesRequest{Filter: strata.Filter{SourceName: "logs"}, Limit: 1}
		first, err := router.Files(t.Context(), req)
		if err != nil || len(first.Files) != 1 || first.Files[0].Name != "a.log" || first.NextCursor == "" {
			t.Fatalf("first page: %+v, %v", first, err)
		}
		req.Cursor = first.NextCursor
		if err := os.Remove(filepath.Join(dir, "c.log")); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"0.log", "d.log"} {
			if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
				t.Fatal(err)
			}
		}
		req.Limit = 10
		page, err := router.Files(t.Context(), req)
		if err != nil || len(page.Files) != 2 || page.Files[0].Name != "c.log" || page.Files[1].Name != "e.log" {
			t.Fatalf("active snapshot changed during pagination: %+v, %v", page, err)
		}
		time.Sleep(liveDiskIdle + time.Second)
		synctest.Wait()
		if _, err := owner.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("expired owner descriptor is still open: %v", err)
		}
		var old []string
		if err := reader.list(t.Context(), "a.log", func(f liveIndexEntry) bool {
			old = append(old, f.name)
			return true
		}); err != nil || !slices.Equal(old, []string{"c.log", "e.log"}) {
			t.Fatalf("borrowed reader was invalidated: %v, %v", old, err)
		}
		if err := reader.file.Close(); err != nil {
			t.Fatal(err)
		}
		if expired, err := router.Files(t.Context(), req); err != nil || len(expired.Files) != 2 || expired.Files[0].Name != "d.log" || expired.Files[1].Name != "e.log" {
			t.Fatalf("continuation after disk expiry: %+v, %v", expired, err)
		}
		restart := req
		restart.Cursor = ""
		fresh, err := router.Files(t.Context(), restart)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, f := range fresh.Files {
			got = append(got, f.Name)
		}
		if !slices.Equal(got, []string{"0.log", "a.log", "d.log", "e.log"}) {
			t.Fatalf("fresh snapshot missed a mutation: %v", got)
		}

	})
	entries, err := os.ReadDir(scratch)
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary index files remain: %v, %v", entries, err)
	}
}

func TestLiveDiskSnapshotENOSPCFallsBack(t *testing.T) {
	dir, scratch := t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", scratch)
	want := []string{"a.log", "b.log", "c.log", "d.log", "e.log"}
	for _, name := range want {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	var failed *os.File
	hot.newDiskIndex = func() (*liveDiskIndex, error) {
		disk, err := newLiveDiskIndex()
		if err != nil {
			return nil, err
		}
		if err := disk.file.Close(); err != nil {
			return nil, err
		}
		failed, err = os.OpenFile("/dev/full", os.O_WRONLY, 0)
		if err != nil {
			return nil, err
		}
		if _, err := failed.Write([]byte{0}); !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("/dev/full did not return ENOSPC: %v", err)
		}
		disk.file = failed
		return disk, nil
	}
	if files, disk := hot.snapshot(t.Context(), "logs", 2, false); files != nil || disk != nil {
		t.Fatal("failed build published an incomplete snapshot")
	}
	if failed == nil {
		t.Fatal("write failure was not exercised")
	}
	if _, err := failed.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("failed build leaked descriptor: %v", err)
	}
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewDirectNodes(query.NewNodeReader("agent", liveQueryStore{hot})),
	})
	req := query.FilesRequest{Filter: strata.Filter{SourceName: "logs"}, Limit: 1}
	first, err := router.Files(t.Context(), req)
	if err != nil || first.NextCursor == "" {
		t.Fatalf("streamed first page: %+v, %v", first, err)
	}
	req.Cursor = first.NextCursor
	next, err := router.Files(t.Context(), req)
	if err != nil || len(next.Files) != 1 || next.Files[0].Name != want[1] {
		t.Fatalf("streamed second page: %+v, %v", next, err)
	}
	local := query.NewNodeReader("agent", liveQueryStore{hot})
	for i := range want {
		req := strata.NodeFilesRequest{Source: "logs", Limit: 1}
		if i > 0 {
			req.After = strata.LiveFileCursor("logs", want[i-1])
		}
		page, err := local.Files(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Files) != 1 || page.Files[0].Name != want[i] {
			t.Fatalf("page %d files=%+v want=%q", i, page.Files, want[i])
		}
	}
	if entries, err := os.ReadDir(scratch); err != nil || len(entries) != 0 {
		t.Fatalf("temporary index files remain: %v, %v", entries, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "new.log"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	resumed, err := router.Files(t.Context(), req)
	if err != nil || len(resumed.Files) != 1 || resumed.Files[0].Name != want[1] {
		t.Fatalf("keyset continuation after mutation: %+v, %v", resumed, err)
	}
}

// The scratch directory must be an empty, isolated filesystem of 16 KiB.
func TestLiveDiskSnapshotExhaustsScratchFilesystem(t *testing.T) {
	scratch := os.Getenv("STRATA_TEST_FULL_INDEX_DIR")
	if scratch == "" {
		t.Skip("set STRATA_TEST_FULL_INDEX_DIR to an isolated 16 KiB filesystem")
	}
	dir := t.TempDir()
	want := make([]string, 600)
	for i := range want {
		want[i] = fmt.Sprintf("log-%07d.log", i)
		if err := os.WriteFile(filepath.Join(dir, want[i]), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("TMPDIR", scratch)
	// Confirm the fixture accepts one run and then fails a subsequent write
	// with ENOSPC, after actual disk blocks have already been allocated.
	disk, err := newLiveDiskIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer disk.file.Close()
	first := make([]liveIndexEntry, 200)
	for i, name := range want[:200] {
		first[i] = liveIndexEntry{name: name}
	}
	if err := disk.appendRun(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if err := disk.appendRun(t.Context(), first); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("expected a partial build followed by ENOSPC, got %v", err)
	}
	if err := disk.file.Close(); err != nil {
		t.Fatal(err)
	}

	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	var owner *os.File
	hot.newDiskIndex = func() (*liveDiskIndex, error) {
		disk, err := newLiveDiskIndex()
		if err == nil {
			owner = disk.file
		}
		return disk, err
	}
	if files, disk := hot.snapshot(t.Context(), "logs", len(first), false); files != nil || disk != nil {
		t.Fatal("partial disk snapshot was published")
	}
	if owner == nil {
		t.Fatal("disk build was not exercised")
	}
	if _, err := owner.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("partial index still holds the scratch disk open: %v", err)
	}
	local := query.NewNodeReader("agent", liveQueryStore{hot})
	var got []string
	req := strata.NodeFilesRequest{Source: "logs", Limit: 512}
	for {
		page, err := local.Files(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range page.Files {
			got = append(got, f.Name)
		}
		if len(page.Files) < req.Limit {
			break
		}
		req.After = strata.LiveFileCursor("logs", page.Files[len(page.Files)-1].Name)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("fallback returned %d candidates, want %d", len(got), len(want))
	}
	if entries, err := os.ReadDir(scratch); err != nil || len(entries) != 0 {
		t.Fatalf("temporary files remain: %v, %v", entries, err)
	}
	// A second full-sized write must succeed once the failed owner is closed.
	reused, err := newLiveDiskIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer reused.file.Close()
	if err := reused.appendRun(t.Context(), first); err != nil {
		t.Fatalf("scratch blocks were not released: %v", err)
	}
}

type liveQueryStore struct{ *LiveFiles }

func (s liveQueryStore) Open(ctx context.Context, source, name string) (query.LiveFile, error) {
	return s.LiveFiles.Open(ctx, source, name)
}

func (s liveQueryStore) OpenLeased(ctx context.Context, source, name, identity string) (query.LiveFile, error) {
	return s.LiveFiles.OpenLeased(ctx, source, name, identity)
}

func TestLiveMemorySearchContinuesAcrossCandidateBatches(t *testing.T) {
	dir := t.TempDir()
	const fileCount = 65
	for i := range fileCount {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%03d.log", i)), []byte("match\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	hot.StartWatcher()
	t.Cleanup(func() { _ = hot.Close() })
	var nowMu sync.Mutex
	now := time.Now()
	hot.now = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewDirectNodes(query.NewNodeReader("agent", liveQueryStore{hot})),
	})
	result, err := router.Search(t.Context(), query.SearchRequest{
		Text: "match",
		OnProgress: func(_, matches int) {
			if matches == 1 {
				nowMu.Lock()
				now = now.Add(liveIndexTTL + time.Second)
				nowMu.Unlock()
			}
		},
	})
	if err != nil || len(result.Files) != fileCount || result.NextCursor != "" {
		t.Fatalf("search returned %d files, cursor %q, error %v", len(result.Files), result.NextCursor, err)
	}
}

func TestLiveSearchCursorSurvivesDirectoryRefreshAndExpiry(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.log"), []byte("match\nmatch\n"), 0600); err != nil {
		t.Fatal(err)
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	now := time.Now()
	hot.now = func() time.Time { return now }
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewDirectNodes(query.NewNodeReader("agent", liveQueryStore{hot})),
	})
	req := query.SearchRequest{Text: "match", Filter: strata.Filter{SourceName: "logs"}, MaxMatches: 1}
	page, err := router.Search(t.Context(), req)
	if err != nil || page.NextCursor == "" {
		t.Fatalf("first search page: %+v, %v", page, err)
	}
	now = now.Add(liveIndexTTL + time.Second)
	if err := os.WriteFile(filepath.Join(dir, "0.log"), []byte("match\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if fresh, err := router.Search(t.Context(), req); err != nil || len(fresh.Files) != 1 || fresh.Files[0].Name != "0.log" {
		t.Fatalf("fresh search after directory change: %+v, %v", fresh, err)
	}
	req.Cursor = page.NextCursor
	if page, err := router.Search(t.Context(), req); err != nil || len(page.Files) != 1 ||
		page.Files[0].Name != "a.log" || len(page.Files[0].Matches) != 1 || page.Files[0].Matches[0].Line != 2 {
		t.Fatalf("search continuation after refresh: %+v, %v", page, err)
	}
	now = now.Add(5*time.Minute + time.Second)
	if page, err := router.Search(t.Context(), req); err != nil || len(page.Files) != 1 ||
		page.Files[0].Name != "a.log" || len(page.Files[0].Matches) != 1 || page.Files[0].Matches[0].Line != 2 {
		t.Fatalf("search continuation after expiry: %+v, %v", page, err)
	}
	listReq := query.FilesRequest{Filter: strata.Filter{SourceName: "logs"}, Limit: 1}
	listFirst, err := router.Files(t.Context(), listReq)
	if err != nil || len(listFirst.Files) != 1 || listFirst.Files[0].Name != "0.log" || listFirst.NextCursor == "" {
		t.Fatalf("first list page: %+v, %v", listFirst, err)
	}
	now = now.Add(liveIndexTTL + time.Second)
	if err := os.WriteFile(filepath.Join(dir, "b.log"), []byte("match\n"), 0600); err != nil {
		t.Fatal(err)
	}
	listReq.Cursor = listFirst.NextCursor
	listNext, err := router.Files(t.Context(), listReq)
	if err != nil || len(listNext.Files) != 1 || listNext.Files[0].Name != "a.log" {
		t.Fatalf("list continuation after refresh: %+v, %v", listNext, err)
	}
}

func TestLiveSnapshotFingerprintSameNameAsDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "app")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	filePath := filepath.Join(dir, "app")
	if err := os.WriteFile(filePath, []byte("same name\n"), 0600); err != nil {
		t.Fatal(err)
	}
	metadata, err := Stat(filePath)
	if err != nil {
		t.Fatal(err)
	}
	want, err := Fingerprint(filePath, metadata)
	if err != nil {
		t.Fatal(err)
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "app", Path: dir}}, 0)
	for file, err := range hot.List(t.Context(), strata.NodeFilesRequest{}) {
		if err != nil {
			t.Fatal(err)
		}
		if got := hot.SnapshotFingerprint(t.Context(), file); got != want {
			t.Fatalf("fingerprint = %q, want %q", got, want)
		}
	}
}

func TestLiveSearchContinuationChecksFile(t *testing.T) {
	for _, operation := range []string{"append", "rename", "unlink", "rename_expired", "copytruncate"} {
		t.Run(operation, func(t *testing.T) {
			dir := t.TempDir()
			name := filepath.Join(dir, "a.log")
			if err := os.WriteFile(name, []byte("match old1\nmatch old2\n"), 0600); err != nil {
				t.Fatal(err)
			}
			hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
			t.Cleanup(func() { _ = hot.Close() })
			now := time.Now()
			hot.now = func() time.Time { return now }
			router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
				Nodes: query.NewDirectNodes(query.NewNodeReader("agent", liveQueryStore{hot})),
			})
			req := query.SearchRequest{Text: "match", MaxMatches: 1}
			first, err := router.Search(t.Context(), req)
			if err != nil || first.NextCursor == "" {
				t.Fatalf("first page: %+v, %v", first, err)
			}
			switch operation {
			case "append":
				appendFile(t, name, "match added\n")
			case "rename":
				if err := os.Rename(name, filepath.Join(dir, "rotated.log")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name, []byte("match new1\nmatch new2\n"), 0600); err != nil {
					t.Fatal(err)
				}
			case "unlink":
				if err := os.Remove(name); err != nil {
					t.Fatal(err)
				}
			case "rename_expired":
				if err := os.Rename(name, filepath.Join(t.TempDir(), "rotated.log")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name, []byte("match new1\nmatch new2\n"), 0600); err != nil {
					t.Fatal(err)
				}
				now = now.Add(liveLeaseTTL + time.Second)
				hot.leases.expire()
			case "copytruncate":
				if err := os.WriteFile(name, []byte("match new1\nmatch new2\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			req.Cursor = first.NextCursor
			next, err := router.Search(t.Context(), req)
			if err != nil || len(next.Files) != 1 {
				t.Fatalf("second page: %+v, %v", next, err)
			}
			file := next.Files[0]
			switch operation {
			case "append", "rename", "unlink":
				if len(file.Matches) != 1 || file.Matches[0].Text != "match old2" || file.Error != "" {
					t.Fatalf("%s interrupted continuation: %+v", operation, file)
				}
			case "rename_expired", "copytruncate":
				if len(file.Matches) != 0 || !strings.Contains(file.Error, "changed since the search started") {
					t.Fatalf("%s mixed file contents: %+v", operation, file)
				}
			}
		})
	}
}

func TestLiveFileLeaseExpiryAndLRU(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a.log", "b.log", "c.log"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("hello\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	now := time.Now()
	hot.now = func() time.Time { return now }
	hot.leases.maxOpen = 2

	openAndRetain := func(name string) (*LiveFile, string, *os.File) {
		t.Helper()
		f, err := hot.Open(t.Context(), "logs", name)
		if err != nil {
			t.Fatal(err)
		}
		id, err := f.FileIdentity("")
		if err != nil {
			t.Fatal(err)
		}
		raw := f.file
		f.Retain(id)
		return f, id, raw
	}

	fa, idA, rawA := openAndRetain("a.log")
	now = now.Add(time.Second)
	fb, _, rawB := openAndRetain("b.log")
	// Borrow a.log while open to advance its LRU timestamp ahead of b.log.
	now = now.Add(time.Second)
	borrowedA, ok := hot.leases.borrow(t.Context(), "logs", "a.log", idA, nil)
	if !ok {
		t.Fatal("expected active lease for a.log")
	}
	if err := fa.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fb.Close(); err != nil {
		t.Fatal(err)
	}

	// Retaining c.log evicts b.log (oldest lastUsed) while keeping a.log open.
	now = now.Add(time.Second)
	fc, _, rawC := openAndRetain("c.log")
	if err := fc.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := rawB.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("evicted LRU descriptor still open: %v", err)
	}
	if _, err := rawA.Stat(); err != nil {
		t.Fatalf("recently used descriptor was evicted: %v", err)
	}

	// Advance past TTL while borrowedA is still open: expire must defer closing rawA until borrowedA.Close().
	now = now.Add(liveLeaseTTL + time.Second)
	hot.leases.expire()
	if _, err := rawC.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expired descriptor rawC still open: %v", err)
	}
	if _, err := rawA.Stat(); err != nil {
		t.Fatalf("in-use descriptor rawA closed before releaseRef: %v", err)
	}
	if err := borrowedA.Close(); err != nil {
		t.Fatal(err)
	}
	// Idempotent second close must not fail or underflow refs.
	if err := borrowedA.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := rawA.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("released expired descriptor rawA still open: %v", err)
	}

	if err := hot.Close(); err != nil {
		t.Fatal(err)
	}
	if err := hot.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLiveSearchContinuationSurvivesDirectoryChurn(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.log"), []byte("match\nmatch\n"), 0600); err != nil {
		t.Fatal(err)
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	hot.StartWatcher()
	t.Cleanup(func() { _ = hot.Close() })
	now := time.Now()
	hot.now = func() time.Time { return now }
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewDirectNodes(query.NewNodeReader("agent", liveQueryStore{hot})),
	})
	req := query.SearchRequest{Text: "match", MaxMatches: 1}
	oldest, err := router.Search(t.Context(), req)
	if err != nil || oldest.NextCursor == "" {
		t.Fatalf("first page: %+v, %v", oldest, err)
	}
	const snapshotChurnRounds = 10
	for range snapshotChurnRounds {
		now = now.Add(liveIndexTTL)
		if _, err := router.Search(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	var fresh query.SearchResult
	for i := range snapshotChurnRounds {
		now = now.Add(liveIndexTTL)
		name := fmt.Sprintf("%03d.log", snapshotChurnRounds-1-i)
		if err := os.WriteFile(filepath.Join(dir, name), []byte("match\nmatch\n"), 0600); err != nil {
			t.Fatal(err)
		}
		fresh, err = router.Search(t.Context(), req)
		if err != nil || len(fresh.Files) != 1 || fresh.Files[0].Name != name {
			t.Fatalf("new search missed %s: %+v, %v", name, fresh, err)
		}
	}
	for _, page := range []query.SearchResult{oldest, fresh} {
		req.Cursor = page.NextCursor
		next, err := router.Search(t.Context(), req)
		if err != nil || len(next.Files) != 1 || next.Files[0].Name != page.Files[0].Name ||
			len(next.Files[0].Matches) != 1 || next.Files[0].Matches[0].Line != 2 {
			t.Fatalf("pagination after cache filled: %+v, %v", next, err)
		}
	}
}

func TestLiveSearchSkipsRenamedFileAcrossPages(t *testing.T) {
	dir := t.TempDir()
	original := filepath.Join(dir, "a.log")
	for name, body := range map[string]string{
		original:                    "match old1\nmatch old2\n",
		filepath.Join(dir, "b.log"): "match other\n",
	} {
		if err := os.WriteFile(name, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	past := time.Now().Add(-time.Minute)
	if err := os.Chtimes(filepath.Join(dir, "b.log"), past, past); err != nil {
		t.Fatal(err)
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	hot.StartWatcher()
	t.Cleanup(func() { _ = hot.Close() })
	now := time.Now()
	hot.now = func() time.Time { return now }
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewDirectNodes(query.NewNodeReader("agent", liveQueryStore{hot})),
	})
	req := query.SearchRequest{Text: "match", MaxMatches: 1, CompactPage: true}
	var found []string
	for i := range 4 {
		page, err := router.Search(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range page.Files {
			if file.Error != "" {
				t.Fatal(file.Error)
			}
			for _, match := range file.Matches {
				found = append(found, file.Name+":"+match.Text)
			}
		}
		if i == 0 {
			if err := os.Rename(original, original+".1"); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(original, []byte("match replacement\n"), 0600); err != nil {
				t.Fatal(err)
			}
			now = now.Add(liveIndexTTL + time.Second)
		}
		req.Cursor = page.NextCursor
		if req.Cursor == "" {
			break
		}
	}
	want := []string{"a.log:match old1", "a.log:match old2", "b.log:match other"}
	if req.Cursor != "" || !slices.Equal(found, want) {
		t.Fatalf("matches=%v, want %v, remaining cursor=%q", found, want, req.Cursor)
	}
}

func TestLiveLeasesPreferIdleEvictionAndReRegisterEvictedActive(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	leases := newLiveLeases(func() time.Time { return now })
	leases.maxOpen = 2
	t.Cleanup(func() { _ = leases.close() })

	openTemp := func(name string) *os.File {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString("hello\n"); err != nil {
			t.Fatal(err)
		}
		return f
	}

	// Retain A (active, refs=1) at t=0, and B (idle, refs=0) at t=1s.
	fA := openTemp("a.log")
	eA := leases.retain("logs", "a.log", "id-a", fA, "ino-a")
	if eA == nil {
		t.Fatal("expected lease entry for a.log")
	}

	now = now.Add(time.Second)
	fB := openTemp("b.log")
	eB := leases.retain("logs", "b.log", "id-b", fB, "ino-b")
	if eB == nil {
		t.Fatal("expected lease entry for b.log")
	}
	if err := leases.releaseRef(eB); err != nil {
		t.Fatal(err)
	}

	// Retaining C should evict idle B rather than active A even though A is older.
	now = now.Add(time.Second)
	fC := openTemp("c.log")
	eC := leases.retain("logs", "c.log", "id-c", fC, "ino-c")
	if eC == nil {
		t.Fatal("expected lease entry for c.log")
	}
	if eA.evicted {
		t.Fatal("active lease A was evicted while idle lease B existed")
	}
	if !eB.evicted {
		t.Fatal("expected idle lease B to be evicted")
	}

	// Force eviction of A by filling capacity with another active lease D.
	now = now.Add(time.Second)
	fD := openTemp("d.log")
	eD := leases.retain("logs", "d.log", "id-d", fD, "ino-d")
	if eD == nil {
		t.Fatal("expected lease entry for d.log")
	}
	if !eA.evicted {
		t.Fatal("expected active lease A to be evicted when all entries are active")
	}

	// Calling touch (via Retain) on evicted active lease A must re-register it
	// so releasing its ref keeps the FD open and borrowable.
	now = now.Add(time.Second)
	leases.touch(eA)
	if eA.evicted {
		t.Fatal("expected touch to re-register evicted active lease A")
	}
	if err := leases.releaseRef(eA); err != nil {
		t.Fatal(err)
	}
	borrowed, ok := leases.borrow(t.Context(), "logs", "a.log", "id-a", nil)
	if !ok {
		t.Fatal("expected re-registered lease A to remain borrowable after releaseRef")
	}
	_ = borrowed.Close()
}

func TestLiveListIgnoresVanishedFileDuringWalk(t *testing.T) {
	dir := t.TempDir()
	keep := filepath.Join(dir, "keep.log")
	vanish := filepath.Join(dir, "vanish.log")
	for _, p := range []string{keep, vanish} {
		if err := os.WriteFile(p, []byte("ok\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	hot.StartWatcher()
	t.Cleanup(func() { _ = hot.Close() })

	root, _, err := hot.openRoot("logs")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	var names []string
	var errs []error
	ok := hot.listSourceWithWalk(t.Context(), "logs", strata.NodeFilesRequest{}, func(f strata.FileInfo, err error) bool {
		if err != nil {
			errs = append(errs, err)
			return true
		}
		names = append(names, f.Name)
		return true
	}, func(fsys iofs.FS, rootDir string, fn iofs.WalkDirFunc) error {
		return iofs.WalkDir(fsys, rootDir, func(path string, d iofs.DirEntry, err error) error {
			if path == "vanish.log" {
				_ = os.Remove(vanish)
			}
			return fn(path, d, err)
		})
	})
	if !ok || len(errs) != 0 {
		t.Fatalf("walk failed on vanished file: ok=%v, errs=%v", ok, errs)
	}
	if !slices.Equal(names, []string{"keep.log"}) {
		t.Fatalf("names=%v, want [keep.log]", names)
	}
}

func TestLiveFilesFsnotifyInvalidation(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "first.log"), []byte("a\n"), 0600); err != nil {
		t.Fatal(err)
	}
	hot := NewLiveFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	hot.StartWatcher()
	t.Cleanup(func() { _ = hot.Close() })

	listNames := func() []string {
		var names []string
		for f, err := range hot.List(t.Context(), strata.NodeFilesRequest{Source: "logs"}) {
			if err != nil {
				t.Fatal(err)
			}
			names = append(names, f.Name)
		}
		return names
	}
	if got := listNames(); !slices.Equal(got, []string{"first.log"}) {
		t.Fatalf("initial list = %v, want [first.log]", got)
	}

	// Create a second file; fsnotify should invalidate the 2s TTL cache promptly.
	if err := os.WriteFile(filepath.Join(dir, "second.log"), []byte("b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(800 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := listNames(); slices.Equal(got, []string{"first.log", "second.log"}) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected fsnotify invalidation to surface second.log promptly, got %v", listNames())
}
