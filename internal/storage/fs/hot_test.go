package fs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

func TestHotFilesSandboxAndSnapshot(t *testing.T) {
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
	hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	var names []string
	for file, err := range hot.List(t.Context(), strata.LocalFilesRequest{Source: "logs"}, nil) {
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

func TestHotSnapshotFingerprintMatchesArchiveSampling(t *testing.T) {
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
		hot := NewHotFiles([]strata.SourceConfig{{Name: "api", Path: sourcePath}}, 0)
		for file, err := range hot.List(t.Context(), strata.LocalFilesRequest{}, nil) {
			if err != nil {
				t.Fatal(err)
			}
			if got := hot.SnapshotFingerprint(t.Context(), file); got != want {
				t.Fatalf("%s fingerprint = %q, want %q", sourcePath, got, want)
			}
		}
	}
}

func TestHotIndexPagingAndRefresh(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "a"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a/x.log", "a-.log", "b.log"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("old"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	now := time.Now()
	hot.now = func() time.Time { return now }
	list := func(req strata.LocalFilesRequest) []strata.FileInfo {
		t.Helper()
		var files []strata.FileInfo
		for file, err := range hot.List(t.Context(), req, nil) {
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, file)
		}
		return files
	}
	first := list(strata.LocalFilesRequest{Limit: 1})
	if len(first) != 1 || first[0].Name != "a-.log" {
		t.Fatalf("first: %+v", first)
	}
	second := list(strata.LocalFilesRequest{Limit: 1, After: "logs\x00a-.log"})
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
	exact := list(strata.LocalFilesRequest{Name: "a/x.log", Limit: 1})
	if len(exact) != 1 || exact[0].Size <= second[0].Size {
		t.Fatalf("exact lookup used stale metadata: %+v", exact)
	}
	now = now.Add(hotIndexTTL)
	fresh := list(strata.LocalFilesRequest{Limit: 10})
	var names []string
	for _, f := range fresh {
		names = append(names, f.Name)
	}
	if !slices.Equal(names, []string{"a/x.log", "c.log", "z.log"}) || fresh[0].Size != exact[0].Size {
		t.Fatalf("refreshed files: %+v", fresh)
	}
}

func TestHotSnapshotOverflowContinuesWithoutWalkingSource(t *testing.T) {
	dir := t.TempDir()
	want := []string{"a.log", "b.log", "c.log", "d.log", "e.log"}
	for _, name := range want {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	now := time.Now()
	hot.now = func() time.Time { return now }
	files, disk, _ := hot.snapshot(t.Context(), "logs", 2, false, "")
	if files != nil || disk == nil || len(disk.runs) != 3 {
		t.Fatal("oversized source did not spill into sorted runs")
	}
	disk.file.Close()
	now = now.Add(hotIndexTTL + time.Second)
	if err := os.Rename(dir, dir+"-renamed"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Rename(dir+"-renamed", dir) })
	got := []string{want[0]}
	for range want[1:] {
		req := strata.LocalFilesRequest{Source: "logs", Limit: 1, After: strata.LocalFileCursor("logs", got[len(got)-1])}
		for f, err := range hot.List(t.Context(), req, nil) {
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

func TestHotDiskSnapshotMutationAndExpiry(t *testing.T) {
	dir, scratch := t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", scratch)
	for _, name := range []string{"a.log", "c.log", "e.log"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
		_, reader, _ := hot.snapshot(t.Context(), "logs", 2, false, "")
		if reader == nil {
			t.Fatal("missing disk snapshot")
		}
		owner := hot.indexes["logs"].disk.file
		router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
			Nodes: query.NewLocalNodes(query.NewLocal("agent", hotQueryStore{hot})),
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
		time.Sleep(hotDiskIdle + time.Second)
		synctest.Wait()
		if _, err := owner.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("expired owner descriptor is still open: %v", err)
		}
		var old []string
		if err := reader.list(t.Context(), "a.log", func(f hotIndexEntry) bool {
			old = append(old, f.name)
			return true
		}); err != nil || !slices.Equal(old, []string{"c.log", "e.log"}) {
			t.Fatalf("borrowed reader was invalidated: %v, %v", old, err)
		}
		if err := reader.file.Close(); err != nil {
			t.Fatal(err)
		}
		if expired, err := router.Files(t.Context(), req); !errors.Is(err, strata.ErrFileSnapshotExpired) || len(expired.Files) != 0 {
			t.Fatalf("expired cursor returned data: %+v, %v", expired, err)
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
		if _, err := router.Files(t.Context(), req); !errors.Is(err, strata.ErrFileSnapshotExpired) {
			t.Fatalf("old cursor accepted against rebuilt snapshot: %v", err)
		}

	})
	entries, err := os.ReadDir(scratch)
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary index files remain: %v, %v", entries, err)
	}
}

func TestHotDiskSnapshotENOSPCFallsBack(t *testing.T) {
	dir, scratch := t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", scratch)
	want := []string{"a.log", "b.log", "c.log", "d.log", "e.log"}
	for _, name := range want {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	var failed *os.File
	hot.newDiskIndex = func() (*hotDiskIndex, error) {
		disk, err := newHotDiskIndex()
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
	if files, disk, _ := hot.snapshot(t.Context(), "logs", 2, false, ""); files != nil || disk != nil {
		t.Fatal("failed build published an incomplete snapshot")
	}
	if failed == nil {
		t.Fatal("write failure was not exercised")
	}
	if _, err := failed.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("failed build leaked descriptor: %v", err)
	}
	// The fallback supplies all candidates beyond the cursor. The query
	// layer orders and limits these candidates to the requested page size.
	for i := range want {
		req := strata.LocalFilesRequest{Source: "logs", Limit: 1}
		if i > 0 {
			req.After = strata.LocalFileCursor("logs", want[i-1])
		}
		var got []string
		for f, err := range hot.List(t.Context(), req, nil) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, f.Name)
		}
		slices.Sort(got)
		if !slices.Equal(got, want[i:]) {
			t.Fatalf("fallback page %d candidates=%v want=%v", i, got, want[i:])
		}
	}
	if entries, err := os.ReadDir(scratch); err != nil || len(entries) != 0 {
		t.Fatalf("temporary index files remain: %v, %v", entries, err)
	}
}

// The scratch directory must be an empty, isolated filesystem of 16 KiB.
func TestHotDiskSnapshotExhaustsScratchFilesystem(t *testing.T) {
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
	disk, err := newHotDiskIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer disk.file.Close()
	first := make([]hotIndexEntry, 200)
	for i, name := range want[:200] {
		first[i] = hotIndexEntry{name: name}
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

	hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	var owner *os.File
	hot.newDiskIndex = func() (*hotDiskIndex, error) {
		disk, err := newHotDiskIndex()
		if err == nil {
			owner = disk.file
		}
		return disk, err
	}
	if files, disk, _ := hot.snapshot(t.Context(), "logs", len(first), false, ""); files != nil || disk != nil {
		t.Fatal("partial disk snapshot was published")
	}
	if owner == nil {
		t.Fatal("disk build was not exercised")
	}
	if _, err := owner.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("partial index still holds the scratch disk open: %v", err)
	}
	local := query.NewLocal("agent", hotQueryStore{hot})
	var got []string
	req := strata.LocalFilesRequest{Source: "logs", Limit: 512}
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
		req.After = strata.LocalFileCursor("logs", page.Files[len(page.Files)-1].Name)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("fallback returned %d candidates, want %d", len(got), len(want))
	}
	if entries, err := os.ReadDir(scratch); err != nil || len(entries) != 0 {
		t.Fatalf("temporary files remain: %v, %v", entries, err)
	}
	// A second full-sized write must succeed once the failed owner is closed.
	reused, err := newHotDiskIndex()
	if err != nil {
		t.Fatal(err)
	}
	defer reused.file.Close()
	if err := reused.appendRun(t.Context(), first); err != nil {
		t.Fatalf("scratch blocks were not released: %v", err)
	}
}

type hotQueryStore struct{ *HotFiles }

func (s hotQueryStore) Open(ctx context.Context, source, name string) (query.HotFile, error) {
	return s.HotFiles.Open(ctx, source, name)
}

func TestHotMemorySearchCursorExpiresInsideFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.log"), []byte("match\nmatch\n"), 0600); err != nil {
		t.Fatal(err)
	}
	hot := NewHotFiles([]strata.SourceConfig{{Name: "logs", Path: dir}}, 0)
	now := time.Now()
	hot.now = func() time.Time { return now }
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewLocalNodes(query.NewLocal("agent", hotQueryStore{hot})),
	})
	req := query.SearchRequest{Text: "match", Filter: strata.Filter{SourceName: "logs"}, MaxMatches: 1}
	page, err := router.Search(t.Context(), req)
	if err != nil || page.NextCursor == "" {
		t.Fatalf("first search page: %+v, %v", page, err)
	}
	req.Cursor = page.NextCursor
	if page, err := router.Search(t.Context(), req); err != nil || len(page.Files) != 1 {
		t.Fatalf("search continuation while snapshot is current: %+v, %v", page, err)
	}
	now = now.Add(hotIndexTTL + time.Second)
	if _, err := router.Search(t.Context(), req); !errors.Is(err, strata.ErrFileSnapshotExpired) {
		t.Fatalf("search resumed inside a file after snapshot expiration: %v", err)
	}
}

func TestHotSnapshotFingerprintSameNameAsDirectory(t *testing.T) {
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
	hot := NewHotFiles([]strata.SourceConfig{{Name: "app", Path: dir}}, 0)
	for file, err := range hot.List(t.Context(), strata.LocalFilesRequest{}, nil) {
		if err != nil {
			t.Fatal(err)
		}
		if got := hot.SnapshotFingerprint(t.Context(), file); got != want {
			t.Fatalf("fingerprint = %q, want %q", got, want)
		}
	}
}
