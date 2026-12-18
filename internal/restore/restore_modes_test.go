package restore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

type recordingRestoreStore struct {
	*memoryObjectStore
	mu    sync.Mutex
	reads []string
}

func (s *recordingRestoreStore) Get(ctx context.Context, key string, w io.Writer) error {
	s.mu.Lock()
	s.reads = append(s.reads, key)
	s.mu.Unlock()
	return s.memoryObjectStore.Get(ctx, key, w)
}

func TestRestoreModesSeparateSelectionAndDecompression(t *testing.T) {
	for _, mode := range []Mode{ModeLatest, ModeMerge} {
		for _, decompress := range []bool{false, true} {
			t.Run(string(mode)+"/"+map[bool]string{false: "raw", true: "decoded"}[decompress], func(t *testing.T) {
				oldBody, newBody := []byte("old"), []byte("new")
				oldZstd, newZstd := zstdBytes(t, oldBody), zstdBytes(t, newBody)
				entries := []*strata.File{
					{
						ID:         1,
						MachineID:  "host-a",
						SourceName: "files",
						Name:       "sub/data.bin",
						CreatedAt:  9999,
						Metadata:   strata.FileMetadata{BirthTime: 1},
						Object:     strata.ArchivedObject{Key: "arbitrary-path/opaque-object-A", Compressed: true},
					},
					{
						ID:         2,
						MachineID:  "host-b",
						SourceName: "files",
						Name:       "sub/data.bin",
						CreatedAt:  1,
						Metadata:   strata.FileMetadata{BirthTime: 2},
						Object:     strata.ArchivedObject{Key: "another-layout/opaque-object-B", Compressed: true},
					},
				}
				store := &recordingRestoreStore{
					memoryObjectStore: &memoryObjectStore{objects: map[string][]byte{entries[0].Object.Key: oldZstd, entries[1].Object.Key: newZstd}},
				}
				output := t.TempDir()
				service, err := NewService(Config{Output: output, Workers: 2}, staticFileRepository{files: entries}, store)
				if err != nil {
					t.Fatal(err)
				}
				defer service.Close()
				if err := service.Restore(context.Background(), &Command{
					Criteria:   strata.Filter{SourceName: "files"},
					Mode:       mode,
					Decompress: &decompress,
				}); err != nil {
					t.Fatal(err)
				}
				check := func(name string, want []byte) {
					t.Helper()
					got, err := os.ReadFile(filepath.Join(output, name))
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("file=%s got=%q want=%q err=%v", name, got, want, err)
					}
				}
				switch mode {
				case ModeLatest:
					target := "files/sub/data.bin"
					want := newBody
					if !decompress {
						target = "files/sub/data.bin.zst"
						want = newZstd
					}
					check(target, want)
					if len(store.reads) != 1 || store.reads[0] != entries[1].Object.Key {
						t.Fatalf("downloaded historical payload: %v", store.reads)
					}
				case ModeMerge:
					want := append(append([]byte(nil), oldBody...), 10)
					want = append(want, newBody...)
					if !decompress {
						want = append(append([]byte(nil), oldZstd...), newZstd...)
					}
					check("files/sub/data.bin", want)
				}
				// Request overrides must not mutate shared service defaults.
				if service.config.Mode != ModeLatest || service.config.Decompress {
					t.Fatalf("request mutated service config: %+v", service.config)
				}
			})
		}
	}
}

func TestLatestUsesArchiveVersionInsteadOfFileBirthTime(t *testing.T) {
	old := &strata.File{
		ID:        1,
		Name:      "data.bin",
		CreatedAt: 1,
		Metadata:  strata.FileMetadata{BirthTime: 100},
		Object:    strata.ArchivedObject{Key: "old", Compressed: false},
	}
	latest := &strata.File{
		ID:        2,
		Name:      "data.bin",
		CreatedAt: 2,
		Metadata:  strata.FileMetadata{BirthTime: 1},
		Object:    strata.ArchivedObject{Key: "latest", Compressed: false},
	}
	store := &recordingRestoreStore{memoryObjectStore: &memoryObjectStore{objects: map[string][]byte{"latest": {0, 1, 0, 2}}}}
	output := t.TempDir()
	service, err := NewService(Config{Output: output, Decompress: true}, staticFileRepository{files: []*strata.File{old, latest}}, store)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "data.bin"}}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(output, "data.bin"))
	if err != nil || !bytes.Equal(got, []byte{0, 1, 0, 2}) {
		t.Fatalf("binary restored incorrectly: %v %v", got, err)
	}
	if len(store.reads) != 1 || store.reads[0] != "latest" {
		t.Fatalf("reads=%v", store.reads)
	}
}

func TestRestoreRejectsInvalidModeBeforeCreatingOutput(t *testing.T) {
	output := filepath.Join(t.TempDir(), "not-created")
	service, err := NewService(Config{Output: output}, staticFileRepository{}, &memoryObjectStore{})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	for _, command := range []*Command{
		nil,
		{Criteria: strata.Filter{Name: "file"}, Mode: "unknown"},
		{Criteria: strata.Filter{Name: "file"}, Mode: "versions"},
	} {
		if err := service.Restore(context.Background(), command); !errors.Is(err, strata.ErrInvalidInput) {
			t.Fatalf("error=%v", err)
		}
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("invalid request wrote output: %v", err)
	}
}

func TestUncompressedRestoreCommitsDownloadedFileDirectly(t *testing.T) {
	session, err := newRestoreSession(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	file, err := session.work.Create("download")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("log contents\n")); err != nil {
		t.Fatal(err)
	}
	original, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	job := &restoreDownload{
		entry:  &strata.File{Object: strata.ArchivedObject{Compressed: false}},
		path:   "download",
		target: "logs/app.log",
	}
	if err := session.writeSingle(context.Background(), job, Config{Decompress: true, Existing: "overwrite"}); err != nil {
		t.Fatal(err)
	}
	restored, err := session.root.Stat(job.target)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(original, restored) {
		t.Fatal("uncompressed file was copied instead of directly committed")
	}
	if session.restored != 1 {
		t.Fatalf("restored=%d", session.restored)
	}
}
