package fs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

func TestPusherPushCompressedObjectUsesCompressedSize(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	content := bytes.Repeat([]byte("hello strata\n"), 32)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}

	storage := &captureObjectStore{}
	pusher := NewPusher(storage, nil, nil)
	procFile := preparePusherArchive(t, strata.ArchivePlan{
		File:       &strata.SourceFile{SourceName: "demo", Name: "app.log", SourcePath: path},
		Compressed: true,
	})
	procFile.ObjectKey = "app.hash.log.zst"

	object, err := pusher.Push(context.Background(), procFile)
	if err != nil {
		t.Fatalf("push compressed object: %v", err)
	}

	if storage.metadata.Size != -1 {
		t.Fatalf("metadata size = %d, want unknown streaming size", storage.metadata.Size)
	}
	if object.Size != int64(len(storage.body)) {
		t.Fatalf("remote size = %d, body size = %d", object.Size, len(storage.body))
	}
	if !object.Compressed {
		t.Fatalf("remote compressed = %t, want %t", object.Compressed, true)
	}
	if !storage.metadata.Compressed {
		t.Fatalf("metadata compressed = %t, want %t", storage.metadata.Compressed, true)
	}

	zstdReader, err := zstd.NewReader(bytes.NewReader(storage.body))
	if err != nil {
		t.Fatalf("create zstd reader: %v", err)
	}
	defer zstdReader.Close()
	got, err := io.ReadAll(zstdReader)
	if err != nil {
		t.Fatalf("read zstd content: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("zstd content mismatch")
	}
}

func TestPusherDetectsSourceMutationDuringUpload(t *testing.T) {
	path := writePusherTestFile(t)
	storage := &mutatingObjectStore{path: path}
	pusher := NewPusher(storage, nil, nil)
	procFile := preparePusherArchive(t, strata.ArchivePlan{File: &strata.SourceFile{SourcePath: path}})
	procFile.ObjectKey = "source.fingerprint.log"

	_, err := pusher.Push(context.Background(), procFile)
	if !errors.Is(err, strata.ErrFileChanged) {
		t.Fatalf("Push() error = %v, want %v", err, strata.ErrFileChanged)
	}
}

func TestPusherRemoveSourceDeletesSourceWhenEnabled(t *testing.T) {
	path := writePusherTestFile(t)

	file := preparePusherArchive(t, strata.ArchivePlan{File: &strata.SourceFile{SourcePath: path}, DeleteSource: true})
	(SourceReclaimer{}).RemoveSource(t.Context(), file)

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("source file should be deleted, stat error = %v", err)
	}
}

func TestPusherRemoveSourceKeepsSourceWhenDisabled(t *testing.T) {
	path := writePusherTestFile(t)

	(SourceReclaimer{}).RemoveSource(context.Background(), &strata.PreparedArchive{
		OriginalFile: &strata.SourceFile{SourcePath: path},
		Delete:       false,
	})

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("source file should be kept: %v", err)
	}
}

func writePusherTestFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.log")
	if err := os.WriteFile(path, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	return path
}

type noopObjectStore struct{}

func (noopObjectStore) Put(ctx context.Context, key string, reader io.Reader, metadata strata.ObjectMetadata) error {
	return nil
}

func (noopObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	return nil
}

func (noopObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (noopObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

type captureObjectStore struct {
	key      string
	body     []byte
	metadata strata.ObjectMetadata
}

type mutatingObjectStore struct {
	noopObjectStore
	path string
}

func (s *mutatingObjectStore) Put(_ context.Context, _ string, reader io.Reader, _ strata.ObjectMetadata) error {
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return err
	}
	return os.WriteFile(s.path, []byte("changed"), 0o644)
}

func (r *captureObjectStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	metadata strata.ObjectMetadata,
) error {
	body, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	r.key = key
	r.body = body
	r.metadata = metadata
	return nil
}

func (r *captureObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	return nil
}

func (r *captureObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (r *captureObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

func TestRemoveSourcePreservesChangesAfterUpload(t *testing.T) {
	for _, change := range []string{"append", "rotate", "unchanged"} {
		t.Run(change, func(t *testing.T) {
			path := writePusherTestFile(t)
			locker := NewFileLocker()
			processor := NewProcessor(locker)
			file, err := processor.Process(context.Background(), &strata.ArchivePlan{
				File:         &strata.SourceFile{SourceName: "source", Name: "app.log", SourcePath: path},
				Compressed:   false,
				DeleteSource: true,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			pusher := NewPusher(&captureObjectStore{}, nil, nil)
			if _, err := pusher.Push(context.Background(), file); err != nil {
				t.Fatal(err)
			}
			switch change {
			case "append":
				f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteString("new log data"); err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			case "rotate":
				if err := os.Rename(path, path+".old"); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("new file"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			(SourceReclaimer{}).RemoveSource(context.Background(), file)
			_, err = os.Stat(path)
			if change == "unchanged" {
				if !os.IsNotExist(err) {
					t.Fatalf("unchanged source not removed: %v", err)
				}
			} else if err != nil {
				t.Fatalf("changed source removed: %v", err)
			}
		})
	}
}

func TestProcessorAcquiresLockForExplicitFile(t *testing.T) {
	path := writePusherTestFile(t)
	locker := NewFileLocker()
	if err := locker.TryLock(path); err != nil {
		t.Fatal(err)
	}
	defer locker.Unlock(path)
	file := strata.NewUnlockedFile(&strata.SourceFile{SourcePath: path})
	processor := NewProcessor(locker)
	if _, err := processor.Process(context.Background(), &strata.ArchivePlan{File: file.File, Compressed: false}, file.ReleaseFunc()); !errors.Is(err, strata.ErrFileLocked) {
		t.Fatalf("explicit file bypassed lock: %v", err)
	}
}

func TestUploadByteStatistics(t *testing.T) {
	for _, compression := range []bool{false, true} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			path := writePusherTestFile(t)
			storage := &captureObjectStore{}
			file := preparePusherArchive(t, strata.ArchivePlan{File: &strata.SourceFile{SourcePath: path}, Compressed: compression})
			file.ObjectKey = "object"

			object, err := NewPusher(storage, nil, nil).Push(context.Background(), file)
			if err != nil {
				t.Fatal(err)
			}
			if file.UploadStats.ReadBytes != 5 || file.UploadStats.UploadBytes != int64(len(storage.body)) {
				t.Fatalf("stats=%+v body=%d", file.UploadStats, len(storage.body))
			}
			if object.Size != file.UploadStats.UploadBytes {
				t.Fatal("object size and stream count differ")
			}
		})
	}
}

type partialReadObjectStore struct {
	noopObjectStore
	err error
}

func (s partialReadObjectStore) Put(_ context.Context, _ string, reader io.Reader, _ strata.ObjectMetadata) error {
	_, err := io.CopyN(io.Discard, reader, 2)
	if err != nil {
		return err
	}
	return s.err
}

func TestFailedUploadRetainsPartialByteStatistics(t *testing.T) {
	path := writePusherTestFile(t)
	cause := errors.New("connection failed")
	file := preparePusherArchive(t, strata.ArchivePlan{File: &strata.SourceFile{SourcePath: path}})

	_, err := NewPusher(partialReadObjectStore{err: cause}, nil, nil).Push(context.Background(), file)
	if !errors.Is(err, cause) {
		t.Fatal(err)
	}
	if file.UploadStats.ReadBytes != 2 || file.UploadStats.UploadBytes != 2 {
		t.Fatalf("partial stats=%+v", file.UploadStats)
	}
}

func TestProcessorAndPusherUseConfiguredCompressionLevel(t *testing.T) {
	sizes := map[int]int{}
	for _, level := range []int{1, 22} {
		dir := t.TempDir()
		path := filepath.Join(dir, "app.log")
		data := bytes.Repeat([]byte("source log content\n"), 4096)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		processor := NewProcessor(NewFileLocker())
		file, err := processor.Process(context.Background(), &strata.ArchivePlan{
			File:             &strata.SourceFile{SourcePath: path, SourceName: "demo", Name: "app.log"},
			Compressed:       true,
			CompressionLevel: &level,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		store := &captureObjectStore{}
		object, err := NewPusher(store, nil, nil).Push(context.Background(), file)
		if err != nil {
			file.Close()
			t.Fatal(err)
		}
		file.Close()
		reader, err := content.OpenReaderAt(bytes.NewReader(store.body), object.Size, true)
		if err != nil || !object.Seekable || reader.Kind() != content.KindSeekable {
			t.Fatalf("object=%+v err=%v", object, err)
		}
		sizes[level] = len(store.body)
		if file.UploadStats.UploadBytes != int64(len(store.body)) {
			t.Fatal("compressed byte count lost")
		}
	}
	if sizes[22] > sizes[1] {
		t.Fatalf("zstd level did not reach pusher: %v", sizes)
	}
}

func preparePusherArchive(t *testing.T, plan strata.ArchivePlan) *strata.PreparedArchive {
	t.Helper()
	file, err := NewProcessor(NewFileLocker()).Process(t.Context(), &plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func TestPusherAndReclaimerRequirePreparedSource(t *testing.T) {
	path := writePusherTestFile(t)
	file := &strata.PreparedArchive{OriginalFile: &strata.SourceFile{SourcePath: path}, Delete: true}
	if _, err := NewPusher(&captureObjectStore{}, nil, nil).Push(t.Context(), file); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("unprepared upload error=%v", err)
	}
	result := SourceReclaimer{}.RemoveSource(t.Context(), file)
	if result.Outcome != strata.ReclaimFailed || !errors.Is(result.Err, strata.ErrInvalidInput) {
		t.Fatalf("unprepared removal=%+v", result)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("source changed: %v", err)
	}
}

func TestSeekableStreamDecodesAndIndexes(t *testing.T) {
	data := bytes.Repeat([]byte("line of text\n"), 50000)
	stream, err := NewSeekableStream(t.Context(), bytes.NewReader(data), 3, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	object, err := io.ReadAll(stream)
	stream.Close()
	if err != nil {
		t.Fatal(err)
	}
	r, err := content.OpenReaderAt(bytes.NewReader(object), int64(len(object)), true)
	if err != nil || r.Kind() != content.KindSeekable {
		t.Fatalf("kind=%v err=%v", r.Kind(), err)
	}
	if total, err := r.TotalLines(t.Context()); err != nil || total != 50000 {
		t.Fatalf("total=%d err=%v", total, err)
	}
}
