package restore

import (
	"bytes"
	"cmp"
	"context"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/kochabx/strata/internal/strata"
)

func TestPullDecompressesZstdAndDirectlyDownloadsUncompressedFiles(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:          1,
			Name:        "app.log",
			Fingerprint: "zstdhash",
			Object: strata.ArchivedObject{
				Key:        "app.zstdhash.log.zst",
				Compressed: true,
			},
		},
		{
			ID:          2,
			Name:        "plain.log",
			Fingerprint: "plainhash",
			Object: strata.ArchivedObject{
				Key:        "plain.plainhash.log",
				Compressed: false,
			},
		},
	}
	storage := &memoryObjectStore{
		objects: map[string][]byte{
			"app.zstdhash.log.zst": zstdBytes(t, []byte("compressed log\n")),
			"plain.plainhash.log":  []byte("plain log\n"),
		},
	}
	service := newTestRestoreService(t, outputDir, true, files, storage)

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}}); err != nil {
		t.Fatalf("Pull() error = %v", err)
	}

	assertFileContent(t, filepath.Join(outputDir, "app.log"), "compressed log\n")
	assertFileContent(t, filepath.Join(outputDir, "plain.log"), "plain log\n")
	if _, err := os.Stat(filepath.Join(outputDir, "app.zstdhash.log.zst")); !os.IsNotExist(err) {
		t.Fatalf("temporary zstd object should be removed, stat error = %v", err)
	}
}

func TestPullRemovesEmptyIntermediateDirectories(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:   1,
			Name: "app.log",
			Object: strata.ArchivedObject{
				Key:        "default/2026/app.hash.log.zst",
				Compressed: true,
			},
		},
	}
	storage := &memoryObjectStore{objects: map[string][]byte{
		"default/2026/app.hash.log.zst": zstdBytes(t, []byte("log\n")),
	}}
	service := newTestRestoreService(t, outputDir, true, files, storage)

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}}); err != nil {
		t.Fatalf("Pull() error = %v", err)
	}

	assertFileContent(t, filepath.Join(outputDir, "app.log"), "log\n")
	if _, err := os.Stat(filepath.Join(outputDir, "default")); !os.IsNotExist(err) {
		t.Fatalf("empty intermediate directory should be removed, stat error = %v", err)
	}
	if _, err := os.Stat(outputDir); err != nil {
		t.Fatalf("output directory should be preserved: %v", err)
	}
}

func TestPullWithoutDecompressUsesVersionIdentity(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:          1,
			Name:        "app.log",
			Fingerprint: "zstdhash",
			Object: strata.ArchivedObject{
				Key:        "app.zstdhash.log.zst",
				Compressed: true,
			},
		},
	}
	body := zstdBytes(t, []byte("compressed log\n"))
	storage := &memoryObjectStore{objects: map[string][]byte{
		"app.zstdhash.log.zst": body,
	}}
	service := newTestRestoreService(t, outputDir, false, files, storage)

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}}); err != nil {
		t.Fatalf("Pull() error = %v", err)
	}

	got, err := os.ReadFile(filepath.Join(outputDir, "app.log.zst"))
	if err != nil {
		t.Fatalf("read remote object output: %v", err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("downloaded object mismatch")
	}
	if _, err := os.Stat(filepath.Join(outputDir, "app.log")); !os.IsNotExist(err) {
		t.Fatalf("decompressed output should not exist, stat error = %v", err)
	}
}

func TestPullWithoutDecompressPreservesRelativeDirectories(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:          1,
			Name:        "app-a/app.log",
			Fingerprint: "hash-a",
			Object: strata.ArchivedObject{
				Key:        "app-a/app.hash-a.log.zst",
				Compressed: true,
			},
		},
		{
			ID:          2,
			Name:        "app-b/app.log",
			Fingerprint: "hash-b",
			Object: strata.ArchivedObject{
				Key:        "app-b/app.hash-b.log.zst",
				Compressed: true,
			},
		},
	}
	storage := &memoryObjectStore{
		objects: map[string][]byte{
			"app-a/app.hash-a.log.zst": []byte("app a compressed\n"),
			"app-b/app.hash-b.log.zst": []byte("app b compressed\n"),
		},
	}
	service := newTestRestoreService(t, outputDir, false, files, storage)

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}}); err != nil {
		t.Fatalf("Pull() error = %v", err)
	}

	assertFileContent(t, filepath.Join(outputDir, "app-a/app.log.zst"), "app a compressed\n")
	assertFileContent(t, filepath.Join(outputDir, "app-b/app.log.zst"), "app b compressed\n")
}

func TestPullRejectsUnsafeArchiveRelativePath(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:          1,
			Name:        "../app.log",
			Fingerprint: "hash",
			Object: strata.ArchivedObject{
				Key:        "../app.hash.log",
				Compressed: false,
			},
		},
	}
	service := newTestRestoreService(t, outputDir, false, files, &memoryObjectStore{objects: map[string][]byte{}})

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "../app.log"}}); err == nil {
		t.Fatal("Pull accepted unsafe remote output path")
	}
}

func TestPullDoesNotInferCompressionFromRemoteSuffix(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:          1,
			Name:        "suffix.log",
			Fingerprint: "suffixhash",
			Object: strata.ArchivedObject{
				Key:        "suffix.suffixhash.log.zst",
				Compressed: false,
			},
		},
	}
	body := []byte("not actually zstd\n")
	storage := &memoryObjectStore{objects: map[string][]byte{
		"suffix.suffixhash.log.zst": body,
	}}
	service := newTestRestoreService(t, outputDir, true, files, storage)

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "suffix.log"}}); err != nil {
		t.Fatalf("Pull() error = %v", err)
	}

	assertFileContent(t, filepath.Join(outputDir, "suffix.log"), string(body))
	if _, err := os.Stat(filepath.Join(outputDir, "suffix.suffixhash.log.zst")); !os.IsNotExist(err) {
		t.Fatalf("remote object name output should not exist, stat error = %v", err)
	}
}

func TestRestoreServiceCloseCancelsAndWaitsForRunningTask(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:          1,
			Name:        "app.log",
			Fingerprint: "hash",
			Object: strata.ArchivedObject{
				Key:        "app.hash.log",
				Compressed: false,
			},
		},
	}
	storage := &blockingDownloadObjectStore{
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
	}
	service := newTestRestoreService(t, outputDir, false, files, storage)

	pullDone := make(chan error, 1)
	go func() {
		pullDone <- service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}})
	}()

	select {
	case <-storage.started:
	case <-time.After(time.Second):
		t.Fatal("download did not start")
	}

	closeDone := make(chan struct{})
	go func() {
		service.Close()
		close(closeDone)
	}()

	select {
	case <-storage.canceled:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel running download")
	}
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close did not wait for running pull to finish")
	}
	select {
	case err := <-pullDone:
		if err == nil {
			t.Fatal("Pull() should return cancellation error")
		}
	case <-time.After(time.Second):
		t.Fatal("Pull did not return after Close")
	}
}

func TestPullTimeoutAppliesPerDownloadNotWholeTask(t *testing.T) {
	outputDir := t.TempDir()
	files := []*strata.File{
		{
			ID:          1,
			Name:        "a-slow.log",
			Fingerprint: "slowhash",
			Object: strata.ArchivedObject{
				Key:        "slow.slowhash.log",
				Compressed: false,
			},
		},
		{
			ID:          2,
			Name:        "b-fast.log",
			Fingerprint: "fasthash",
			Object: strata.ArchivedObject{
				Key:        "fast.fasthash.log",
				Compressed: false,
			},
		},
	}
	storage := &timeoutThenDownloadObjectStore{}
	service, err := NewService(
		Config{
			Mode:       ModeLatest,
			Decompress: false,
			Workers:    1,
			Timeout:    time.Second,
			Output:     outputDir,
		},
		staticFileRepository{files: files},
		storage,
	)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	t.Cleanup(service.Close)

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}}); err == nil {
		t.Fatal("Pull() should report the timed out first download")
	}

	assertFileContent(t, filepath.Join(outputDir, "b-fast.log"), "fast log\n")
	if got := storage.fastDownloads.Load(); got != 1 {
		t.Fatalf("fast downloads = %d, want 1", got)
	}
}

func TestPullRejectsNilFilter(t *testing.T) {
	service := newTestRestoreService(t, t.TempDir(), false, nil, &memoryObjectStore{objects: map[string][]byte{}})

	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{TimeRange: strata.TimeRange{Start: 10, End: 5}}}); err == nil {
		t.Fatal("Pull accepted invalid filter")
	}
}

func TestRestoreTargetDoesNotMutateArchive(t *testing.T) {
	entry := &strata.File{
		ID:     1,
		Name:   "app.log",
		Object: strata.ArchivedObject{Key: "object", Compressed: false},
	}
	before := *entry
	target, err := restorePath(entry, ModeLatest, true)
	if err != nil || target != "app.log" || !reflect.DeepEqual(*entry, before) {
		t.Fatalf("target=%s error=%v entry=%+v", target, err, entry)
	}
}

func newTestRestoreService(
	t *testing.T,
	outputDir string,
	decompress bool,
	files []*strata.File,
	storage ObjectReader,
) *Service {
	t.Helper()
	mode := ModeMerge
	if !decompress {
		mode = ModeLatest
	}
	service, err := NewService(
		Config{Mode: mode, Decompress: decompress, Workers: 1, Output: outputDir},
		staticFileRepository{files: files},
		storage,
	)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	t.Cleanup(service.Close)
	return service
}

func zstdBytes(t *testing.T, body []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer, err := zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(body); err != nil {
		t.Fatalf("write zstd body: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close zstd writer: %v", err)
	}
	return buf.Bytes()
}

func assertFileContent(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(got) != want {
		t.Fatalf("%s = %q, want %q", path, got, want)
	}
}

type staticFileRepository struct {
	files []*strata.File
}

func (r staticFileRepository) Create(ctx context.Context, file *strata.File) error {
	return nil
}

func (r staticFileRepository) Delete(ctx context.Context, id int64) error {
	return nil
}

func (r staticFileRepository) Update(ctx context.Context, file *strata.File) error {
	return nil
}

func (r staticFileRepository) Get(ctx context.Context, id int64) (*strata.File, error) {
	return nil, nil
}

func (r staticFileRepository) Walk(ctx context.Context, _ strata.Filter, visit func(*strata.File) error) error {
	files := append([]*strata.File(nil), r.files...)
	slices.SortStableFunc(files, func(a, b *strata.File) int {
		if order := cmp.Compare(a.SourceName, b.SourceName); order != 0 {
			return order
		}
		if order := cmp.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		if order := cmp.Compare(a.Metadata.BirthTime, b.Metadata.BirthTime); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	for _, e := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(e); err != nil {
			return err
		}
	}
	return nil
}

func (r staticFileRepository) Exists(ctx context.Context, source, name, fingerprint string) (bool, error) {
	return false, nil
}

type memoryObjectStore struct {
	objects map[string][]byte
}

func (r *memoryObjectStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	metadata strata.ObjectMetadata,
) error {
	return nil
}

func (r *memoryObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	_, err := writer.Write(r.objects[key])
	return err
}

func (r *memoryObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (r *memoryObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	_, ok := r.objects[name]
	return ok, nil
}

type blockingDownloadObjectStore struct {
	started  chan struct{}
	canceled chan struct{}
}

func (r *blockingDownloadObjectStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	metadata strata.ObjectMetadata,
) error {
	return nil
}

func (r *blockingDownloadObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	close(r.started)
	<-ctx.Done()
	close(r.canceled)
	return ctx.Err()
}

func (r *blockingDownloadObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (r *blockingDownloadObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

type timeoutThenDownloadObjectStore struct {
	fastDownloads atomic.Int64
}

func (r *timeoutThenDownloadObjectStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	metadata strata.ObjectMetadata,
) error {
	return nil
}

func (r *timeoutThenDownloadObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	if key == "slow.slowhash.log" {
		<-ctx.Done()
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.fastDownloads.Add(1)
	_, err := writer.Write([]byte("fast log\n"))
	return err
}

func (r *timeoutThenDownloadObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (r *timeoutThenDownloadObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

func TestPullSeparatesSourceNamesWithSameRelativeName(t *testing.T) {
	output := t.TempDir()
	var files []*strata.File
	storage := &memoryObjectStore{objects: map[string][]byte{}}
	for _, app := range []string{"app-a", "app-b"} {
		key := app + "/pod/server.hash.log.zst"
		files = append(files, &strata.File{
			ID:         1,
			SourceName: app,
			Name:       "pod/server.log",
			Object: strata.ArchivedObject{
				Key:        key,
				Compressed: true,
			},
		})
		storage.objects[key] = zstdBytes(t, []byte(app+"\n"))
	}
	service := newTestRestoreService(t, output, true, files, storage)
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "pod/server.log"}}); err != nil {
		t.Fatal(err)
	}
	for _, app := range []string{"app-a", "app-b"} {
		assertFileContent(t, filepath.Join(output, app, "pod/server.log"), app+"\n")
	}
}

func (r staticFileRepository) WalkLatest(
	ctx context.Context,
	criteria strata.Filter,
	visit func(*strata.File) error,
) error {
	latest := map[strata.FileIdentity]*strata.File{}
	for _, entry := range r.files {
		key := entry.FileIdentity()
		if old := latest[key]; old == nil || entry.ID > old.ID {
			latest[key] = entry
		}
	}
	files := make([]*strata.File, 0, len(latest))
	for _, entry := range latest {
		files = append(files, entry)
	}
	return (staticFileRepository{files: files}).Walk(ctx, criteria, visit)
}
