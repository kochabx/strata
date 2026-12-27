package ingest

import (
	"cmp"
	"container/heap"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

func TestCollectFileStreamRejectsMissingManualPath(t *testing.T) {
	cfg := Config{
		ProcessWorkers: 1,
		UploadWorkers:  1}

	push, err := newTestArchiveService(t, cfg, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	defer push.Close()

	missingPath := filepath.Join(t.TempDir(), "missing.log")
	_, err = push.planner.Discover(context.Background(), &Command{
		Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(),
		Paths: []string{missingPath},
	})
	if err == nil {
		t.Fatal("collectFileStream accepted missing explicit path")
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("collectFileStream error = %v, want os.ErrNotExist", err)
	}
}

func TestScannerDiscoverReportsWalkError(t *testing.T) {
	cfg := Config{}

	push, err := newTestArchiveService(t, cfg, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	defer push.Close()

	missingPath := filepath.Join(t.TempDir(), "missing")
	stream := push.planner.scanner.Discover(context.Background(), &strata.DiscoveryFilter{Path: missingPath})
	for range stream.Files {
	}

	err = stream.Wait()
	if err == nil {
		t.Fatal("Discover did not report missing path error")
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Discover error = %v, want os.ErrNotExist", err)
	}
	if !strings.Contains(err.Error(), missingPath) {
		t.Fatalf("Discover error = %v, want missing path details", err)
	}
}

func TestScannerDiscoverHoldsFileLockUntilReleased(t *testing.T) {
	cfg := Config{}

	push, err := newTestArchiveService(t, cfg, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	defer push.Close()

	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}

	first := push.planner.scanner.Discover(context.Background(), &strata.DiscoveryFilter{Path: dir})
	file := <-first.Files
	if file == nil {
		t.Fatal("first scan did not discover file")
	}

	second := push.planner.scanner.Discover(context.Background(), &strata.DiscoveryFilter{Path: dir})
	for file := range second.Files {
		t.Fatalf("second scan discovered locked file %q", file.File.SourcePath)
	}
	if err := second.Wait(); err != nil {
		t.Fatalf("second scan error = %v", err)
	}

	releaseLockedFile(file)
	for range first.Files {
	}
	if err := first.Wait(); err != nil {
		t.Fatalf("first scan error = %v", err)
	}

	third := push.planner.scanner.Discover(context.Background(), &strata.DiscoveryFilter{Path: dir})
	file = <-third.Files
	if file == nil {
		t.Fatal("third scan did not discover file after release")
	}
	releaseLockedFile(file)
	for range third.Files {
	}
	if err := third.Wait(); err != nil {
		t.Fatalf("third scan error = %v", err)
	}
}

func TestScannerDiscoverIncludesEmptyAndSkipsSymlinks(t *testing.T) {
	cfg := Config{}

	push, err := newTestArchiveService(t, cfg, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	defer push.Close()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "empty.log"), nil, 0o644); err != nil {
		t.Fatalf("write empty file: %v", err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing.log"), filepath.Join(dir, "vanished.log")); err != nil {
		t.Fatalf("create dangling symlink: %v", err)
	}
	nonEmptyPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(nonEmptyPath, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write non-empty file: %v", err)
	}

	stream := push.planner.scanner.Discover(context.Background(), &strata.DiscoveryFilter{Path: dir})
	var files []*strata.LockedFile
	for file := range stream.Files {
		files = append(files, file)
	}
	defer releaseLockedFiles(files)

	if err := stream.Wait(); err != nil {
		t.Fatalf("Discover error = %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("discovered files = %d, want 2", len(files))
	}
	if files[0].File.SourcePath != nonEmptyPath {
		t.Fatalf("discovered path = %q, want %q", files[0].File.SourcePath, nonEmptyPath)
	}
}

func TestKeepLRUFileReleasesFilesOutsideLimit(t *testing.T) {
	locker := fs.NewFileLocker()
	files := []*strata.LockedFile{
		testFileWithAccess(t, locker, "newer.log", 30),
		testFileWithAccess(t, locker, "older.log", 10),
	}

	files = keepLRUFile(files, testFileWithAccess(t, locker, "oldest.log", 5), 2)

	slices.SortFunc(files, func(a, b *strata.LockedFile) int {
		return cmp.Compare(a.File.Name, b.File.Name)
	})
	if len(files) != 2 {
		t.Fatalf("files = %d, want 2", len(files))
	}
	if files[0].File.Name != "older.log" || files[1].File.Name != "oldest.log" {
		t.Fatalf("kept files = %q, %q; want older.log and oldest.log", files[0].File.Name, files[1].File.Name)
	}
	if locker.IsLocked("newer.log") {
		t.Fatal("newer.log should have been released")
	}

	h := lruHeap(files)
	heap.Init(&h)
	files = keepLRUFile(h, testFileWithAccess(t, locker, "newest.log", 40), 2)
	if locker.IsLocked("newest.log") {
		t.Fatal("newest.log should have been released")
	}
}

func TestArchiveServiceCloseCancelsAndWaitsForRunningTask(t *testing.T) {
	cfg := Config{
		ProcessWorkers: 1,
		UploadWorkers:  1,
		UploadTimeout:  60 * time.Second}

	storage := &blockingObjectStore{
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
	}
	push, err := newTestArchiveService(t, cfg, noopFileRepository{}, storage)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}

	pushDone := make(chan error, 1)
	go func() {
		_, err := push.Run(context.Background(), &Command{
			Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(),
			Paths: []string{path},
		})
		pushDone <- err
	}()

	select {
	case <-storage.started:
	case <-time.After(time.Second):
		t.Fatal("upload did not start")
	}

	closeDone := make(chan struct{})
	go func() {
		push.Close()
		close(closeDone)
	}()

	select {
	case <-storage.canceled:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel running upload")
	}
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close did not wait for running task to finish")
	}
	select {
	case err := <-pushDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Push() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Push did not return after Close")
	}
}

func testFileWithAccess(t *testing.T, locker *fs.FileLocker, name string, accessTime int64) *strata.LockedFile {
	t.Helper()
	if err := locker.TryLock(name); err != nil {
		t.Fatalf("lock test file %s: %v", name, err)
	}
	file := fs.NewLockedFile(&strata.SourceFile{
		MachineID:  "machine-1",
		SourceName: "default",
		Name:       name,
		Metadata: strata.FileMetadata{
			AccessTime: accessTime,
			ChangeTime: accessTime,
		},
	}, locker, name)
	return file
}

func TestRunPipelineScanErrorDoesNotCancelPushContext(t *testing.T) {
	cfg := Config{
		ProcessWorkers: 1,
		UploadWorkers:  1,
		ProcessBuffer:  1,
		UploadTimeout:  60 * time.Second}

	repo := &countingFileRepository{}
	storage := &gateObjectStore{
		started: make(chan struct{}),
		release: make(chan struct{}),
		done:    make(chan error, 1),
	}
	push, err := newTestArchiveService(t, cfg, repo, storage)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	defer push.Close()

	path := filepath.Join(t.TempDir(), "app.log")
	if err := os.WriteFile(path, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}

	fileCh := make(chan *strata.LockedFile, 1)
	fileCh <- fs.NewLockedFile(&strata.SourceFile{
		MachineID:  "machine-1",
		SourceName: "default",
		Name:       "app.log",
		SourcePath: path,
		Metadata: strata.FileMetadata{
			Size:       5,
			BirthTime:  time.Now().Add(-time.Hour).Unix(),
			ChangeTime: time.Now().Add(-time.Hour).Unix(),
		},
	}, nil, "")
	close(fileCh)
	scanErr := errors.New("scan /data/log: failed to get file stats for /data/log/missing.log: no such file or directory")

	trackedTask, err := push.taskTracker.Create(archiveProgress{Trigger: strata.TriggerScheduled, SkipEmptyAudit: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := push.taskTracker.Start(trackedTask.ID()); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		push.runPipeline(context.Background(), trackedTask.ID(), strata.NewFileStream(fileCh, func() error {
			return scanErr
		}), nil, func() {})
		close(done)
	}()

	select {
	case <-storage.started:
	case <-time.After(time.Second):
		t.Fatal("upload did not start")
	}
	close(storage.release)

	select {
	case err := <-storage.done:
		if err != nil {
			t.Fatalf("upload context error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("upload did not finish")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pipeline did not finish")
	}
	if got := repo.created.Load(); got != 1 {
		t.Fatalf("created files = %d, want 1", got)
	}
	if snapshot, err := push.taskTracker.Snapshot(trackedTask.ID()); err != nil || snapshot.Status != strata.JobFailed {
		t.Fatalf("Snapshot() error = %v, want %v", err, errJobNotFound)
	}
}

func TestPushTimeoutAppliesPerFileTransferNotWholeTask(t *testing.T) {
	cfg := Config{
		ProcessWorkers: 1,
		UploadWorkers:  1,
		UploadTimeout:  1 * time.Second}

	repo := &delayingCreateRepository{
		delayFirstCreate: 1100 * time.Millisecond,
	}
	storage := &recordingObjectStore{}
	push, err := newTestArchiveService(t, cfg, repo, storage)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	defer push.Close()

	dir := t.TempDir()
	paths := []string{
		filepath.Join(dir, "first.log"),
		filepath.Join(dir, "second.log"),
	}
	for _, path := range paths {
		if err := os.WriteFile(path, []byte("hello"), 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	if _, err := push.Run(context.Background(), &Command{
		Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(),
		Paths: paths,
	}); err != nil {
		t.Fatalf("Push() error = %v", err)
	}

	if got := storage.uploads.Load(); got != 2 {
		t.Fatalf("uploads = %d, want 2", got)
	}
	if got := repo.created.Load(); got != 2 {
		t.Fatalf("created files = %d, want 2", got)
	}
	if got := storage.canceled.Load(); got != 0 {
		t.Fatalf("canceled uploads = %d, want 0", got)
	}
}

type noopFileRepository struct{}

func (noopFileRepository) MarkUploaded(ctx context.Context, file *strata.ArchiveReservation) error {
	return nil
}

func (noopFileRepository) Delete(ctx context.Context, id int64) error { return nil }

func (noopFileRepository) Update(ctx context.Context, file *strata.File) error { return nil }

func (noopFileRepository) Get(ctx context.Context, id int64) (*strata.File, error) {
	return nil, strata.ErrNotFound
}

func (noopFileRepository) Query(ctx context.Context, filter strata.Query) ([]*strata.File, error) {
	return nil, nil
}

func (noopFileRepository) Exists(ctx context.Context, source, name, fingerprint string) (bool, error) {
	return false, nil
}

type noopObjectStore struct{}

func (noopObjectStore) Put(ctx context.Context, key string, reader io.Reader, metadata strata.ObjectMetadata) error {
	return nil
}

func (noopObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	return nil
}

func (noopObjectStore) Delete(ctx context.Context, name string) error { return nil }

func (noopObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

type blockingObjectStore struct {
	started  chan struct{}
	canceled chan struct{}
}

func (r *blockingObjectStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	metadata strata.ObjectMetadata,
) error {
	close(r.started)
	<-ctx.Done()
	close(r.canceled)
	return ctx.Err()
}

func (r *blockingObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	return nil
}

func (r *blockingObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (r *blockingObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

type countingFileRepository struct {
	noopFileRepository
	created atomic.Int64
}

func (r *countingFileRepository) MarkUploaded(ctx context.Context, file *strata.ArchiveReservation) error {
	r.created.Add(1)
	return nil
}

func (r *countingFileRepository) Delete(ctx context.Context, id int64) error { return nil }

func (r *countingFileRepository) Update(ctx context.Context, file *strata.File) error {
	return nil
}

func (r *countingFileRepository) Get(ctx context.Context, id int64) (*strata.File, error) {
	return nil, strata.ErrNotFound
}

func (r *countingFileRepository) Query(ctx context.Context, filter strata.Query) ([]*strata.File, error) {
	return nil, nil
}

func (r *countingFileRepository) Exists(ctx context.Context, source, name, fingerprint string) (bool, error) {
	return false, nil
}

type delayingCreateRepository struct {
	noopFileRepository
	created          atomic.Int64
	delayFirstCreate time.Duration
}

func (r *delayingCreateRepository) MarkUploaded(ctx context.Context, file *strata.ArchiveReservation) error {
	if r.created.Add(1) == 1 && r.delayFirstCreate > 0 {
		time.Sleep(r.delayFirstCreate)
	}
	return nil
}

func (r *delayingCreateRepository) Delete(ctx context.Context, id int64) error { return nil }

func (r *delayingCreateRepository) Update(ctx context.Context, file *strata.File) error {
	return nil
}

func (r *delayingCreateRepository) Get(ctx context.Context, id int64) (*strata.File, error) {
	return nil, strata.ErrNotFound
}

func (r *delayingCreateRepository) Query(ctx context.Context, filter strata.Query) ([]*strata.File, error) {
	return nil, nil
}

func (r *delayingCreateRepository) Exists(ctx context.Context, source, name, fingerprint string) (bool, error) {
	return false, nil
}

type recordingObjectStore struct {
	uploads  atomic.Int64
	canceled atomic.Int64
}

func (r *recordingObjectStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	metadata strata.ObjectMetadata,
) error {
	r.uploads.Add(1)
	if err := ctx.Err(); err != nil {
		r.canceled.Add(1)
		return err
	}
	if _, err := io.Copy(io.Discard, reader); err != nil {
		if ctx.Err() != nil {
			r.canceled.Add(1)
		}
		return err
	}
	return nil
}

func (r *recordingObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	return nil
}

func (r *recordingObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (r *recordingObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

type gateObjectStore struct {
	started chan struct{}
	release chan struct{}
	done    chan error
}

func (r *gateObjectStore) Put(ctx context.Context, key string, reader io.Reader, metadata strata.ObjectMetadata) error {
	close(r.started)
	<-r.release
	if err := ctx.Err(); err != nil {
		r.done <- err
		return err
	}
	_, err := io.Copy(io.Discard, reader)
	r.done <- err
	return err
}

func (r *gateObjectStore) Get(ctx context.Context, key string, writer io.Writer) error {
	return nil
}

func (r *gateObjectStore) Delete(ctx context.Context, name string) error {
	return nil
}

func (r *gateObjectStore) Exists(ctx context.Context, name string) (bool, error) {
	return false, nil
}

func (noopFileRepository) FindByIdentity(context.Context, strata.ArchiveIdentity) (*strata.ArchiveReservation, error) {
	return nil, strata.ErrNotFound
}

func (noopFileRepository) Reserve(_ context.Context, e *strata.File, _ string) (*strata.ArchiveReservation, error) {
	entry := *e
	entry.ID = 1
	copy := strata.ArchiveReservation{File: entry,
		State:      strata.ArchivePending,
		LeaseToken: "test"}
	return &copy, nil
}

func (noopFileRepository) Renew(context.Context, int64, string) error { return nil }

func (noopFileRepository) Commit(context.Context, int64, string) error { return nil }

func (noopFileRepository) Release(context.Context, int64, string) error { return nil }
