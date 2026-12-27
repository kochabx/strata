package ingest

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type failingArchiveRepository struct {
	noopFileRepository
	err error
}

func (r failingArchiveRepository) MarkUploaded(context.Context, *strata.ArchiveReservation) error {
	return r.err
}

type failingArchiveStorage struct {
	noopObjectStore
	putErr           error
	uploads, deletes int
}

func (s *failingArchiveStorage) Put(_ context.Context, _ string, body io.Reader, _ strata.ObjectMetadata) error {
	s.uploads++
	if s.putErr != nil {
		return s.putErr
	}
	_, err := io.Copy(io.Discard, body)
	return err
}

func (s *failingArchiveStorage) Delete(context.Context, string) error {
	s.deletes++
	return nil
}

func TestArchiveReturnsFailuresAndPreservesSourceAndObject(t *testing.T) {
	for _, stage := range []string{"upload", "metadata"} {
		t.Run(stage, func(t *testing.T) {
			cause := errors.New(stage + " failed")
			store := &failingArchiveStorage{}
			repo := failingArchiveRepository{}
			if stage == "upload" {
				store.putErr = cause
			} else {
				repo.err = cause
			}
			locker := fs.NewFileLocker()
			service, err := NewService(Config{
				Sources: []strata.SourceConfig{
					{
						Name:   "default",
						Path:   os.TempDir(),
						Policy: strata.SourcePolicy{Compressed: false, DeleteSource: true},
					},
				},
			}, repo, store,
				fs.NewScanner(fs.ScannerConfig{}, locker),
				fs.NewProcessor(locker),
				NewPusher(store, nil, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			path := filepath.Join(t.TempDir(), "app.log")
			if err := os.WriteFile(path, []byte("hello"), 0600); err != nil {
				t.Fatal(err)
			}
			result, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}})
			if !errors.Is(err, cause) {
				t.Fatalf("Archive error=%v, want %v", err, cause)
			}
			if result == nil || result.ID == "" {
				t.Fatal("missing task identity")
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("source lost: %v", err)
			}
			if store.uploads != 1 || store.deletes != 0 {
				t.Fatalf("uploads=%d deletes=%d", store.uploads, store.deletes)
			}
			if locker.IsLocked(path) {
				t.Fatal("source lock leaked")
			}
			// Retrying repairs an uncertain metadata outcome without deleting the
			// uploaded object, then removes the unchanged local source.
			store.putErr = nil
			service.repo = noopFileRepository{}
			if _, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("successful retry kept source: %v", err)
			}
			if store.deletes != 0 {
				t.Fatal("retry deleted a shared object")
			}
		})
	}
}

type collectedScanner struct{ files []*strata.LockedFile }

func (s collectedScanner) Discover(context.Context, *strata.DiscoveryFilter) strata.FileStream {
	ch := make(chan *strata.LockedFile, len(s.files))
	for _, f := range s.files {
		ch <- f
	}
	close(ch)
	return strata.NewFileStream(ch, nil)
}

func (collectedScanner) CreateFileEntry(string, string) (*strata.SourceFile, error) {
	return nil, errors.New("unexpected direct file")
}

func TestExplicitDirectoryCancellationCompletesAndReleasesLocks(t *testing.T) {
	locker := fs.NewFileLocker()
	files := []*strata.LockedFile{
		testFileWithAccess(t, locker, "one", 1),
		testFileWithAccess(t, locker, "two", 2),
		testFileWithAccess(t, locker, "three", 3),
	}
	root := t.TempDir()
	planner, err := NewPlanner(PlannerConfig{
		Sources: []strata.SourceConfig{{Name: "default", Path: root, Policy: strata.SourcePolicy{Compressed: false}}},
		Buffer:  1,
	}, collectedScanner{files: files})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream, err := planner.Discover(ctx, &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{root}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- stream.Wait() }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Wait blocked after cancellation")
	}
	for f := range stream.Files {
		f.Release()
	}
	for _, name := range []string{"one", "two", "three"} {
		if locker.IsLocked(name) {
			t.Fatalf("lock leaked: %s", name)
		}
	}
}

func (s collectedScanner) ValidatePaths([]string) error { return nil }
