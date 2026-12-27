package ingest

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type protocolRepository struct {
	noopFileRepository
	entry      *strata.ArchiveReservation
	commitErr  error
	reserveErr error
}

func (r *protocolRepository) FindByIdentity(context.Context, strata.ArchiveIdentity) (*strata.ArchiveReservation, error) {
	if r.entry == nil {
		return nil, strata.ErrNotFound
	}
	copy := *r.entry
	return &copy, nil
}

func (r *protocolRepository) Reserve(
	_ context.Context,
	candidate *strata.File,
	expected string,
) (*strata.ArchiveReservation, error) {
	if r.reserveErr != nil {
		return nil, r.reserveErr
	}
	if r.entry != nil && r.entry.State == strata.ArchiveCommitted && (expected == "" || expected != r.entry.Object.Key) {
		copy := *r.entry
		return &copy, nil
	}
	if r.entry == nil || r.entry.State != strata.ArchiveUploaded {
		entry := *candidate
		entry.ID = 1
		copy := strata.ArchiveReservation{File: entry,
			State:      strata.ArchivePending,
			LeaseToken: "lease"}
		r.entry = &copy
	}
	copy := *r.entry
	return &copy, nil
}

func (r *protocolRepository) MarkUploaded(_ context.Context, entry *strata.ArchiveReservation) error {
	copy := *entry
	copy.State = strata.ArchiveUploaded
	r.entry = &copy
	return nil
}

func (r *protocolRepository) Commit(context.Context, int64, string) error {
	if r.commitErr != nil {
		return r.commitErr
	}
	r.entry.State = strata.ArchiveCommitted
	return nil
}

type protocolStore struct {
	noopObjectStore
	objects map[string][]byte
	checks  []string
	uploads int
}

func (s *protocolStore) Exists(_ context.Context, key string) (bool, error) {
	s.checks = append(s.checks, key)
	_, ok := s.objects[key]
	return ok, nil
}

func (s *protocolStore) Put(_ context.Context, key string, reader io.Reader, _ strata.ObjectMetadata) error {
	body, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	s.objects[key] = body
	s.uploads++
	return nil
}

func protocolService(t *testing.T, repo *protocolRepository, store *protocolStore, compress bool) (*Service, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.log")
	locker := fs.NewFileLocker()
	compression := false
	if compress {
		compression = true
	}
	service, err := NewService(Config{
		Sources: []strata.SourceConfig{
			{
				Name:   "default",
				Path:   filepath.Dir(path),
				Policy: strata.SourcePolicy{Compressed: compression, DeleteSource: true},
			},
		},
	}, repo, store, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), NewPusher(store, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(service.Close)
	if err := os.WriteFile(path, []byte("source log\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return service, path
}

func TestArchiveDedupUsesPersistedObjectAfterCompressionChange(t *testing.T) {
	repo := &protocolRepository{
		entry: &strata.ArchiveReservation{
			Object: strata.ArchivedObject{Key: "old.log.zst", Compressed: true},
			State:  strata.ArchiveCommitted,
		},
	}
	store := &protocolStore{objects: map[string][]byte{"old.log.zst": {1}}}
	service, path := protocolService(t, repo, store, false)
	if _, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}); err != nil {
		t.Fatal(err)
	}
	if store.uploads != 0 || len(store.checks) != 1 || store.checks[0] != "old.log.zst" {
		t.Fatalf("uploads=%d checks=%v", store.uploads, store.checks)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("source was not cleaned: %v", err)
	}
}

func TestArchiveRepairsMissingObjectBeforeReclaim(t *testing.T) {
	repo := &protocolRepository{
		entry: &strata.ArchiveReservation{
			Object: strata.ArchivedObject{Key: "expired.log.zst", Compressed: true},
			State:  strata.ArchiveCommitted,
		},
	}
	store := &protocolStore{objects: map[string][]byte{}}
	service, path := protocolService(t, repo, store, false)
	if _, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}); err != nil {
		t.Fatal(err)
	}
	if store.uploads != 1 || repo.entry.State != strata.ArchiveCommitted || repo.entry.Object.Key == "expired.log.zst" || repo.entry.Object.Compressed {
		t.Fatalf("entry=%+v uploads=%d", repo.entry, store.uploads)
	}
	if _, ok := store.objects[repo.entry.Object.Key]; !ok {
		t.Fatal("metadata does not reference uploaded object")
	}
}

func TestArchiveResumesUploadedObjectAfterCommitFailure(t *testing.T) {
	cause := errors.New("database unavailable")
	repo := &protocolRepository{commitErr: cause}
	store := &protocolStore{objects: map[string][]byte{}}
	service, path := protocolService(t, repo, store, true)
	command := &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}
	if _, err := service.Run(context.Background(), command); !errors.Is(err, cause) {
		t.Fatalf("commit failure=%v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("source lost: %v", err)
	}
	if repo.entry.State != strata.ArchiveUploaded {
		t.Fatalf("state=%s", repo.entry.State)
	}
	repo.commitErr = nil
	summary, err := service.Run(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	if store.uploads != 1 {
		t.Fatalf("retry uploaded again: %d", store.uploads)
	}
	job, err := service.Status(context.Background(), summary.ID)
	if err != nil || job.FinishedAt == nil {
		t.Fatalf("terminal job=%+v err=%v", job, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("committed retry kept source: %v", err)
	}
}

func TestArchiveDoesNotCleanSourceWhenReservationFails(t *testing.T) {
	repo := &protocolRepository{reserveErr: strata.ErrArchiveBusy}
	store := &protocolStore{objects: map[string][]byte{}}
	service, path := protocolService(t, repo, store, false)
	if _, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("reservation failure=%v", err)
	}
	if store.uploads != 0 {
		t.Fatal("uploaded without a reservation")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("source lost: %v", err)
	}
}
