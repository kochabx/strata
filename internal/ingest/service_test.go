package ingest

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type testObjectStore interface {
	ObjectLookup
	ObjectUploader
}

func newTestArchiveService(t *testing.T, cfg Config, repo ArchiveWriter, storage testObjectStore) (*Service, error) {
	t.Helper()
	locker := fs.NewFileLocker()
	scannerCfg := fs.ScannerConfig{IgnoreExtensions: []string{".zst"}, ChannelBuffer: cfg.FileBuffer}
	if len(cfg.Sources) == 0 {
		cfg.Sources = []strata.SourceConfig{
			{
				Name:   "default",
				Path:   os.TempDir(),
				Policy: strata.SourcePolicy{Compressed: false},
			},
		}
	}
	return NewService(
		cfg, repo, storage,
		fs.NewScanner(scannerCfg, locker),
		fs.NewProcessor(locker),
		NewPusher(storage, nil, nil),
	)
}

func TestScheduledRunYieldsWhenDiskPressureWaitingUnderActiveLock(t *testing.T) {
	s, err := newTestArchiveService(t, Config{}, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Simulate a DiskPressure caller that incremented diskPressureWaiting after
	// Scheduled passed the pre-lock check.
	s.diskPressureWaiting.Store(1)
	_, err = s.Run(t.Context(), &Command{Trigger: strata.TriggerScheduled, Policy: strata.ScheduledPolicy()})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(Scheduled) with diskPressureWaiting=1 err = %v, want context.Canceled", err)
	}
}
