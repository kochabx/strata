package ingest

import (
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
