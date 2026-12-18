package ingest

import (
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type Config struct {
	ShutdownTimeout time.Duration
	Sources         []strata.SourceConfig
	ProcessWorkers  int
	UploadWorkers   int
	FileBuffer      int
	ProcessBuffer   int
	UploadTimeout   time.Duration
}

func normalizeArchiveConfig(cfg Config) (Config, error) {
	if min(cfg.ProcessWorkers, cfg.UploadWorkers) < 0 ||
		min(cfg.FileBuffer, cfg.ProcessBuffer) < 0 ||
		min(cfg.UploadTimeout, cfg.ShutdownTimeout) < 0 {
		return Config{}, fmt.Errorf("%w: archive execution limits must be non-negative", strata.ErrInvalidInput)
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.ProcessWorkers == 0 {
		cfg.ProcessWorkers = 1
	}
	if cfg.UploadWorkers == 0 {
		cfg.UploadWorkers = 1
	}
	if cfg.FileBuffer == 0 {
		cfg.FileBuffer = ArchiveFileBuffer(cfg.ProcessWorkers)
	}
	if cfg.ProcessBuffer == 0 {
		cfg.ProcessBuffer = 2 * min(cfg.UploadWorkers, 8)
	}
	return cfg, nil
}

// ArchiveFileBuffer sizes the scanner and planner queues from process concurrency.
func ArchiveFileBuffer(workers int) int { return 2 * min(max(workers, 1), 16) }
