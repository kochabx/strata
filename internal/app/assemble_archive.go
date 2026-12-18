package app

import (
	"context"

	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/storage/fs"
)

func openIngest(ctx context.Context, db config.Database, storage config.Storage, archive config.Archive, sources []config.Source) (archiveBackend, *ingest.Service, func(), error) {
	backend, closeBackend, err := openArchiveBackend(ctx, db, storage)
	if err != nil {
		return archiveBackend{}, nil, nil, err
	}
	locker := provideFileLocker()
	service, closeService, err := provideArchiveService(
		provideArchiveConfig(archive, sources), backend.repository, backend.store,
		provideScanner(provideScannerConfig(archive), locker), fs.NewProcessor(locker),
		providePusher(archive, backend.store), fs.GetDiskUsage,
	)
	if err != nil {
		closeBackend()
		return archiveBackend{}, nil, nil, err
	}
	return backend, service, func() {
		closeService()
		closeBackend()
	}, nil
}

func initializePushRuntime(ctx context.Context, path string) (*PushRuntime, func(), error) {
	cfg, err := config.LoadArchive(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	_, service, cleanup, err := openIngest(ctx, cfg.Database, cfg.Storage, cfg.Archive, cfg.Sources)
	if err != nil {
		return nil, nil, err
	}
	return newPushRuntime(service), cleanup, nil
}

func initializePullRuntime(ctx context.Context, path string) (*PullRuntime, func(), error) {
	cfg, err := config.LoadRestore(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	backend, closeBackend, err := openArchiveBackend(ctx, cfg.Database, cfg.Storage)
	if err != nil {
		return nil, nil, err
	}
	service, closeService, err := provideRestoreService(provideRestoreConfig(cfg.Restore), backend.repository, backend.store)
	if err != nil {
		closeBackend()
		return nil, nil, err
	}
	return newPullRuntime(service), func() { closeService(); closeBackend() }, nil
}

// initializePreviewRuntime injects only local adapters; it opens no DB or S3 clients.
func initializePreviewRuntime(ctx context.Context, configPath string) (*previewRuntime, error) {
	previewSettings, err := config.LoadPreview(ctx, configPath)
	if err != nil {
		return nil, err
	}
	v := previewSettings.Sources
	scannerConfig := providePreviewScannerConfig()
	fileLocker := provideFileLocker()
	scanner := provideScanner(scannerConfig, fileLocker)
	processor := fs.NewProcessor(fileLocker)
	appPreviewRuntime := newPreviewRuntime(v, scanner, processor)
	return appPreviewRuntime, nil
}
