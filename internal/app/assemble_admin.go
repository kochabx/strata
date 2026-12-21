package app

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kochabx/strata/internal/config"
)

func initializeCheckDatabase(ctx context.Context, configPath string) (*pgxpool.Pool, func(), error) {
	databaseSettings, err := config.LoadDatabase(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	client, cleanup, err := provideDatabase(databaseSettings.Database)
	if err != nil {
		return nil, nil, err
	}
	return client.Pool(), cleanup, nil
}

func initializeMigrateRuntime(ctx context.Context, configPath string) (*MigrateRuntime, func(), error) {
	pool, cleanup, err := initializeCheckDatabase(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	return newMigrateRuntime(provideMigrator(pool)), cleanup, nil
}

func initializeAuditRuntime(ctx context.Context, configPath string) (*auditRuntime, func(), error) {
	pool, cleanup, err := initializeCheckDatabase(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	return newAuditRuntime(provideArchiveRepository(pool)), cleanup, nil
}

func initializeStorageAdmin(ctx context.Context, configPath string) (StorageAdmin, error) {
	settings, err := config.LoadStorage(ctx, configPath)
	if err != nil {
		return nil, err
	}
	return provideS3Admin(ctx, settings.Storage.S3)
}

func initializeReconcileRuntime(ctx context.Context, configPath string) (*reconcileRuntime, func(), error) {
	settings, err := config.LoadDatabaseStorage(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	client, cleanup, err := provideDatabase(settings.Database)
	if err != nil {
		return nil, nil, err
	}
	repository := provideArchiveRepository(client.Pool())
	admin, err := provideS3Admin(ctx, settings.Storage.S3)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return newReconcileRuntime(repository, admin), cleanup, nil
}

func initializeThawRuntime(ctx context.Context, configPath string) (*thawRuntime, func(), error) {
	settings, err := config.LoadThaw(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	backend, cleanup, err := openArchiveBackend(ctx, settings.Database, settings.Storage)
	if err != nil {
		return nil, nil, err
	}
	return newThawRuntime(settings, backend.repository, backend.store), cleanup, nil
}

func initializeVerifyRuntime(ctx context.Context, configPath string) (*verifyRuntime, func(), error) {
	settings, err := config.LoadDatabaseStorage(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	backend, cleanup, err := openArchiveBackend(ctx, settings.Database, settings.Storage)
	if err != nil {
		return nil, nil, err
	}
	return newVerifyRuntime(backend.repository, backend.repository, backend.store), cleanup, nil
}
