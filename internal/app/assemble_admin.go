package app

import (
	"context"

	"github.com/kochabx/strata/internal/config"
	"gorm.io/gorm"
)

func initializeCheckDatabase(ctx context.Context, configPath string) (*gorm.DB, func(), error) {
	databaseSettings, err := config.LoadDatabase(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	database := databaseSettings.Database
	client, cleanup, err := provideDatabase(database)
	if err != nil {
		return nil, nil, err
	}
	db := provideGormDB(client)
	return db, cleanup, nil
}

func initializeMigrateRuntime(ctx context.Context, configPath string) (*MigrateRuntime, func(), error) {
	db, cleanup, err := initializeCheckDatabase(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	return newMigrateRuntime(provideMigrator(db)), cleanup, nil
}

func initializeAuditRuntime(ctx context.Context, configPath string) (*auditRuntime, func(), error) {
	db, cleanup, err := initializeCheckDatabase(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	return newAuditRuntime(provideArchiveRepository(db)), cleanup, nil
}

func initializeStorageAdmin(ctx context.Context, configPath string) (StorageAdmin, error) {
	settings, err := config.LoadStorage(ctx, configPath)
	if err != nil {
		return nil, err
	}
	return provideS3Admin(ctx, settings.Storage.S3)
}

func initializeReconcileRuntime(ctx context.Context, configPath string) (*reconcileRuntime, func(), error) {
	databaseStorageSettings, err := config.LoadDatabaseStorage(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	database := databaseStorageSettings.Database
	client, cleanup, err := provideDatabase(database)
	if err != nil {
		return nil, nil, err
	}
	db := provideGormDB(client)
	repository := provideArchiveRepository(db)
	storage := databaseStorageSettings.Storage
	s3 := storage.S3
	admin, err := provideS3Admin(ctx, s3)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	appReconcileRuntime := newReconcileRuntime(repository, admin)
	return appReconcileRuntime, cleanup, nil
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
