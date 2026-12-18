package app

import (
	"context"

	"github.com/kochabx/kit/app"
	kitdb "github.com/kochabx/kit/x/store/gorm"
	"github.com/kochabx/strata/internal/cluster"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/storage/postgres"
	"github.com/kochabx/strata/internal/storage/s3"
	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/api"
	"gorm.io/gorm"
)

type archiveBackend struct {
	db         *kitdb.Client
	repository *postgres.Repository
	store      *s3.Store
}

func openArchiveBackend(ctx context.Context, db config.Database, storage config.Storage) (archiveBackend, func(), error) {
	client, cleanup, err := provideDatabase(db)
	if err != nil {
		return archiveBackend{}, nil, err
	}
	store, err := provideS3Storage(ctx, storage.S3)
	if err != nil {
		cleanup()
		return archiveBackend{}, nil, err
	}
	return archiveBackend{db: client, repository: postgres.NewRepository(client.DB()), store: store}, cleanup, nil
}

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

func initializeApp(ctx context.Context, path string) (*app.Application, func(), error) {
	cfg, err := config.Load(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	redactor, err := provideRedactor(cfg.Query)
	if err != nil {
		return nil, nil, err
	}
	backend, service, local, agent, cleanup, err := assembleAgent(ctx, cfg.Mode, cfg.Database, cfg.Storage, cfg.Archive, cfg.Sources, cfg.Cluster, queryReadLimit(cfg.Query))
	if err != nil {
		return nil, nil, err
	}
	metrics := provideRuntimeMetrics(cfg.Sources, backend.repository)
	queryCfg := provideQueryConfig(cfg.Query, redactor)
	router := provideStandaloneRouter(queryCfg, cfg.Mode, local, backend.repository, backend.store, service)
	http := api.NewHTTPServer(provideRunHTTPConfig(cfg, backend.db, metrics, router, service), provideFileHandler(router))
	if !cfg.Mode.HasArchive() {
		application, err := newOnlineRunApplication(metrics, agent, http)
		return application, cleanup, err
	}
	tasks, err := newArchiveScheduler(cfg.Archive, cfg.Sources, service)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	application, err := newRunApplication(cfg.Archive, backend.db, metrics, service, tasks, agent, http)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return application, cleanup, nil
}

func initializeAgent(ctx context.Context, path string) (*app.Application, func(), error) {
	cfg, err := config.LoadAgent(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	backend, service, _, agent, cleanup, err := assembleAgent(ctx, cfg.Mode, cfg.Database, cfg.Storage, cfg.Archive, cfg.Sources, cfg.Cluster, agentReadLimit(cfg.Query))
	if err != nil {
		return nil, nil, err
	}
	metrics := provideRuntimeMetrics(cfg.Sources, backend.repository)
	http := api.NewHTTPServer(provideAgentHTTPConfig(cfg, backend.db, metrics, service), nil)
	if !cfg.Mode.HasArchive() {
		application, err := newOnlineRunApplication(metrics, agent, http)
		return application, cleanup, err
	}
	tasks, err := newArchiveScheduler(cfg.Archive, cfg.Sources, service)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	application, err := newAgentApplication(cfg, backend.db, metrics, service, tasks, agent, http)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return application, cleanup, nil
}

func assembleAgent(ctx context.Context, mode strata.Mode, db config.Database, storage config.Storage, archive config.Archive, sources []config.Source, clusterCfg config.Cluster, limit hotReadLimit) (archiveBackend, *ingest.Service, *query.Local, *clusterAgent, func(), error) {
	id, err := provideMachineID()
	if err != nil {
		return archiveBackend{}, nil, nil, nil, nil, err
	}
	var backend archiveBackend
	var service *ingest.Service
	var nodes cluster.NodeStore
	cleanup := func() {}
	if mode.HasArchive() {
		backend, service, cleanup, err = openIngest(ctx, db, storage, archive, sources)
		if err != nil {
			return archiveBackend{}, nil, nil, nil, nil, err
		}
		nodes = backend.repository
	}
	local := provideLocal(mode, id, sources, limit)
	agent, err := provideClusterAgent(mode, clusterCfg, id, local, sources, nodes)
	if err != nil {
		cleanup()
		return archiveBackend{}, nil, nil, nil, nil, err
	}
	return backend, service, local, agent, cleanup, nil
}

func initializeServer(ctx context.Context, path string) (*app.Application, func(), error) {
	cfg, err := config.LoadServer(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	redactor, err := provideRedactor(cfg.Query)
	if err != nil {
		return nil, nil, err
	}
	var backend archiveBackend
	closeBackend := func() {}
	if cfg.Mode.HasArchive() {
		backend, closeBackend, err = openArchiveBackend(ctx, cfg.Database, cfg.Storage)
		if err != nil {
			return nil, nil, err
		}
	}
	q, closeQuery, err := provideServerRouter(provideQueryConfig(cfg.Query, redactor), cfg.Mode, cfg.Cluster, backend.repository, backend.store)
	if err != nil {
		closeBackend()
		return nil, nil, err
	}
	cleanup := func() {
		closeQuery()
		closeBackend()
	}
	metrics := provideRuntimeMetrics(nil, backend.repository)
	http := api.NewHTTPServer(provideServerHTTPConfig(cfg, backend.db, metrics, q), provideFileHandler(q.router))
	var application *app.Application
	if cfg.Mode.HasArchive() {
		application, err = newServerApplication(backend.db, q, metrics, http)
	} else {
		application, err = newOnlineServerApplication(metrics, q, http)
	}
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return application, cleanup, nil
}

func openReadRouter(ctx context.Context, mode strata.Mode, cfg config.Query, clusterCfg config.Cluster, sources []config.Source, db config.Database, storage config.Storage) (*query.Router, func(), error) {
	redactor, err := provideRedactor(cfg)
	if err != nil {
		return nil, nil, err
	}
	var backend archiveBackend
	closeBackend := func() {}
	if mode.HasArchive() {
		backend, closeBackend, err = openArchiveBackend(ctx, db, storage)
		if err != nil {
			return nil, nil, err
		}
	}
	router, closeRouter, err := provideCLIRouter(provideQueryConfig(cfg, redactor), mode, clusterCfg, sources, queryReadLimit(cfg), backend.repository, backend.store)
	if err != nil {
		closeBackend()
		return nil, nil, err
	}
	return router, func() {
		closeRouter()
		closeBackend()
	}, nil
}

func initializeReadRuntime(ctx context.Context, path string) (*ReadRuntime, func(), error) {
	cfg, err := config.LoadQuery(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	router, cleanup, err := openReadRouter(ctx, cfg.Mode, cfg.Query, cfg.Cluster, cfg.Sources, cfg.Database, cfg.Storage)
	if err != nil {
		return nil, nil, err
	}
	return &ReadRuntime{Reader: router}, cleanup, nil
}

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
	return db, func() {
		cleanup()
	}, nil
}

func initializeMigrateRuntime(ctx context.Context, configPath string) (*MigrateRuntime, func(), error) {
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
	migrator := provideMigrator(db)
	migrateRuntime := newMigrateRuntime(migrator)
	return migrateRuntime, func() {
		cleanup()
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

func initializeMCPRuntime(ctx context.Context, path string) (*query.Router, func(), error) {
	cfg, err := config.LoadQuery(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	router, cleanup, err := openReadRouter(ctx, cfg.Mode, cfg.Query, cfg.Cluster, cfg.Sources, cfg.Database, cfg.Storage)
	if err != nil {
		return nil, nil, err
	}
	return router, cleanup, nil
}

func initializeAuditRuntime(ctx context.Context, configPath string) (*auditRuntime, func(), error) {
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
	repository := provideArchiveRepository(db)
	appAuditRuntime := newAuditRuntime(repository)
	return appAuditRuntime, func() {
		cleanup()
	}, nil
}

func initializeStorageAdmin(ctx context.Context, configPath string) (StorageAdmin, error) {
	storageSettings, err := config.LoadStorage(ctx, configPath)
	if err != nil {
		return nil, err
	}
	storage := storageSettings.Storage
	s3 := storage.S3
	admin, err := provideS3Admin(ctx, s3)
	if err != nil {
		return nil, err
	}
	return admin, nil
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
	return appReconcileRuntime, func() {
		cleanup()
	}, nil
}

func initializeThawRuntime(ctx context.Context, configPath string) (*thawRuntime, func(), error) {
	thawSettings, err := config.LoadThaw(ctx, configPath)
	if err != nil {
		return nil, nil, err
	}
	database := thawSettings.Database
	client, cleanup, err := provideDatabase(database)
	if err != nil {
		return nil, nil, err
	}
	db := provideGormDB(client)
	repository := provideArchiveRepository(db)
	storage := thawSettings.Storage
	s3 := storage.S3
	store, err := provideS3Storage(ctx, s3)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	appThawRuntime := newThawRuntime(thawSettings, repository, store)
	return appThawRuntime, func() {
		cleanup()
	}, nil
}

func initializeVerifyRuntime(ctx context.Context, configPath string) (*verifyRuntime, func(), error) {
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
	store, err := provideS3Storage(ctx, s3)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	appVerifyRuntime := newVerifyRuntime(repository, repository, store)
	return appVerifyRuntime, func() {
		cleanup()
	}, nil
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
