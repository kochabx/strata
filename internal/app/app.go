package app

import (
	"context"
	"time"

	kitapp "github.com/kochabx/kit/app"
	"github.com/kochabx/kit/cx"
	"github.com/kochabx/kit/log"
	kitdb "github.com/kochabx/kit/x/store/gorm"
	kitpostgres "github.com/kochabx/kit/x/store/gorm/postgres"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/scheduler"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/storage/postgres"
	"github.com/kochabx/strata/internal/storage/s3"
	"github.com/kochabx/strata/internal/strata"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type MigrateRuntime struct {
	Migrator *postgres.Migrator
}

type PushRuntime struct {
	Service *ingest.Service
}

type PullRuntime struct {
	Service *restore.Service
}

// NewApp assembles an application and returns cleanup for a caller that does not run it.
func NewApp(ctx context.Context, configPath string) (*kitapp.Application, func(), error) {
	return initializeApp(ctx, configPath)
}

func NewMigrateRuntime(ctx context.Context, configPath string) (*MigrateRuntime, func(), error) {
	if err := requireArchive(ctx, configPath); err != nil {
		return nil, nil, err
	}
	return initializeMigrateRuntime(ctx, configPath)
}

func NewPushRuntime(ctx context.Context, configPath string) (*PushRuntime, func(), error) {
	if err := requireArchive(ctx, configPath); err != nil {
		return nil, nil, err
	}
	return initializePushRuntime(ctx, configPath)
}

func NewPullRuntime(ctx context.Context, configPath string) (*PullRuntime, func(), error) {
	if err := requireArchive(ctx, configPath); err != nil {
		return nil, nil, err
	}
	return initializePullRuntime(ctx, configPath)
}

// RunApp runs `strata run`: agent and server roles in one process.
func RunApp(ctx context.Context, configPath string) error {
	source, cleanup, err := NewApp(ctx, configPath)
	if err != nil {
		return err
	}
	return runApplication(ctx, source, cleanup)
}

// RunAgent runs `strata agent`: archiving, schedules, monitoring and, with
// cluster.enabled, the internal hot-read RPC and lease heartbeat.
func RunAgent(ctx context.Context, configPath string) error {
	application, cleanup, err := initializeAgent(ctx, configPath)
	if err != nil {
		return err
	}
	return runApplication(ctx, application, cleanup)
}

// RunServer runs `strata server`: the stateless read API and MCP endpoint.
func RunServer(ctx context.Context, configPath string) error {
	application, cleanup, err := initializeServer(ctx, configPath)
	if err != nil {
		return err
	}
	return runApplication(ctx, application, cleanup)
}

// runApplication leaves successful shutdown to the container. On failed
// startup, cleanup also releases providers the container never reached.
func runApplication(ctx context.Context, application *kitapp.Application, cleanup func()) error {
	err := application.Run(ctx)
	switch application.Container().State() {
	case cx.StateFailed, cx.StateNew:
		cleanup()
	}
	return err
}

// shutdownBudget keeps the archive drain budget from being truncated by the
// framework's default 10s per-component stop limit.
func shutdownBudget(archiveStop time.Duration) (componentStop, shutdown time.Duration) {
	componentStop = max(10*time.Second, archiveStop)
	return componentStop, componentStop + 10*time.Second
}

func newMigrateRuntime(migrate *postgres.Migrator) *MigrateRuntime {
	return &MigrateRuntime{Migrator: migrate}
}

func newPushRuntime(push *ingest.Service) *PushRuntime {
	return &PushRuntime{Service: push}
}

func newPullRuntime(pull *restore.Service) *PullRuntime {
	return &PullRuntime{Service: pull}
}

func provideArchiveService(
	cfg ingest.Config,
	repo *postgres.Repository,
	storage ingest.ObjectStore,
	scanner ingest.FileScanner,
	processor ingest.FileProcessor,
	pusher ingest.FilePusher,
	diskUsage strata.DiskUsageReader,
) (*ingest.Service, func(), error) {
	machine, err := fs.MachineID()
	if err != nil {
		return nil, nil, err
	}
	service, err := ingest.NewService(cfg, repo, storage, scanner, processor, pusher,
		ingest.WithAudit(repo, machine),
		ingest.WithDiskUsage(diskUsage),
	)
	if err != nil {
		return nil, nil, err
	}
	return service, service.Close, nil
}

func provideDatabase(cfg config.Database) (*kitdb.Client, func(), error) {
	databaseConfig := kitpostgres.Config{
		Host:          cfg.Host,
		Port:          cfg.Port,
		Username:      cfg.User,
		Password:      cfg.Password,
		Database:      cfg.Name,
		SSLMode:       cfg.SSLMode,
		RuntimeParams: map[string]string{"timezone": cfg.TimeZone},
	}
	client, err := kitpostgres.New(databaseConfig,
		kitdb.WithLogger(log.Default().Slog()),
		kitdb.WithGormConfig(func(c *gorm.Config) {
			c.Logger = c.Logger.LogMode(databaseLogLevel(cfg.LogLevel))
		}),
	)
	if err != nil {
		return nil, nil, err
	}
	return client, func() {
		if err := client.Close(); err != nil {
			log.Error("close database", "error", err)
		}
	}, nil
}

func databaseLogLevel(level string) logger.LogLevel {
	switch level {
	case "error":
		return logger.Error
	case "warn":
		return logger.Warn
	case "info":
		return logger.Info
	default:
		return logger.Silent
	}
}

func provideArchiveRepository(db *gorm.DB) *postgres.Repository {
	return postgres.NewRepository(db)
}

func provideRestoreService(
	cfg restore.Config,
	repo restore.ArchiveRestoreReader,
	storage ingest.ObjectStore,
) (*restore.Service, func(), error) {
	service, err := restore.NewService(cfg, repo, storage)
	if err != nil {
		return nil, nil, err
	}
	return service, service.Close, nil
}

func provideS3Storage(ctx context.Context, cfg config.S3) (*s3.Store, error) {
	return s3.New(ctx, provideS3Config(cfg))
}

func provideS3Admin(ctx context.Context, cfg config.S3) (*s3.Admin, error) {
	return s3.NewAdmin(ctx, provideS3Config(cfg))
}

func provideS3Config(cfg config.S3) s3.Config {
	return s3.Config{
		Region:          cfg.Region,
		Bucket:          cfg.Bucket,
		Endpoint:        cfg.Endpoint,
		AccessKey:       cfg.AccessKey,
		SecretKey:       cfg.SecretKey,
		PathStyle:       cfg.PathStyle,
		WaitAfterUpload: cfg.WaitAfterUpload,
		KMSKeyID:        cfg.KMSKeyID,
		StorageClass:    cfg.StorageClass,
		ExpirationDays:  cfg.Lifecycle.ExpirationDays,
	}
}

func provideArchiveConfig(cfg config.Archive, sources []config.Source) ingest.Config {
	return ingest.Config{

		ShutdownTimeout: cfg.ShutdownTimeout,
		Sources:         archiveSources(sources),
		ProcessWorkers:  cfg.Workers.Process,
		UploadWorkers:   cfg.Workers.Upload,

		UploadTimeout: cfg.Timeout,
	}
}

func provideScannerConfig(cfg config.Archive) fs.ScannerConfig {
	return fs.ScannerConfig{ChannelBuffer: ingest.ArchiveFileBuffer(cfg.Workers.Process)}
}

func provideFileLocker() *fs.FileLocker { return fs.NewFileLocker() }

func provideScanner(cfg fs.ScannerConfig, locker *fs.FileLocker) *fs.Scanner {
	return fs.NewScanner(cfg, locker)
}

func providePusher(cfg config.Archive, storage ingest.ObjectStore) *fs.Pusher {
	return fs.NewPusher(
		storage,
		fs.NewByteLimiter(cfg.Limits.ReadBytesPerSecond.Int64()),
		fs.NewByteLimiter(cfg.Limits.UploadBytesPerSecond.Int64()),
	)
}

func provideRestoreConfig(cfg config.Restore) restore.Config {
	return restore.Config{
		DiskSpace:    fs.AvailableDiskBytes,
		Mode:         restore.Mode(cfg.Mode),
		Durable:      cfg.Durable,
		Decompress:   cfg.DecompressEnabled(),
		MinFreeBytes: cfg.MinFreeBytes.Int64(),
		MaxTempBytes: cfg.MaxTempBytes.Int64(),
		Existing:     cfg.Existing,
		Workers:      cfg.Workers,
		Timeout:      cfg.Timeout,
		Output:       cfg.Output,
	}
}

func newArchiveScheduler(archive config.Archive, sources []config.Source, service *ingest.Service) (*scheduler.Scheduler, error) {
	schedule := archive.Schedule
	disk, err := scheduler.NewDiskTask(service, scheduler.DiskConfig{
		Schedule:  schedulerTask(schedule.Disk.TaskSchedule),
		Sources:   archiveSources(sources),
		Threshold: schedule.Disk.Threshold,
		DiskUsage: fs.GetDiskUsage,
	})
	if err != nil {
		return nil, err
	}
	push := scheduler.NewPushTask(service, scheduler.PushConfig{Schedule: schedulerTask(schedule.Push)})
	return scheduler.New(scheduler.Config{Tasks: []scheduler.Task{push, disk}}), nil
}

func schedulerTask(cfg config.TaskSchedule) scheduler.TaskSchedule {
	return scheduler.TaskSchedule{Enabled: cfg.Enabled, Interval: cfg.Interval}
}

func provideGormDB(client *kitdb.Client) *gorm.DB {
	return client.DB()
}

func provideMigrator(db *gorm.DB) *postgres.Migrator {
	return postgres.NewMigrator(db)
}

type previewRuntime struct {
	config    ingest.Config
	scanner   ingest.FileScanner
	processor ingest.FileProcessor
}

func newPreviewRuntime(
	sources []config.Source,
	scanner ingest.FileScanner,
	processor ingest.FileProcessor,
) *previewRuntime {
	return &previewRuntime{config: ingest.Config{Sources: archiveSources(sources)}, scanner: scanner, processor: processor}
}

func providePreviewScannerConfig() fs.ScannerConfig { return fs.ScannerConfig{} }

// PreviewPush builds only local adapters; it opens no database or S3 clients.
func PreviewPush(
	ctx context.Context,
	configPath string,
	req *ingest.Command,
	emit func(ingest.PreviewEntry) error,
) error {
	runtime, err := initializePreviewRuntime(ctx, configPath)
	if err != nil {
		return err
	}
	return ingest.Preview(ctx, runtime.config, runtime.scanner, runtime.processor, req, emit)
}
