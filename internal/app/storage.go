package app

import (
	"context"
	"fmt"

	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/storage/s3"
)

// Storage administration DTOs, re-exported so callers depend on the app port
// rather than on the S3 adapter package.
type (
	StorageStatus = s3.StorageStatus
	LifecyclePlan = s3.LifecyclePlan
	AccessCheck   = s3.AccessCheck
	Upload        = s3.Upload
	UploadFilter  = s3.UploadFilter
	AbortResult   = s3.AbortResult
)

// StorageAdmin is the port for explicit object-storage administration.
type StorageAdmin interface {
	Status(context.Context) (*StorageStatus, error)
	Apply(context.Context, bool) (*LifecyclePlan, error)
	Check(context.Context) ([]AccessCheck, error)
	Uploads(context.Context, UploadFilter) ([]Upload, error)
	AbortUploads(context.Context, []Upload, bool) ([]AbortResult, error)
}

var _ StorageAdmin = (*s3.Admin)(nil)

func NewStorageAdmin(ctx context.Context, configPath string) (StorageAdmin, error) {
	if err := requireArchive(ctx, configPath); err != nil {
		return nil, err
	}
	return initializeStorageAdmin(ctx, configPath)
}

type reconcileRuntime struct {
	repo      restore.ArchiveInventoryReader
	inventory restore.ObjectInventory
}

func newReconcileRuntime(repo restore.ArchiveInventoryReader, inventory restore.ObjectInventory) *reconcileRuntime {
	return &reconcileRuntime{repo: repo, inventory: inventory}
}

// ReconcileStorage compares database references with object storage inventory.
func ReconcileStorage(ctx context.Context, configPath, prefix string) (*restore.ReconcileReport, error) {
	return ReconcileStorageStream(ctx, configPath, prefix, nil)
}

func ReconcileStorageStream(
	ctx context.Context,
	configPath, prefix string,
	emit func(restore.ReconcileEvent) error,
	options ...restore.ReconcileOptions,
) (*restore.ReconcileReport, error) {
	if err := requireArchive(ctx, configPath); err != nil {
		return nil, err
	}
	runtime, cleanup, err := initializeReconcileRuntime(ctx, configPath)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	opts := restore.DefaultReconcileOptions()
	switch len(options) {
	case 0:
	case 1:
		opts = options[0]
	default:
		return nil, fmt.Errorf("expected at most one reconcile options value")
	}
	opts.DiskSpace = fs.AvailableDiskBytes
	return restore.ReconcileStream(ctx, runtime.repo, runtime.inventory, prefix, emit, opts)
}
