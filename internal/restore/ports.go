package restore

import (
	"context"
	"io"
	"os"

	"github.com/kochabx/strata/internal/strata"
)

// ArchiveHistoryReader visits committed records grouped by source and name,
// ordered by birth time and ID within each group across producer machines.
// Implementations release database resources before invoking the callback.
type ArchiveHistoryReader interface {
	Walk(context.Context, strata.Filter, func(*strata.File) error) error
}

// ArchiveRestoreReader returns selected latest versions directly from storage.
type ArchiveRestoreReader interface {
	ArchiveHistoryReader
	WalkLatest(context.Context, strata.Filter, func(*strata.File) error) error
}

type ArchiveInventoryReader interface {
	WalkObjectKeys(context.Context, string, func(string) error) error
}

type ObjectReader interface {
	Get(context.Context, string, io.Writer) error
}

// ObjectStore is the composition-root view; use cases request narrower ports.
type ObjectStore interface {
	Exists(ctx context.Context, key string) (bool, error)
	Put(ctx context.Context, key string, reader io.Reader, metadata strata.ObjectMetadata) error
	Get(ctx context.Context, key string, writer io.Writer) error
}

// DiskSpace reads available bytes on an already-open output file's filesystem.
type DiskSpace func(*os.File) (uint64, error)
