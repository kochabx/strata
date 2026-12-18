package ingest

import (
	"context"
	"io"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// ArchiveWriter fences uploads with renewable leases. Only committed records
// may authorize local reclaim. expectedKey permits repairing a missing object
// without replacing a concurrently repaired reference.
type ArchiveWriter interface {
	FindByIdentity(context.Context, strata.ArchiveIdentity) (*strata.ArchiveReservation, error)
	Reserve(context.Context, *strata.File, string) (*strata.ArchiveReservation, error)
	Renew(context.Context, int64, string) error
	MarkUploaded(context.Context, *strata.ArchiveReservation) error
	Commit(context.Context, int64, string) error
	Release(context.Context, int64, string) error
}

type ObjectLookup interface {
	Exists(context.Context, string) (bool, error)
}

// ObjectStore is the composition-root view; use cases request narrower ports.
type ObjectStore interface {
	Exists(ctx context.Context, key string) (bool, error)
	Put(ctx context.Context, key string, reader io.Reader, metadata strata.ObjectMetadata) error
	Get(ctx context.Context, key string, writer io.Writer) error
}

type FileScanner interface {
	ValidatePaths([]string) error
	Discover(context.Context, *strata.DiscoveryFilter) strata.FileStream
}

type FileProcessor interface {
	RemoveSource(context.Context, *strata.PreparedArchive) strata.ReclaimResult
	RemoveExpired(context.Context, *strata.SourceFile, func(), time.Time) strata.ReclaimResult
	Process(context.Context, *strata.ArchivePlan, func()) (*strata.PreparedArchive, error)
}

type FilePusher interface {
	Push(context.Context, *strata.PreparedArchive) (strata.ArchivedObject, error)
}
