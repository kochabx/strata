package query

import (
	"context"
	"io"

	"github.com/kochabx/strata/internal/strata"
)

// ArchiveReader reads committed archive metadata.
type ArchiveReader interface {
	LatestSizes(context.Context, []strata.FileKey) (map[strata.FileKey]int64, error)
	Query(context.Context, strata.Filter, strata.PageRequest) (strata.Page, error)
	FindByID(context.Context, int64) (*strata.File, error)
}

// ObjectStreamReader opens an object for incremental reads; closing the stream
// stops the download.
type ObjectStreamReader interface {
	Open(ctx context.Context, key string) (io.ReadCloser, error)
}

// ObjectOpener gives random access to a stored object by ranged reads.
type ObjectOpener interface {
	ReaderAt(ctx context.Context, key string, size int64) io.ReaderAt
}

// Nodes routes hot reads: the cluster client fans out to agents, and
// LocalNodes serves this process in standalone mode.
type Nodes interface {
	Nodes(context.Context) ([]strata.NodeLease, error)
	Files(ctx context.Context, machineID string, req strata.LocalFilesRequest) ([]strata.FileInfo, []strata.NodeWarning, error)
	Scan(ctx context.Context, machineID string, req strata.LocalScanRequest) (strata.ScanResult, error)
	Read(ctx context.Context, machineID string, req strata.LocalReadRequest) (strata.ReadResult, error)
}

// ThawStatusReader reports the cold-storage state of an object.
type ThawStatusReader interface {
	ThawStatus(context.Context, string) (strata.ThawStatus, error)
}

// JobReader returns an archive job's status by ID.
type JobReader interface {
	JobStatus(ctx context.Context, id string) (any, error)
}
