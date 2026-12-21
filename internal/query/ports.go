package query

import (
	"context"
	"io"

	"github.com/kochabx/strata/internal/strata"
)

// ArchiveReader reads committed archive metadata.
type ArchiveReader interface {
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
	Files(ctx context.Context, machineID string, req strata.LocalFilesRequest) (strata.NodeFileListing, error)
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

// CopyMatcher is an optional ArchiveReader capability that filters out live
// files whose fingerprint already exists as a committed archive.
type CopyMatcher interface {
	MatchingCopies(context.Context, strata.Filter, []strata.ArchiveIdentity) (map[strata.ArchiveIdentity]bool, error)
}

// SnapshotContext is an optional Nodes capability that pins a per-node
// file-listing snapshot across a multi-step query.
type SnapshotContext interface {
	WithNodeSnapshot(context.Context) context.Context
}

// FingerprintProvider is an optional local-store capability that computes a
// file's archive-deduplication fingerprint on demand.
type FingerprintProvider interface {
	SnapshotFingerprint(context.Context, strata.FileInfo) string
}
