package ingest

import (
	"context"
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

// CommittedFingerprintLookup checks a batch of fingerprints in one DB round-trip
// to skip already-committed files without per-file Reserve/Exists calls.
type CommittedFingerprintLookup interface {
	FindCommittedFingerprints(ctx context.Context, machineID string, fingerprints []string) (map[string]string, error)
}

// ObjectRemover is an optional capability for cleaning up orphan objects when
// an upload succeeds locally or remotely but cannot be committed.
type ObjectRemover interface {
	Delete(context.Context, string) error
}

type JobAuditStore interface {
	SaveJob(context.Context, strata.JobRecord) error
	LoadJob(context.Context, string) (*strata.JobRecord, error)
	ListJobs(context.Context, string, int) ([]strata.JobRecord, error)
	PruneAudit(context.Context, time.Time) error
}

type ReclaimAuditStore interface {
	CreateReclaim(context.Context, *strata.ReclaimRecord) error
	FinishReclaim(context.Context, *strata.ReclaimRecord) error
	ListReclaim(context.Context, string, bool, int) ([]strata.ReclaimRecord, error)
	LoadReclaim(context.Context, string) (*strata.ReclaimRecord, error)
	ClaimReclaim(context.Context, string, string) (*strata.ReclaimRecord, error)
}

type ReclaimLeaseRenewer interface {
	RenewReclaim(context.Context, string, string) error
}

type AuditStore interface {
	JobAuditStore
	ReclaimAuditStore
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
