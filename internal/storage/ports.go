package storage

import (
	"context"
	"os"

	"github.com/kochabx/strata/internal/strata"
)

// ArchiveHistoryReader visits committed records grouped by source and name,
// ordered by birth time and ID within each group across producer machines.
// Implementations release database resources before invoking the callback.
type ArchiveHistoryReader interface {
	Walk(context.Context, strata.Filter, func(*strata.File) error) error
}

type ArchiveInventoryReader interface {
	WalkObjectKeys(context.Context, string, func(string) error) error
}

// DiskSpace reads available bytes on an already-open output file's filesystem.
type DiskSpace func(*os.File) (uint64, error)

type ObjectInspector interface {
	Inspect(context.Context, string) (strata.ObjectObservation, error)
}

type ObjectObservationWriter interface {
	RecordObjectObservation(context.Context, int64, string, strata.ObjectObservation) (strata.ObjectObservation, error)
}

// ObjectObservationBatchWriter is an optional capability for recording multiple
// object observations in one database round-trip.
type ObjectObservationBatchWriter interface {
	BatchRecordObjectObservations(context.Context, []strata.ObjectObservationUpdate) ([]strata.ObjectObservation, []error)
}

type ObjectInventory interface {
	// Implementations must support concurrent IsManaged calls.
	WalkObjects(context.Context, string, func(string) error) error
	IsManaged(context.Context, string) (bool, error)
}
