package app

import (
	"context"
	"fmt"

	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type auditRuntime struct {
	store ingest.AuditStore
}

func newAuditRuntime(store ingest.AuditStore) *auditRuntime { return &auditRuntime{store: store} }

func WithAuditRepository(ctx context.Context, path string, run func(ingest.AuditStore) error) error {
	if err := requireArchive(ctx, path); err != nil {
		return err
	}
	runtime, cleanup, err := initializeAuditRuntime(ctx, path)
	if err != nil {
		return err
	}
	defer cleanup()
	return run(runtime.store)
}

// RetryableReclaims returns reclaim records this machine may retry: the record
// named by id (which must belong to this machine), or up to limit due records.
func RetryableReclaims(ctx context.Context, path, id string, limit int) ([]strata.ReclaimRecord, error) {
	host, err := fs.MachineID()
	if err != nil {
		return nil, err
	}
	var rows []strata.ReclaimRecord
	err = WithAuditRepository(ctx, path, func(store ingest.AuditStore) error {
		if id == "" {
			var err error
			rows, err = store.ListReclaim(ctx, host, true, limit)
			return err
		}
		record, err := store.LoadReclaim(ctx, id)
		if err != nil {
			return err
		}
		if record.MachineID != host {
			return fmt.Errorf("reclaim must run on original machine %s", record.MachineID)
		}
		rows = []strata.ReclaimRecord{*record}
		return nil
	})
	return rows, err
}
