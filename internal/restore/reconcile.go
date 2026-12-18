package restore

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/kochabx/strata/internal/pipeline"
)

type ObjectInventory interface {
	// Implementations must support concurrent IsManaged calls.
	WalkObjects(context.Context, string, func(string) error) error
	IsManaged(context.Context, string) (bool, error)
}

type ReconcileReport struct {
	TempPeakBytes              int64    `json:"tempPeakBytes"`
	Complete                   bool     `json:"complete"`
	Prefix                     string   `json:"prefix"`
	DatabaseObjects            int      `json:"databaseObjects"`
	StoredObjects              int      `json:"storedObjects"`
	Matched                    int      `json:"matched"`
	UnmanagedObjects           int      `json:"unmanagedObjects"`
	MissingCount               int      `json:"missingCount"`
	UnreferencedManagedCount   int      `json:"unreferencedManagedCount"`
	SampleLimit                int      `json:"sampleLimit"`
	MissingObjects             []string `json:"missingObjects"`
	UnreferencedManagedObjects []string `json:"unreferencedManagedObjects"`
}

type ReconcileEvent struct {
	Kind string `json:"kind"`
	Key  string `json:"key"`
}

// Reconcile retains at most 100 examples per kind. Full differences are available
// through ReconcileStream; no operation deletes data or infers corruption.
func Reconcile(
	ctx context.Context,
	repo ArchiveInventoryReader,
	inventory ObjectInventory,
	prefix string,
) (*ReconcileReport, error) {
	return ReconcileStream(ctx, repo, inventory, prefix, nil)
}

func ReconcileStream(
	ctx context.Context,
	repo ArchiveInventoryReader,
	inventory ObjectInventory,
	prefix string,
	emit func(ReconcileEvent) error,
	options ...ReconcileOptions,
) (result *ReconcileReport, resultErr error) {
	opts := ReconcileOptions{MaxTempBytes: DefaultReconcileOptions().MaxTempBytes}
	if len(options) > 1 {
		return nil, fmt.Errorf("expected at most one reconcile options value")
	}
	if len(options) == 1 {
		opts = options[0]
	}
	if opts.MinFreeBytes > 0 && opts.DiskSpace == nil {
		return nil, fmt.Errorf("reconcile disk space reader is required")
	}
	if opts.MinFreeBytes < 0 || opts.MaxTempBytes < 0 {
		return nil, fmt.Errorf("reconcile space limits cannot be negative")
	}
	budget := &inventoryBudget{options: opts}
	defer func() {
		if result != nil {
			result.TempPeakBytes = budget.peak
		}
	}()
	dir, err := os.MkdirTemp(opts.TempDir, "strata-inventory-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	dbDir, objectDir := filepath.Join(dir, "db"), filepath.Join(dir, "objects")
	if err := os.Mkdir(dbDir, 0700); err != nil {
		return nil, err
	}
	if err := os.Mkdir(objectDir, 0700); err != nil {
		return nil, err
	}
	database, objects := newInventorySorter(dbDir), newInventorySorter(objectDir)
	database.budget, objects.budget = budget, budget
	if err := repo.WalkObjectKeys(ctx, prefix, func(key string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if strings.HasPrefix(key, prefix) {
			return database.add(key)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read archive inventory: %w", err)
	}
	report := &ReconcileReport{
		Prefix:                     prefix,
		SampleLimit:                100,
		MissingObjects:             []string{},
		UnreferencedManagedObjects: []string{},
	}
	if err := inventory.WalkObjects(ctx, prefix, func(key string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return objects.add(key)
	}); err != nil {
		return report, fmt.Errorf("read object inventory (report incomplete): %w", err)
	}
	db, err := database.finish(ctx)
	if err != nil {
		return report, err
	}
	defer db.file.Close()
	stored, err := objects.finish(ctx)
	if err != nil {
		return report, err
	}
	defer stored.file.Close()
	left, le := db.next()
	right, re := stored.next()
	event := func(kind, key string) error {
		if emit == nil {
			return nil
		}
		return emit(ReconcileEvent{Kind: kind, Key: key})
	}
	const lookupConcurrency = 8
	pending := make([]string, 0, lookupConcurrency)
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		type lookup struct {
			managed bool
			err     error
		}
		results := make([]lookup, len(pending))
		tasks := pipeline.NewTaskGroup()
		taskCtx, cancel := tasks.Context(ctx)
		defer cancel()
		for i, key := range pending {
			done, _ := tasks.Start()
			go func() {
				defer done()
				results[i].managed, results[i].err = inventory.IsManaged(taskCtx, key)
			}()
		}
		tasks.Drain()
		for i, key := range pending {
			result := results[i]
			report.StoredObjects++
			if result.err != nil {
				return result.err
			}
			if !result.managed {
				report.UnmanagedObjects++
				continue
			}
			report.UnreferencedManagedCount++
			if len(report.UnreferencedManagedObjects) < report.SampleLimit {
				report.UnreferencedManagedObjects = append(report.UnreferencedManagedObjects, key)
			}
			if err := event("unreferenced-managed", key); err != nil {
				return err
			}
		}
		pending = pending[:0]
		return nil
	}
	for le != io.EOF || re != io.EOF {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if le != nil && le != io.EOF {
			return report, le
		}
		if re != nil && re != io.EOF {
			return report, re
		}
		switch {
		case le == nil && re == nil && left == right:
			if err := flush(); err != nil {
				return report, err
			}
			report.DatabaseObjects++
			report.StoredObjects++
			report.Matched++
			left, le = db.next()
			right, re = stored.next()
		case le == nil && (re == io.EOF || left < right):
			if err := flush(); err != nil {
				return report, err
			}
			report.DatabaseObjects++
			report.MissingCount++
			if len(report.MissingObjects) < report.SampleLimit {
				report.MissingObjects = append(report.MissingObjects, left)
			}
			if err := event("missing", left); err != nil {
				return report, err
			}
			left, le = db.next()

		default:
			pending = append(pending, right)
			if len(pending) == cap(pending) {
				if err := flush(); err != nil {
					return report, err
				}
			}
			right, re = stored.next()
		}
	}
	if err := flush(); err != nil {
		return report, err
	}
	report.Complete = true
	return report, nil
}
