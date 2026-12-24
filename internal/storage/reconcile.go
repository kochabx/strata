package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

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
			budget.mu.Lock()
			result.TempPeakBytes = budget.peak
			budget.mu.Unlock()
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

	walkCtx, cancelWalk := context.WithCancel(ctx)
	defer cancelWalk()
	var dbErr, invErr error
	var walkWG sync.WaitGroup
	walkWG.Go(func() {
		dbErr = repo.WalkObjectKeys(walkCtx, prefix, func(key string) error {
			if err := walkCtx.Err(); err != nil {
				return err
			}
			if strings.HasPrefix(key, prefix) {
				return database.add(key)
			}
			return nil
		})
		if dbErr != nil {
			cancelWalk()
		}
	})
	walkWG.Go(func() {
		invErr = inventory.WalkObjects(walkCtx, prefix, func(key string) error {
			if err := walkCtx.Err(); err != nil {
				return err
			}
			return objects.add(key)
		})
		if invErr != nil {
			cancelWalk()
		}
	})
	walkWG.Wait()

	report := &ReconcileReport{
		Prefix:                     prefix,
		SampleLimit:                100,
		MissingObjects:             []string{},
		UnreferencedManagedObjects: []string{},
	}
	if invErr != nil && (dbErr == nil || (errors.Is(dbErr, context.Canceled) && ctx.Err() == nil)) {
		return report, fmt.Errorf("read object inventory (report incomplete): %w", invErr)
	}
	if dbErr != nil {
		return nil, fmt.Errorf("read archive inventory: %w", dbErr)
	}
	if invErr != nil {
		return report, fmt.Errorf("read object inventory (report incomplete): %w", invErr)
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

	const lookupConcurrency = 8
	type lookupTask struct {
		key     string
		managed bool
		err     error
		done    chan struct{}
	}
	lookupCh := make(chan *lookupTask, lookupConcurrency*2)
	poolCtx, cancelPool := context.WithCancel(ctx)
	var poolWG sync.WaitGroup
	for range lookupConcurrency {
		poolWG.Go(func() {
			for task := range lookupCh {
				task.managed, task.err = inventory.IsManaged(poolCtx, task.key)
				close(task.done)
			}
		})
	}
	defer func() {
		cancelPool()
		close(lookupCh)
		poolWG.Wait()
	}()

	left, le := db.next()
	right, re := stored.next()
	event := func(kind, key string) error {
		if emit == nil {
			return nil
		}
		return emit(ReconcileEvent{Kind: kind, Key: key})
	}
	pending := make([]*lookupTask, 0, lookupConcurrency)
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		for _, task := range pending {
			<-task.done
			report.StoredObjects++
			if task.err != nil {
				return task.err
			}
			if !task.managed {
				report.UnmanagedObjects++
				continue
			}
			report.UnreferencedManagedCount++
			if len(report.UnreferencedManagedObjects) < report.SampleLimit {
				report.UnreferencedManagedObjects = append(report.UnreferencedManagedObjects, task.key)
			}
			if err := event("unreferenced-managed", task.key); err != nil {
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
			task := &lookupTask{key: right, done: make(chan struct{})}
			select {
			case lookupCh <- task:
			case <-ctx.Done():
				return report, ctx.Err()
			}
			pending = append(pending, task)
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
