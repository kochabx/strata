package storage

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

type reconcileRepository struct {
	files []*strata.File
	err   error
}

func (r reconcileRepository) Walk(_ context.Context, _ strata.Filter, visit func(*strata.File) error) error {
	if r.err != nil {
		return r.err
	}
	for _, e := range r.files {
		if err := visit(e); err != nil {
			return err
		}
	}
	return nil
}

type reconcileInventory struct {
	keys     []string
	managed  map[string]bool
	err      error
	tagReads atomic.Int64
}

func (i *reconcileInventory) WalkObjects(_ context.Context, _ string, visit func(string) error) error {
	for _, key := range i.keys {
		if err := visit(key); err != nil {
			return err
		}
	}
	return i.err
}

func (i *reconcileInventory) IsManaged(_ context.Context, key string) (bool, error) {
	i.tagReads.Add(1)
	return i.managed[key], nil
}

func TestReconcileIncludesUntaggedArchivesButOnlyReportsManagedCandidates(t *testing.T) {
	repo := reconcileRepository{
		files: []*strata.File{
			{Object: strata.ArchivedObject{Key: "logs/existing"}},
			{Object: strata.ArchivedObject{Key: "logs/existing"}},
			{Object: strata.ArchivedObject{Key: "logs/missing"}},
			{Object: strata.ArchivedObject{Key: "outside"}},
		},
	}
	inventory := &reconcileInventory{
		keys:    []string{"logs/existing", "logs/orphan", "logs/other"},
		managed: map[string]bool{"logs/orphan": true},
	}
	report, err := Reconcile(context.Background(), repo, inventory, "logs/")
	if err != nil {
		t.Fatal(err)
	}
	if !report.Complete || report.DatabaseObjects != 2 || report.Matched != 1 || report.UnmanagedObjects != 1 || len(report.MissingObjects) != 1 || report.MissingObjects[0] != "logs/missing" || len(report.UnreferencedManagedObjects) != 1 || inventory.tagReads.Load() != 2 {
		t.Fatalf("report: %+v", report)
	}
}

func TestReconcileDoesNotInferMissingObjectsFromPartialListing(t *testing.T) {
	cause := errors.New("listing denied")
	repo := reconcileRepository{files: []*strata.File{{Object: strata.ArchivedObject{Key: "a"}}}}
	report, err := Reconcile(context.Background(), repo, &reconcileInventory{err: cause}, "")
	if !errors.Is(err, cause) || report.Complete || len(report.MissingObjects) != 0 {
		t.Fatalf("partial report: %+v %v", report, err)
	}
	if report, err := Reconcile(context.Background(), reconcileRepository{err: cause}, &reconcileInventory{}, ""); report != nil || !errors.Is(err, cause) {
		t.Fatal("DB failure ignored")
	}
}

func (r reconcileRepository) WalkObjectKeys(_ context.Context, _ string, visit func(string) error) error {
	if r.err != nil {
		return r.err
	}
	for _, e := range r.files {
		if e == nil {
			return errors.New("nil record")
		}
		if err := visit(e.Object.Key); err != nil {
			return err
		}
	}
	return nil
}

func TestReconcileExternalSortBoundsSamplesAndPreservesKeys(t *testing.T) {
	repo := reconcileRepository{}
	inventory := &reconcileInventory{managed: map[string]bool{}}
	for i := range 50000 {
		key := fmt.Sprintf("files/%05d\nfile", 50000-i)
		repo.files = append(repo.files, &strata.File{Object: strata.ArchivedObject{Key: key}})
		if i%2 == 0 {
			inventory.keys = append(inventory.keys, key)
		}
	}
	events := 0
	report, err := ReconcileStream(context.Background(), repo, inventory, "", func(event ReconcileEvent) error {
		events++
		return nil
	})
	if err != nil || !report.Complete || report.MissingCount != 25000 || report.Matched != 25000 || len(report.MissingObjects) != 100 || events != 25000 {
		t.Fatalf("report=%+v events=%d err=%v", report, events, err)
	}
}
