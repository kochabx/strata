package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestInventoryBudgetIncludesMergeInputsAndOutputs(t *testing.T) {
	dir := t.TempDir()
	b := &inventoryBudget{options: ReconcileOptions{MaxTempBytes: 20}}
	s := newInventorySorter(dir)
	s.budget = b
	for _, key := range []string{"aaa", "bbb"} {
		if err := s.add(key); err != nil {
			t.Fatal(err)
		}
		if err := s.flush(); err != nil {
			t.Fatal(err)
		}
	}
	if b.used != 14 {
		t.Fatalf("used=%d", b.used)
	}
	if _, err := s.finish(context.Background()); err == nil {
		t.Fatal("merge should exceed budget while inputs still exist")
	}
}

func TestInventoryBudgetReleasesMergedInputs(t *testing.T) {
	s := newInventorySorter(t.TempDir())
	s.budget = &inventoryBudget{options: ReconcileOptions{MaxTempBytes: 100}}
	for _, key := range []string{"aaa", "bbb"} {
		_ = s.add(key)
		if err := s.flush(); err != nil {
			t.Fatal(err)
		}
	}
	keys, err := s.finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer keys.file.Close()
	if s.budget.used != 14 || s.budget.peak != 28 {
		t.Fatalf("budget=%+v", s.budget)
	}
}

func TestInventoryWriterPreservesFreeSpace(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "run"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := &inventoryWriter{file: f, budget: &inventoryBudget{options: ReconcileOptions{DiskSpace: func(*os.File) (uint64, error) { return 0, nil }, MinFreeBytes: 1 << 62}}}
	if _, err := w.Write([]byte("data")); err == nil {
		t.Fatal("expected reserve error")
	}
	info, _ := f.Stat()
	if info.Size() != 0 {
		t.Fatal("wrote below reserve")
	}
}

func TestReconcileSpaceFailureCleansTemporaryDirectory(t *testing.T) {
	dir := t.TempDir()
	_, err := ReconcileStream(
		context.Background(),
		reconcileRepository{},
		&reconcileInventory{keys: []string{"a-long-object-key"}},
		"",
		nil,
		ReconcileOptions{TempDir: dir, MaxTempBytes: 1},
	)
	if err == nil {
		t.Fatal("space budget exceeded without error")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatal("temporary files left behind")
	}
}
