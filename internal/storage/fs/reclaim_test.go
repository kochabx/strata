package fs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func writePusherTestFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.log")
	if err := os.WriteFile(path, []byte("hello strata\n"), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	return path
}

func TestRemoveExpiredUsesModificationTimeAndPreservesLinks(t *testing.T) {
	for _, kind := range []string{"expired", "fresh", "symlink", "canceled", "locked"} {
		t.Run(kind, func(t *testing.T) {
			path := writePusherTestFile(t)
			old := time.Now().Add(-8 * 24 * time.Hour)
			cutoff := time.Now().Add(-7 * 24 * time.Hour)
			if kind != "fresh" {
				if err := os.Chtimes(path, old, old); err != nil {
					t.Fatal(err)
				}
			}
			target := path
			if kind == "symlink" {
				path = filepath.Join(filepath.Dir(path), "link")
				if err := os.Symlink(target, path); err != nil {
					t.Fatal(err)
				}
			}
			locker := NewFileLocker()
			if kind == "locked" {
				if err := locker.TryLock(path); err != nil {
					t.Fatal(err)
				}
				defer locker.Unlock(path)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if kind == "canceled" {
				cancel()
			}
			result := NewProcessor(locker).RemoveExpired(ctx, &strata.SourceFile{SourcePath: path}, nil, cutoff)
			expected := map[string]strata.ReclaimOutcome{
				"expired":  strata.ReclaimDeleted,
				"fresh":    strata.ReclaimRetained,
				"symlink":  strata.ReclaimRetained,
				"canceled": strata.ReclaimCanceled,
				"locked":   strata.ReclaimRetained,
			}[kind]
			if result.Outcome != expected {
				t.Fatalf("reclaim=%+v expected=%s", result, expected)
			}
			if kind == "canceled" && !errors.Is(result.Err, context.Canceled) {
				t.Fatalf("cancellation=%v", result.Err)
			}
			if kind == "locked" && result.Reason != strata.ReclaimLocked {
				t.Fatalf("lock result=%+v", result)
			}
			if kind != "expired" {
				if _, err := os.Lstat(path); err != nil {
					t.Fatalf("source lost: %v", err)
				}
			}
			if kind == "symlink" {
				if _, err := os.Stat(target); err != nil {
					t.Fatal("symlink target removed")
				}
			}
			if kind != "locked" && locker.IsLocked(path) {
				t.Fatal("reclaim lock leaked")
			}
		})
	}
}
