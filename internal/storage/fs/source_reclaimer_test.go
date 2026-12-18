package fs

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestSourceReclaimerResults(t *testing.T) {
	for _, mode := range []string{"deleted", "retained", "missing", "changed", "canceled", "failed"} {
		t.Run(mode, func(t *testing.T) {
			path := writePusherTestFile(t)
			processor := NewProcessor(NewFileLocker())
			file, err := processor.Process(context.Background(), &strata.ArchivePlan{
				File:         &strata.SourceFile{SourcePath: path, Name: "app.log", SourceName: "test"},
				Compressed:   false,
				DeleteSource: true,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			cleaner := SourceReclaimer{}
			ctx := context.Background()
			want := strata.ReclaimDeleted
			switch mode {
			case "retained":
				file.Delete = false
				want = strata.ReclaimRetained
			case "missing":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				want = strata.ReclaimMissing
			case "changed":
				if err := os.WriteFile(path, []byte("changed source data"), 0600); err != nil {
					t.Fatal(err)
				}
				want = strata.ReclaimChanged
			case "canceled":
				var cancel context.CancelCauseFunc
				ctx, cancel = context.WithCancelCause(ctx)
				cancel(os.ErrPermission)
				want = strata.ReclaimCanceled
			case "failed":
				cleaner.remove = func(string) error { return os.ErrPermission }
				want = strata.ReclaimFailed
			}
			result := cleaner.RemoveSource(ctx, file)
			if result.Outcome != want {
				t.Fatalf("result=%+v want=%s", result, want)
			}
			if (mode == "failed" || mode == "canceled") && !errors.Is(result.Err, os.ErrPermission) {
				t.Fatalf("lost error cause: %v", result.Err)
			}
			if mode == "failed" && result.Reason != strata.ReclaimRemoveFailed {
				t.Fatalf("reason=%s", result.Reason)
			}
			if mode != "deleted" && mode != "missing" {
				if _, err := os.Stat(path); err != nil {
					t.Fatalf("source lost: %v", err)
				}
			}
		})
	}
}
