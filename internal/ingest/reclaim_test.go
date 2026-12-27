package ingest

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type failingCleaner struct{ FileProcessor }

func (p failingCleaner) RemoveSource(context.Context, *strata.PreparedArchive) strata.ReclaimResult {
	return strata.ReclaimResult{
		Outcome: strata.ReclaimFailed,
		Reason:  strata.ReclaimRemoveFailed,
		Err:     os.ErrPermission,
	}
}

func TestReclaimFailurePreservesCommittedArchiveAndCanRetry(t *testing.T) {
	repo := &protocolRepository{}
	store := &protocolStore{objects: map[string][]byte{}}
	service, path := protocolService(t, repo, store, false)
	processor := service.processor
	service.processor = failingCleaner{processor}
	command := &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}
	summary, err := service.Run(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	stats := summary.Stats
	if stats.Pushed != 1 || stats.Failed != 0 || stats.Reclaim.Failed != 1 || repo.entry.State != strata.ArchiveCommitted {
		t.Fatalf("stats=%+v entry=%+v", stats, repo.entry)
	}
	if len(stats.Reclaim.Issues) != 1 || stats.Reclaim.Issues[0].SourcePath != path || stats.Reclaim.Issues[0].ObjectKey != repo.entry.Object.Key {
		t.Fatalf("issues=%+v", stats.Reclaim.Issues)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	summary.Stats.Reclaim.Issues[0].SourcePath = "modified"
	job, err := service.Status(context.Background(), summary.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Stats.Reclaim.Issues[0].SourcePath != path {
		t.Fatal("summary mutated task history")
	}
	job.Stats.Reclaim.Issues[0].SourcePath = "modified again"
	job, err = service.Status(context.Background(), summary.ID)
	if err != nil || job.Stats.Reclaim.Issues[0].SourcePath != path {
		t.Fatalf("status mutated task history: %v", err)
	}
	service.processor = processor
	retry, err := service.Run(context.Background(), command)
	if err != nil {
		t.Fatal(err)
	}
	if store.uploads != 1 || retry.Stats.Reclaim.Deleted != 1 {
		t.Fatalf("uploads=%d stats=%+v", store.uploads, retry.Stats)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("retry did not remove source: %v", err)
	}
}

func TestReclaimIssueLimit(t *testing.T) {
	repo := &protocolRepository{}
	store := &protocolStore{objects: map[string][]byte{}}
	service, path := protocolService(t, repo, store, false)
	jobRef, err := service.taskTracker.Create(archiveProgress{})
	if err != nil {
		t.Fatal(err)
	}
	for range maxReclaimIssues + 7 {
		service.recordReclaim(jobRef.ID(), path, "key", "archived", strata.ReclaimResult{
			Outcome: strata.ReclaimFailed,
			Reason:  strata.ReclaimRemoveFailed,
			Err:     os.ErrPermission,
		})
	}
	job, err := service.Status(context.Background(), jobRef.ID())
	if err != nil {
		t.Fatal(err)
	}
	if job.Stats.Reclaim.Failed != maxReclaimIssues+7 || len(job.Stats.Reclaim.Issues) != maxReclaimIssues || job.Stats.Reclaim.Omitted != 7 {
		t.Fatalf("reclaim=%+v", job.Stats.Reclaim)
	}
}

func (p failingCleaner) RemoveExpired(
	_ context.Context,
	_ *strata.SourceFile,
	release func(),
	_ time.Time,
) strata.ReclaimResult {
	if release != nil {
		release()
	}
	return strata.ReclaimResult{
		Outcome: strata.ReclaimFailed,
		Reason:  strata.ReclaimRemoveFailed,
		Err:     os.ErrPermission,
	}
}

func TestExcludedReclaimFailureIsTrackedSeparately(t *testing.T) {
	repo := &protocolRepository{}
	store := &protocolStore{objects: map[string][]byte{}}
	service, path := protocolService(t, repo, store, false)
	service.processor = failingCleaner{service.processor}
	service.planner.config.Sources[0].Policy.DeleteSource = true
	service.planner.config.Sources[0].Policy.ExcludedRetention = time.Hour
	filter, err := NewUploadFilter(nil, []string{".*"})
	if err != nil {
		t.Fatal(err)
	}
	service.planner.filters["default"] = filter
	summary, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Stats.Skipped != 1 || summary.Stats.Failed != 0 || summary.Stats.Reclaim.Failed != 1 || store.uploads != 0 {
		t.Fatalf("stats=%+v uploads=%d", summary.Stats, store.uploads)
	}
	if len(summary.Stats.Reclaim.Issues) != 1 || summary.Stats.Reclaim.Issues[0].Phase != "excluded" {
		t.Fatalf("issues=%+v", summary.Stats.Reclaim.Issues)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

// Simulate permission failures without depending on the test runner's UID.
type diskCleaner struct {
	FileProcessor
	attempts  atomic.Int64
	failFirst int64
}

func (p *diskCleaner) RemoveExpired(
	ctx context.Context,
	file *strata.SourceFile,
	release func(),
	cutoff time.Time,
) strata.ReclaimResult {
	if p.attempts.Add(1) <= p.failFirst {
		release()
		return strata.ReclaimResult{Outcome: strata.ReclaimFailed, Reason: strata.ReclaimRemoveFailed, Err: os.ErrPermission}
	}
	return p.FileProcessor.RemoveExpired(ctx, file, release, cutoff)
}

func TestDiskCleanupContinuesPastFailuresAndStopsAtLowWatermark(t *testing.T) {
	for _, recoverAfter := range []int64{0, 257} {
		t.Run(fmt.Sprint(recoverAfter), func(t *testing.T) {
			dir := t.TempDir()
			for i := range 300 {
				path := writeSourceFile(t, dir, fmt.Sprintf("%03d.log", i), []byte("log"))
				old := time.Now().Add(-time.Hour)
				if err := os.Chtimes(path, old, old); err != nil {
					t.Fatal(err)
				}
			}
			cfg := Config{Sources: []strata.SourceConfig{{Name: "logs", Path: dir, Policy: strata.SourcePolicy{Exclude: []string{".*"}, ExcludedRetention: time.Second}}}}
			service, err := newTestArchiveService(t, cfg, noopFileRepository{}, noopObjectStore{})
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			cleaner := &diskCleaner{FileProcessor: service.processor, failFirst: 256}
			service.processor = cleaner
			service.diskUsage = func(string) (*strata.DiskUsage, error) {
				percent := 85.0
				if recoverAfter > 0 && cleaner.attempts.Load() >= recoverAfter {
					percent = 69
				}
				return &strata.DiskUsage{UsedPercent: percent, Available: 100}, nil
			}
			summary, err := service.Run(t.Context(), &Command{Trigger: strata.TriggerDiskPressure, Policy: strata.DiskPressurePolicy(), SourceName: "logs", DiskLowWatermark: 70})
			if err != nil {
				t.Fatal(err)
			}
			wantAttempts, wantDeleted := int64(300), int64(44)
			if recoverAfter > 0 {
				wantAttempts, wantDeleted = recoverAfter, recoverAfter-256
			}
			if cleaner.attempts.Load() != wantAttempts || summary.Stats.Reclaim.Failed != 256 || summary.Stats.Deleted != wantDeleted {
				t.Fatalf("attempts=%d stats=%+v", cleaner.attempts.Load(), summary.Stats)
			}
		})
	}
}
