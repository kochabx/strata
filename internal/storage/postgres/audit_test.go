package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func TestDurableJobsReclaimLeasesAndPruning(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	old := time.Now().Add(-40 * 24 * time.Hour)
	if err := repo.SaveJob(ctx, strata.JobRecord{
		ID:        "job",
		MachineID: "host",
		UpdatedAt: old,
		Job:       strata.Job{Status: strata.JobComplete, Stats: strata.Stats{Pushed: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	reopened := NewRepository(repo.pool)
	job, err := reopened.LoadJob(ctx, "job")
	if err != nil || job.Job.Stats.Pushed != 3 {
		t.Fatalf("job=%+v err=%v", job, err)
	}
	rows, err := repo.ListJobs(ctx, "host", 10)
	if err != nil || len(rows) != 1 {
		t.Fatalf("jobs=%v err=%v", rows, err)
	}
	record := &strata.ReclaimRecord{
		ID:          "reclaim",
		TaskID:      "job",
		MachineID:   "host",
		SourceName:  "files",
		Name:        "file",
		Path:        "/tmp/file",
		Fingerprint: "fp",
		ObjectKey:   "object",
	}
	if err := repo.CreateReclaim(ctx, record); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ClaimReclaim(ctx, "reclaim", "other"); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("cross-machine claim=%v", err)
	}
	if _, err := repo.ClaimReclaim(ctx, "reclaim", "host"); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("active lease claim=%v", err)
	}
	if _, err := repo.pool.Exec(ctx, "UPDATE reclaim_records SET lease_until = $1 WHERE id = $2", old, "reclaim"); err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.ClaimReclaim(ctx, "reclaim", "host")
	if err != nil || claimed.Attempts != 2 {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	record.Outcome = strata.ReclaimDeleted
	if err := repo.FinishReclaim(ctx, record); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("stale writer accepted: %v", err)
	}
	claimed.Outcome = strata.ReclaimFailed
	if err := repo.FinishReclaim(ctx, claimed); err != nil {
		t.Fatal(err)
	}
	retry, err := repo.ListReclaim(ctx, "host", true, 10)
	if err != nil || len(retry) != 0 {
		t.Fatalf("backoff ignored: %+v %v", retry, err)
	}
	if _, err := repo.pool.Exec(ctx, "UPDATE reclaim_records SET updated_at = $1, next_attempt_at = $1 WHERE id = $2", old, "reclaim"); err != nil {
		t.Fatal(err)
	}
	if err := repo.PruneAudit(ctx, time.Now().Add(-30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.LoadJob(ctx, "job"); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("old terminal job retained: %v", err)
	}
	retry, err = repo.ListReclaim(ctx, "host", true, 10)
	if err != nil || len(retry) != 1 {
		t.Fatalf("pending retry pruned: %+v %v", retry, err)
	}
}

func TestObjectObservationIsFencedAndTracksExpiry(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	candidate := &strata.File{
		MachineID:   "host",
		SourceName:  "files",
		Name:        "data",
		Fingerprint: "fp",
		Object:      strata.ArchivedObject{Key: "object", Compressed: false},
	}
	row, err := repo.Reserve(ctx, candidate, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.MarkUploaded(ctx, row); err != nil {
		t.Fatal(err)
	}
	if err := repo.Commit(ctx, row.ID, row.LeaseToken); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Hour)
	now := time.Now().UTC()
	observation, err := repo.RecordObjectObservation(ctx, row.ID, "object", strata.ObjectObservation{Availability: strata.ObjectAvailable, CheckedAt: now, ExpiresAt: &past})
	if err != nil || observation.Availability != strata.ObjectAvailable {
		t.Fatalf("observation=%+v err=%v", observation, err)
	}
	observation, err = repo.RecordObjectObservation(ctx, row.ID, "object", strata.ObjectObservation{Availability: strata.ObjectMissing, CheckedAt: now.Add(time.Second)})
	if err != nil || observation.Availability != strata.ObjectExpired {
		t.Fatalf("observation=%+v err=%v", observation, err)
	}
	if _, err := repo.RecordObjectObservation(ctx, row.ID, "other-key", strata.ObjectObservation{Availability: strata.ObjectMissing, CheckedAt: now.Add(2 * time.Second)}); !errors.Is(err, strata.ErrFileChanged) {
		t.Fatalf("unfenced observation: %v", err)
	}
	if _, err := repo.RecordObjectObservation(ctx, row.ID, "object", strata.ObjectObservation{Availability: strata.ObjectAvailable, CheckedAt: now}); !errors.Is(err, strata.ErrFileChanged) {
		t.Fatalf("stale observation: %v", err)
	}
	page, err := repo.Query(ctx, strata.Filter{}, strata.PageRequest{})
	if err != nil || len(page.Files) != 1 || page.Files[0].Object.Availability != strata.ObjectExpired {
		t.Fatalf("page=%+v err=%v", page, err)
	}
}

func TestArchiveJobSnapshotsRejectOutOfOrderAndRegressiveWrites(t *testing.T) {
	repo := testRepository(t)
	ctx := t.Context()
	save := func(status strata.JobStatus, completed int64, machine string) {
		t.Helper()
		if err := repo.SaveJob(ctx, strata.JobRecord{ID: "ordered-job", MachineID: machine, Job: strata.Job{Status: status, Completed: completed}}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(status strata.JobStatus, completed int64) {
		t.Helper()
		record, err := repo.LoadJob(ctx, "ordered-job")
		if err != nil {
			t.Fatal(err)
		}
		if record.Job.Status != status || record.Job.Completed != completed || record.MachineID != "host" {
			t.Fatalf("job regressed: %+v", record)
		}
	}
	save(strata.JobPending, 0, "host")
	save(strata.JobRunning, 5, "host")
	save(strata.JobPending, 0, "host") // Lifecycle regression must be ignored.
	check(strata.JobRunning, 5)
	save(strata.JobRunning, 10, "host")
	check(strata.JobRunning, 10)
	save(strata.JobComplete, 10, "host")
	save(strata.JobRunning, 1, "host")
	save(strata.JobFailed, 0, "host")
	save(strata.JobComplete, 100, "foreign-host")
	check(strata.JobComplete, 10)
	save(strata.JobComplete, 10, "host")
	record, err := repo.LoadJob(ctx, "ordered-job")
	if err != nil || record.UpdatedAt.IsZero() {
		t.Fatalf("terminal freshness=%+v error=%v", record, err)
	}
}

func TestConcurrentArchiveJobSnapshotsPreserveNewestProgress(t *testing.T) {
	repo := testRepository(t)
	ctx := t.Context()
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 1; i <= 64; i++ {
		wg.Go(func() {
			errs <- repo.SaveJob(ctx, strata.JobRecord{ID: "concurrent-job", MachineID: "host", Job: strata.Job{Status: strata.JobRunning, Completed: int64(i)}})
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	record, err := repo.LoadJob(ctx, "concurrent-job")
	if err != nil || record.Job.Status != strata.JobRunning {
		t.Fatalf("newest snapshot=%+v error=%v", record, err)
	}
}
