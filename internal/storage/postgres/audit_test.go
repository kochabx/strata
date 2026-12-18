package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/strata"
)

func TestDurableJobsReclaimLeasesAndPruning(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	old := time.Now().Add(-40 * 24 * time.Hour)
	if err := repo.SaveJob(ctx, ingest.JobRecord{
		ID:        "job",
		MachineID: "host",
		UpdatedAt: old,
		Job:       ingest.Job{Status: ingest.JobComplete, Stats: ingest.Stats{Pushed: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	reopened := NewRepository(repo.db)
	job, err := reopened.LoadJob(ctx, "job")
	if err != nil || job.Job.Stats.Pushed != 3 {
		t.Fatalf("job=%+v err=%v", job, err)
	}
	rows, err := repo.ListJobs(ctx, "host", 10)
	if err != nil || len(rows) != 1 {
		t.Fatalf("jobs=%v err=%v", rows, err)
	}
	record := &ingest.ReclaimRecord{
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
	if err := repo.db.Model(&reclaimRow{}).Where("id=?", "reclaim").Update("lease_until", old).Error; err != nil {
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
	if err := repo.db.Model(&reclaimRow{}).Where("id=?", "reclaim").Updates(map[string]any{"updated_at": old, "next_attempt_at": old}).Error; err != nil {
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
	base := time.Now().UTC().Truncate(time.Microsecond)
	save := func(status ingest.JobStatus, offset time.Duration, completed int64, machine string) {
		t.Helper()
		if err := repo.SaveJob(ctx, ingest.JobRecord{ID: "ordered-job", MachineID: machine, UpdatedAt: base.Add(offset), Job: ingest.Job{Status: status, Completed: completed}}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(status ingest.JobStatus, completed int64) {
		t.Helper()
		record, err := repo.LoadJob(ctx, "ordered-job")
		if err != nil {
			t.Fatal(err)
		}
		if record.Job.Status != status || record.Job.Completed != completed || record.MachineID != "host" {
			t.Fatalf("job regressed: %+v", record)
		}
	}
	save(ingest.JobPending, 0, 0, "host")
	save(ingest.JobRunning, 2*time.Microsecond, 5, "host")
	save(ingest.JobPending, time.Microsecond, 0, "host") // Delayed pending heartbeat.
	check(ingest.JobRunning, 5)
	save(ingest.JobPending, 3*time.Microsecond, 0, "host") // New timestamp cannot regress lifecycle.
	check(ingest.JobRunning, 5)
	save(ingest.JobRunning, 4*time.Microsecond, 10, "host")
	save(ingest.JobRunning, 2*time.Microsecond, 5, "host") // Same-status progress must not regress.
	save(ingest.JobRunning, 4*time.Microsecond, 6, "host") // Equal capture time is not a new snapshot.
	check(ingest.JobRunning, 10)
	save(ingest.JobComplete, 5*time.Microsecond, 10, "host")
	save(ingest.JobRunning, 6*time.Microsecond, 1, "host")
	save(ingest.JobFailed, 7*time.Microsecond, 0, "host")
	save(ingest.JobComplete, 8*time.Microsecond, 100, "foreign-host")
	check(ingest.JobComplete, 10)
	save(ingest.JobComplete, 9*time.Microsecond, 10, "host") // A fresh terminal heartbeat is safe.
	record, err := repo.LoadJob(ctx, "ordered-job")
	if err != nil || !record.UpdatedAt.Equal(base.Add(9*time.Microsecond)) {
		t.Fatalf("terminal freshness=%+v error=%v", record, err)
	}
}

func TestConcurrentArchiveJobSnapshotsPreserveNewestProgress(t *testing.T) {
	repo := testRepository(t)
	ctx := t.Context()
	base := time.Now().UTC().Truncate(time.Microsecond)
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 1; i <= 64; i++ {
		wg.Go(func() {
			errs <- repo.SaveJob(ctx, ingest.JobRecord{ID: "concurrent-job", MachineID: "host", UpdatedAt: base.Add(time.Duration(i) * time.Microsecond), Job: ingest.Job{Status: ingest.JobRunning, Completed: int64(i)}})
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
	if err != nil || record.Job.Completed != 64 {
		t.Fatalf("newest snapshot=%+v error=%v", record, err)
	}
}
