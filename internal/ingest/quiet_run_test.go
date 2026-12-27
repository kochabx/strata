package ingest

import (
	"context"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestQuietScheduledRunsSkipAudit(t *testing.T) {
	for _, tc := range []struct {
		name           string
		trigger        strata.ArchiveTrigger
		skipEmptyAudit bool
		stats          strata.Stats
		status         strata.JobStatus
		errText        string
		skip           bool
	}{
		{name: "idle scheduled", trigger: strata.TriggerScheduled, skipEmptyAudit: true, status: strata.JobComplete, skip: true},
		{name: "idle disk", trigger: strata.TriggerDiskPressure, skipEmptyAudit: true, status: strata.JobComplete, skip: true},
		{name: "manual idle", trigger: strata.TriggerManual, skipEmptyAudit: false, status: strata.JobComplete},
		{name: "scheduled upload", trigger: strata.TriggerScheduled, skipEmptyAudit: true, status: strata.JobComplete, stats: strata.Stats{Pushed: 1}},
		{name: "scheduled reclaim", trigger: strata.TriggerDiskPressure, skipEmptyAudit: true, status: strata.JobComplete, stats: strata.Stats{Reclaim: strata.ReclaimStats{Deleted: 1}}},
		{name: "scheduled error", trigger: strata.TriggerScheduled, skipEmptyAudit: true, status: strata.JobFailed, errText: "boom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			audit := &memoryAudit{jobs: map[string]strata.JobRecord{}}
			service := &Service{audit: audit, taskTracker: newJobTracker()}
			job, err := service.taskTracker.Create(archiveProgress{Trigger: tc.trigger, SkipEmptyAudit: tc.skipEmptyAudit})
			if err != nil {
				t.Fatal(err)
			}
			if err := service.taskTracker.Start(job.ID()); err != nil {
				t.Fatal(err)
			}
			service.taskTracker.Update(job.ID(), func(p *archiveProgress) { p.Stats = tc.stats })
			if err := service.taskTracker.transition(job.ID(), tc.status, tc.errText); err != nil {
				t.Fatal(err)
			}
			if err := service.persistJob(context.Background(), job.ID()); err != nil {
				t.Fatal(err)
			}
			if _, saved := audit.jobs[job.ID()]; saved == tc.skip {
				t.Fatalf("saved=%v, want skip=%v", saved, tc.skip)
			}
		})
	}
}
