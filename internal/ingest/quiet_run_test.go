package ingest

import (
	"context"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestQuietScheduledRunsSkipAudit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    strata.ArchiveMode
		stats   strata.Stats
		status  strata.JobStatus
		errText string
		skip    bool
	}{
		{name: "idle scheduled", mode: strata.ArchiveModeScheduled, status: strata.JobComplete, skip: true},
		{name: "idle disk", mode: strata.ArchiveModeDiskPressure, status: strata.JobComplete, skip: true},
		{name: "manual idle", mode: strata.ArchiveModeOnDemand, status: strata.JobComplete},
		{name: "scheduled upload", mode: strata.ArchiveModeScheduled, status: strata.JobComplete, stats: strata.Stats{Pushed: 1}},
		{name: "scheduled reclaim", mode: strata.ArchiveModeDiskPressure, status: strata.JobComplete, stats: strata.Stats{Reclaim: strata.ReclaimStats{Deleted: 1}}},
		{name: "scheduled error", mode: strata.ArchiveModeScheduled, status: strata.JobFailed, errText: "boom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			audit := &memoryAudit{jobs: map[string]strata.JobRecord{}}
			service := &Service{audit: audit, taskTracker: newJobTracker()}
			job, err := service.taskTracker.Create(archiveProgress{Mode: tc.mode})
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
