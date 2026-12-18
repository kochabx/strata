package ingest

import (
	"context"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func (s *Service) handleExcludedFile(
	ctx context.Context,
	taskID string,
	file *strata.LockedFile,
	plan strata.ArchivePlan,
) {
	s.updateArchiveProgress(taskID, func(p *archiveProgress) { p.Skipped++ })
	var result strata.ReclaimResult
	retention := plan.ExcludedRetention
	if retention <= 0 {
		file.Release()
		result = strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimRetentionDisabled}
	} else {
		result = s.processor.RemoveExpired(ctx, file.File, file.ReleaseFunc(), time.Now().Add(-retention))
	}
	s.auditExcluded(ctx, taskID, file.File, result)
	result = s.recordReclaim(taskID, file.File.SourcePath, "", strata.ReclaimPhaseExcluded, result)
	s.updateArchiveProgress(taskID, func(p *archiveProgress) {
		p.Completed++
		if result.Outcome == strata.ReclaimDeleted {
			p.Deleted++
		}
	})
}
