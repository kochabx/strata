package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

const maxReclaimIssues = 32

func cloneReclaim(c strata.ReclaimStats) strata.ReclaimStats {
	c.Issues = append([]strata.ReclaimIssue(nil), c.Issues...)
	return c
}

func (s *Service) recordReclaim(taskID, path, key, phase string, result strata.ReclaimResult) strata.ReclaimResult {
	switch result.Outcome {
	case strata.ReclaimDeleted, strata.ReclaimRetained, strata.ReclaimChanged,
		strata.ReclaimMissing, strata.ReclaimCanceled, strata.ReclaimFailed:
	default:
		result = strata.ReclaimResult{
			Outcome: strata.ReclaimFailed,
			Reason:  strata.ReclaimVerifyFailed,
			Err:     fmt.Errorf("unknown reclaim outcome %q", result.Outcome),
		}
	}
	abnormal := result.Outcome == strata.ReclaimChanged ||
		result.Outcome == strata.ReclaimCanceled ||
		result.Outcome == strata.ReclaimFailed
	var issue strata.ReclaimIssue
	if abnormal {
		issue = strata.ReclaimIssue{
			SourcePath: path,
			ObjectKey:  key,
			Phase:      phase,
			Outcome:    result.Outcome,
			Reason:     result.Reason,
			OccurredAt: time.Now().UTC(),
		}
		if result.Err != nil {
			issue.Error = result.Err.Error()
		}
	}
	s.updateArchiveProgress(taskID, func(p *archiveProgress) {
		c := &p.Reclaim
		switch result.Outcome {
		case strata.ReclaimDeleted:
			c.Deleted++
		case strata.ReclaimRetained:
			c.Retained++
		case strata.ReclaimChanged:
			c.Changed++
		case strata.ReclaimMissing:
			c.Missing++
		case strata.ReclaimCanceled:
			c.Canceled++
		case strata.ReclaimFailed:
			c.Failed++
		}
		if abnormal {
			if len(c.Issues) < maxReclaimIssues {
				c.Issues = append(c.Issues, issue)
			} else {
				c.Omitted++
			}
		}
	})
	level := slog.LevelDebug
	switch result.Outcome {
	case strata.ReclaimDeleted, strata.ReclaimMissing:
		level = slog.LevelInfo
	case strata.ReclaimChanged, strata.ReclaimFailed:
		level = slog.LevelWarn
	}
	logger := log.Default().Slog()
	if !logger.Enabled(context.Background(), level) {
		return result
	}
	attrs := []any{
		"task_id", taskID, "file", path, "object_key", key,
		"reclaim_phase", phase, "reclaim_outcome", string(result.Outcome), "reclaim_reason", string(result.Reason),
	}
	if result.Err != nil {
		attrs = append(attrs, "error", result.Err)
	}
	logger.Log(context.Background(), level, "Source reclaim result", attrs...)
	return result
}
