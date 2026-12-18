package query

import (
	"context"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// ListNodes returns the live agents (one entry in standalone mode).
func (r *Router) ListNodes(ctx context.Context) ([]strata.NodeLease, error) {
	if r.deps.Nodes == nil {
		return []strata.NodeLease{}, nil
	}
	nodes, err := r.deps.Nodes.Nodes(ctx)
	return nodes, err
}

// StatusRequest asks for a job's status, an archive's storage state, or both.
type StatusRequest struct {
	JobID     string
	ArchiveID int64
}

type StatusResult struct {
	Job     any            `json:"job,omitzero"`
	Archive *ArchiveStatus `json:"archive,omitzero"`
}

// ArchiveStatus combines the last observed availability with live cold-storage state.
type ArchiveStatus struct {
	File         strata.FileInfo           `json:"file"`
	Availability strata.ObjectAvailability `json:"availability,omitzero"`
	CheckedAt    *time.Time                `json:"checked_at,omitzero"`
	Thaw         *strata.ThawStatus        `json:"thaw,omitzero"`
	ThawError    string                    `json:"thaw_error,omitzero"`
}

// CheckStatus reports job progress and archive cold-storage state.
func (r *Router) CheckStatus(ctx context.Context, req StatusRequest) (StatusResult, error) {
	if r.cfg.Mode == strata.ModeOnline && (req.JobID != "" || req.ArchiveID != 0) {
		return StatusResult{}, errArchivesDisabled
	}
	if req.JobID == "" && req.ArchiveID <= 0 {
		return StatusResult{}, fmt.Errorf("%w: supply a job ID or an archive ID", strata.ErrInvalidInput)
	}
	var result StatusResult
	if req.JobID != "" {
		if r.deps.Jobs == nil {
			return result, fmt.Errorf("%w: job status is not available in this mode", strata.ErrInvalidInput)
		}
		job, err := r.deps.Jobs.JobStatus(ctx, req.JobID)
		if err != nil {
			return result, err
		}
		result.Job = job
	}
	if req.ArchiveID > 0 {
		f, err := r.archives().FindByID(ctx, req.ArchiveID)
		if err != nil {
			return result, err
		}
		if err := strata.PrincipalFrom(ctx).CheckSource(f.SourceName); err != nil {
			return result, err
		}
		status := &ArchiveStatus{File: FileInfoOf(f), Availability: f.Object.Availability, CheckedAt: f.Object.CheckedAt}
		if r.deps.Thaw != nil {
			thaw, err := r.deps.Thaw.ThawStatus(ctx, f.Object.Key)
			if err != nil {
				status.ThawError = err.Error()
			} else {
				status.Thaw = &thaw
			}
		}
		result.Archive = status
	}
	return result, nil
}
