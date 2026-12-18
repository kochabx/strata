package fs

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/kochabx/strata/internal/strata"
)

// SourceReclaimer verifies the source snapshot before removal.
type SourceReclaimer struct{ remove func(string) error }

func (c SourceReclaimer) RemoveSource(ctx context.Context, file *strata.PreparedArchive) strata.ReclaimResult {
	if file == nil || file.OriginalFile == nil {
		return reclaimError(strata.ReclaimVerifyFailed, fmt.Errorf("%w: archive source is missing", strata.ErrInvalidInput))
	}
	if !file.Delete {
		return strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimPolicyDisabled}
	}
	if err := ctx.Err(); err != nil {
		return reclaimError(strata.ReclaimContextCanceled, context.Cause(ctx))
	}
	if _, err := os.Lstat(file.OriginalFile.SourcePath); err != nil {
		return reclaimError(strata.ReclaimVerifyFailed, err)
	}
	source, err := preparedSource(file)
	if err != nil {
		return reclaimError(strata.ReclaimOpenFailed, err)
	}
	unchanged, err := source.Unchanged()
	if err != nil {
		return reclaimError(strata.ReclaimVerifyFailed, err)
	}
	if !unchanged {
		if _, err := os.Lstat(file.OriginalFile.SourcePath); err != nil {
			return reclaimError(strata.ReclaimVerifyFailed, err)
		}
		return strata.ReclaimResult{
			Outcome: strata.ReclaimChanged,
			Reason:  strata.ReclaimSourceChanged,
			Err:     strata.ErrFileChanged,
		}
	}
	if err := ctx.Err(); err != nil {
		return reclaimError(strata.ReclaimContextCanceled, context.Cause(ctx))
	}
	remove := c.remove
	if remove == nil {
		remove = os.Remove
	}
	return removeSource(file.OriginalFile.SourcePath, remove)
}

func reclaimError(reason strata.ReclaimReason, err error) strata.ReclaimResult {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return strata.ReclaimResult{Outcome: strata.ReclaimMissing, Reason: strata.ReclaimAlreadyMissing}
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), reason == strata.ReclaimContextCanceled:
		return strata.ReclaimResult{
			Outcome: strata.ReclaimCanceled,
			Reason:  strata.ReclaimContextCanceled,
			Err:     err,
		}
	default:
		return strata.ReclaimResult{
			Outcome: strata.ReclaimFailed,
			Reason:  reason,
			Err:     fmt.Errorf("%s: %w", reason, err),
		}
	}
}

func removeSource(path string, remove func(string) error) strata.ReclaimResult {
	if err := remove(path); err != nil {
		return reclaimError(strata.ReclaimRemoveFailed, err)
	}
	return strata.ReclaimResult{Outcome: strata.ReclaimDeleted, Reason: strata.ReclaimRemoved}
}
