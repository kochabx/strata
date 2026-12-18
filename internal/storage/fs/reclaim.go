package fs

import (
	"context"
	"os"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// RemoveExpired only removes unchanged regular files whose mtime is at/before
// cutoff. Every path returns a reason and releases any acquired source lock.
func (p *Processor) RemoveExpired(
	ctx context.Context,
	file *strata.SourceFile,
	release func(),
	cutoff time.Time,
) strata.ReclaimResult {
	if release == nil {
		if err := p.locker.TryLock(file.SourcePath); err != nil {
			return strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimLocked}
		}
		release = func() { p.locker.Unlock(file.SourcePath) }
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return reclaimError(strata.ReclaimContextCanceled, context.Cause(ctx))
	}
	before, err := os.Lstat(file.SourcePath)
	if err != nil {
		return reclaimError(strata.ReclaimVerifyFailed, err)
	}
	if !before.Mode().IsRegular() {
		return strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimNotRegular}
	}
	if before.ModTime().After(cutoff) {
		return strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimNotExpired}
	}
	source, err := os.Open(file.SourcePath)
	if err != nil {
		return reclaimError(strata.ReclaimOpenFailed, err)
	}
	defer source.Close()
	opened, err := source.Stat()
	if err != nil {
		return reclaimError(strata.ReclaimVerifyFailed, err)
	}
	current, err := os.Lstat(file.SourcePath)
	if err != nil {
		return reclaimError(strata.ReclaimVerifyFailed, err)
	}
	after, err := source.Stat()
	if err != nil {
		return reclaimError(strata.ReclaimVerifyFailed, err)
	}
	if !current.Mode().IsRegular() || !os.SameFile(before, opened) || !os.SameFile(opened, after) || !os.SameFile(after, current) ||
		before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) || after.ModTime().After(cutoff) {
		return strata.ReclaimResult{
			Outcome: strata.ReclaimChanged,
			Reason:  strata.ReclaimSourceChanged,
			Err:     strata.ErrFileChanged,
		}
	}
	if err := ctx.Err(); err != nil {
		return reclaimError(strata.ReclaimContextCanceled, context.Cause(ctx))
	}
	return removeSource(file.SourcePath, os.Remove)
}
