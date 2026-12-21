package ingest

import (
	"context"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// PreviewEntry describes local readiness and the planned fingerprint object key.

func Preview(
	ctx context.Context,
	cfg Config,
	scanner FileScanner,
	processor FileProcessor,
	req *Command,
	emit func(strata.PreviewEntry) error,
) error {
	if req == nil || req.Mode != strata.ArchiveModeOnDemand || scanner == nil || processor == nil || emit == nil {
		return fmt.Errorf("%w: invalid preview request", strata.ErrInvalidInput)
	}
	planner, err := NewPlanner(PlannerConfig{Sources: cfg.Sources, Buffer: cfg.FileBuffer}, scanner)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := planner.Discover(ctx, req)
	if err != nil {
		return err
	}
	for locked := range stream.Files {
		file := locked.File
		plan, err := planner.Plan(file)
		if err != nil {
			locked.Release()
			cancel()
			drainFileStream(stream)
			return err
		}
		retention := plan.ExcludedRetention
		entry := strata.PreviewEntry{
			Source:       file.SourceName,
			Path:         file.Name,
			DisplayGroup: file.DisplayGroup,
			SourcePath:   file.SourcePath,
			Size:         file.Metadata.Size,
			Decision:     "retain",
			Reason:       "excluded",
			Compressed:   plan.Compressed,
			Reclaim:      "retain",
		}
		if !plan.Upload {
			if retention > 0 && !time.Unix(file.Metadata.ModifyTime, 0).After(time.Now().Add(-retention)) {
				entry.Decision = "delete-candidate"
				entry.Reason = "excluded-retention-expired"
				entry.Reclaim = "delete-if-unchanged"
			}
			locked.Release()
		} else {
			prepared, processErr := planner.Prepare(ctx, &plan, processor, locked.ReleaseFunc())
			if processErr != nil {
				cancel()
				drainFileStream(stream)
				return processErr
			}
			entry.Decision = "upload-candidate"
			entry.Reason = "matched"
			entry.Compressed = prepared.Compressed
			entry.Path = prepared.Entry.Name
			entry.ObjectKey = prepared.ObjectKey
			if prepared.Delete {
				entry.Reclaim = "delete-after-commit-if-unchanged"
			}
			if err := prepared.Close(); err != nil {
				cancel()
				drainFileStream(stream)
				return err
			}
		}
		if err := emit(entry); err != nil {
			cancel()
			drainFileStream(stream)
			return err
		}
	}
	if err := stream.Wait(); err != nil {
		return err
	}
	return context.Cause(ctx)
}
