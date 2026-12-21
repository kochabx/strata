package ingest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

func (s *Service) markCanceled(id string, err error) {
	if errors.Is(err, context.Canceled) {
		s.transitionTask(id, "cancel", func() error { return s.taskTracker.Cancel(id) })
	} else {
		s.transitionTask(id, "fail", func() error { return s.taskTracker.Fail(id, err) })
	}
}

func (s *Service) runArchive(ctx context.Context, id string, command *Command) (result strata.Summary, resultErr error) {
	if err := ctx.Err(); err != nil {
		s.markCanceled(id, err)
		return strata.Summary{ID: id}, err
	}
	result.ID = id
	started := time.Now()
	defer func() {
		s.observations.record(command.SourceName, result.Stats, time.Since(started), resultErr)
	}()
	if command.Mode == strata.ArchiveModeDiskPressure {
		disk, err := s.recheckDiskPressure(command)
		result.Disk = disk
		if canceled := ctx.Err(); canceled != nil {
			s.markCanceled(id, canceled)
			resultErr = canceled
			return result, resultErr
		}
		if err != nil {
			s.transitionTask(id, "fail", func() error { return s.taskTracker.Fail(id, err) })
			resultErr = err
			return result, resultErr
		}
		if disk.Skipped {
			if err := s.taskTracker.Start(id); err != nil {
				resultErr = err
				return result, resultErr
			}
			s.transitionTask(id, "complete", func() error { return s.taskTracker.Complete(id) })
			log.Info("Disk pressure recovered before execution; skipping archive",
				"task_id", id,
				"source", command.SourceName,
				"usedPercent", disk.UsedPercentBefore,
			)
			return result, resultErr
		}
	}
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	stream, err := s.planner.Discover(streamCtx, command)
	if err != nil {
		s.transitionTask(id, "fail", func() error { return s.taskTracker.Fail(id, err) })
		resultErr = err
		return result, resultErr
	}
	result.Stats, resultErr = s.startArchiveTask(ctx, id, stream, command, stopStream)
	return result, resultErr
}

func (s *Service) recheckDiskPressure(command *Command) (*strata.DiskReclaimResult, error) {
	source := s.planner.sourceByName(command.SourceName)
	if source == nil {
		return nil, fmt.Errorf("%w: unknown source %q", strata.ErrInvalidInput, command.SourceName)
	}
	if s.diskUsage == nil {
		return nil, errors.New("recheck disk pressure: disk usage reader is not configured")
	}
	usage, err := s.diskUsage(source.Path)
	if err != nil {
		return nil, fmt.Errorf("recheck disk pressure for %q: %w", command.SourceName, err)
	}
	return &strata.DiskReclaimResult{
		AvailableBefore:   usage.Available,
		UsedPercentBefore: usage.UsedPercent,
		Skipped:           usage.UsedPercent <= command.DiskLowWatermark,
	}, nil
}
