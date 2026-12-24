package ingest

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/pipeline"
	"github.com/kochabx/strata/internal/strata"
)

func (s *Service) startArchiveTask(
	ctx context.Context,
	taskID string,
	stream strata.FileStream,
	req *Command,
	stopStream context.CancelFunc,
) (strata.Stats, error) {
	if err := ctx.Err(); err != nil {
		s.finishInterruptedTask(taskID, err)
		stopStream()
		drainFileStream(stream)
		return strata.Stats{}, err
	}
	if err := s.taskTracker.Start(taskID); err != nil {
		log.Error("Failed to start task", "error", err, "task_id", taskID)
		if failErr := s.taskTracker.Fail(taskID, err); failErr != nil {
			log.Error("Failed to mark unstartable task as failed", "error", failErr, "task_id", taskID)
		}
		stopStream()
		drainFileStream(stream)
		return strata.Stats{}, err
	}
	if err := s.persistJob(ctx, taskID); err != nil {
		s.observations.auditFailure()
		s.failTask(taskID, err)
		stopStream()
		drainFileStream(stream)
		return strata.Stats{}, err
	}
	return s.runPipeline(ctx, taskID, stream, req, stopStream)
}

// Producers own undispatched files; the consumer releases every received file,
// including when a task cannot start.
func drainFileStream(stream strata.FileStream) {
	for file := range stream.Files {
		file.Release()
	}
	_ = stream.Wait()
}

const diskPressureCheckInterval = 200 * time.Millisecond

// diskPressureCheck serializes checks across the workers of a single archive task.
func (s *Service) diskPressureCheck(taskID string, req *Command, errs *pipeline.Errors, stopStream context.CancelFunc) (func() bool, *bool) {
	var stopped bool
	if req == nil || req.Mode != strata.ArchiveModeDiskPressure {
		return func() bool { return false }, &stopped
	}
	var mu sync.Mutex
	var lastCheck time.Time
	var lastDeleted int64
	return func() bool {
		mu.Lock()
		defer mu.Unlock()
		if stopped {
			return true
		}
		deleted := s.taskTracker.deletedCount(taskID)
		now := time.Now()
		if deleted == lastDeleted && now.Sub(lastCheck) < diskPressureCheckInterval {
			return false
		}
		lastDeleted, lastCheck = deleted, now
		disk, err := s.recheckDiskPressure(req)
		if err != nil {
			errs.Add(err)
		}
		if err != nil || disk.Skipped {
			stopped = true
			stopStream()
		}
		return stopped
	}, &stopped
}

func (s *Service) runPipeline(
	ctx context.Context,
	taskID string,
	stream strata.FileStream,
	req *Command,
	stopStream context.CancelFunc,
) (strata.Stats, error) {
	processedFilesCh := make(chan *strata.PreparedArchive, s.config.ProcessBuffer)
	errs := &pipeline.Errors{}
	stopCheck, stopped := s.diskPressureCheck(taskID, req, errs, stopStream)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s.processFiles(ctx, taskID, stream.Files, processedFilesCh, errs, stopCheck)
	}()
	go func() {
		defer wg.Done()
		s.uploadFiles(ctx, taskID, processedFilesCh, errs, stopCheck)
	}()
	wg.Wait()

	if err := stream.Wait(); err != nil {
		if *stopped && errors.Is(err, context.Canceled) {
			// Early stop after disk pressure recovered.
		} else {
			if archiveCanceled(ctx, err) {
				log.Info("Pipeline scan canceled", "task_id", taskID)
			} else {
				log.Error("Pipeline scan failed", "error", err, "task_id", taskID)
				s.updateArchiveProgress(taskID, func(progress *archiveProgress) { progress.ScanErrors++ })
			}
			errs.Add(err)
		}
	}

	snapshot, snapshotErr := s.taskTracker.Snapshot(taskID)
	stats := strata.Stats{}
	if snapshotErr != nil {
		errs.Add(snapshotErr)
	} else {
		stats = snapshot.Progress.stats()
	}
	errVal := errs.Err()
	if err := ctx.Err(); err != nil {
		if errVal != nil && !onlyCancellation(errVal) {
			s.failTask(taskID, errVal)
			return stats, errors.Join(errVal, err)
		}
		s.finishInterruptedTask(taskID, err)
		return stats, err
	}

	if errVal != nil {
		s.failTask(taskID, errVal)
		return stats, errVal
	}
	s.completeTask(taskID)
	return stats, nil
}

func (s *Service) processFiles(
	ctx context.Context,
	taskID string,
	files <-chan *strata.LockedFile,
	processedFilesCh chan<- *strata.PreparedArchive,
	errs *pipeline.Errors,
	shouldStop func() bool,
) {
	defer close(processedFilesCh)

	var workers sync.WaitGroup
	for range max(s.config.ProcessWorkers, 1) {
		workers.Go(func() {
			for locked := range files {
				if ctx.Err() != nil || shouldStop() {
					locked.Release()
					continue
				}
				s.updateArchiveProgress(taskID, func(p *archiveProgress) {
					p.Total++
					p.Scanned++
				})
				s.processFile(ctx, taskID, locked, processedFilesCh, errs)
			}
		})
	}
	workers.Wait()
}

func (s *Service) processFile(
	ctx context.Context,
	taskID string,
	file *strata.LockedFile,
	processedFilesCh chan<- *strata.PreparedArchive,
	errs *pipeline.Errors,
) {
	plan, err := s.planner.Plan(file.File)
	if err != nil {
		file.Release()
		errs.Add(err)
		s.updateArchiveProgress(taskID, func(p *archiveProgress) { p.Failed++ })
		return
	}
	if !plan.Upload {
		s.handleExcludedFile(ctx, taskID, file, plan)
		return
	}
	procFile, err := s.planner.Prepare(ctx, &plan, s.processor, file.ReleaseFunc())
	if err != nil {
		if errors.Is(err, strata.ErrFileLocked) {
			log.Debug("File is locked, skipping", "file", file.File.SourcePath)
			return
		}
		if archiveCanceled(ctx, err) {
			errs.Add(err)
			log.Info("Processing canceled", "file", file.File.SourcePath)
			return
		}
		log.Error("Processing failed", "error", err, "file", file.File.SourcePath)
		s.updateArchiveProgress(taskID, func(progress *archiveProgress) { progress.Failed++ })
		errs.Add(err)
		return
	}
	s.updateArchiveProgress(taskID, func(progress *archiveProgress) { progress.Processed++ })

	select {
	case processedFilesCh <- procFile:
	case <-ctx.Done():
		_ = procFile.Close()
	}
}

func (s *Service) uploadFiles(
	ctx context.Context,
	taskID string,
	processedFiles <-chan *strata.PreparedArchive,
	errs *pipeline.Errors,
	shouldStop func() bool,
) {
	var workers sync.WaitGroup
	for range max(s.config.UploadWorkers, 1) {
		workers.Go(func() {
			for file := range processedFiles {
				if ctx.Err() != nil || shouldStop() {
					_ = file.Close()
					continue
				}
				s.uploadFile(ctx, taskID, file, errs)
			}
		})
	}
	workers.Wait()
}

func (s *Service) uploadFile(ctx context.Context, taskID string, file *strata.PreparedArchive, errs *pipeline.Errors) {
	defer file.Close()
	metrics := &fileUploadMetrics{started: time.Now(), outcome: uploadFailed}
	defer metrics.log(taskID, file)
	if err := s.storeFile(ctx, file, metrics); err != nil {
		errs.Add(err)
		if archiveCanceled(ctx, err) {
			metrics.outcome = uploadCanceled
			log.Info("Archive canceled", "file", file.OriginalFile.SourcePath)
			return
		}
		metrics.failure = err
		s.updateArchiveProgress(taskID, func(p *archiveProgress) { p.Failed++ })
		log.Error("Archive failed", "error", err, "file", file.OriginalFile.SourcePath)
		return
	}
	reclaim := strata.ReclaimResult{Outcome: strata.ReclaimRetained, Reason: strata.ReclaimPolicyDisabled}
	if file.Delete {
		reclaim = s.reclaimArchived(ctx, taskID, file)
	}
	reclaim = s.recordReclaim(taskID, file.OriginalFile.SourcePath, file.ObjectKey, strata.ReclaimPhaseArchived, reclaim)
	metrics.reclaim = &reclaim
	s.updateArchiveProgress(taskID, func(p *archiveProgress) {
		p.Completed++
		if reclaim.Outcome == strata.ReclaimDeleted {
			p.Deleted++
		}
		if metrics.outcome == uploadSucceeded {
			p.Pushed++
		}
	})
}

func (s *Service) updateArchiveProgress(taskID string, update func(*archiveProgress)) {
	if err := s.taskTracker.Update(taskID, update); err != nil {
		log.Debug("Failed to update task progress", "error", err, "task_id", taskID)
	}
}

func (s *Service) failTask(taskID string, cause error) {
	logTaskTransitionError(taskID, "fail", s.taskTracker.Fail(taskID, cause))
}

func (s *Service) cancelTask(taskID string) {
	logTaskTransitionError(taskID, "cancel", s.taskTracker.Cancel(taskID))
}

func (s *Service) completeTask(taskID string) {
	logTaskTransitionError(taskID, "complete", s.taskTracker.Complete(taskID))
}

func logTaskTransitionError(taskID, transition string, err error) {
	if err != nil {
		log.Error("Failed to transition task", "error", err, "task_id", taskID, "transition", transition)
	}
}

// Require both a canceled task and a cancellation error so unrelated failures
// during shutdown, and deadline timeouts, remain visible as failures.
func archiveCanceled(ctx context.Context, err error) bool {
	return errors.Is(ctx.Err(), context.Canceled) && onlyCancellation(err)
}

func onlyCancellation(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !onlyCancellation(child) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return onlyCancellation(wrapped.Unwrap())
	}
	return errors.Is(err, context.Canceled)
}
