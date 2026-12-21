package ingest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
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
		if errors.Is(err, context.Canceled) {
			s.transitionTask(taskID, "cancel", func() error { return s.taskTracker.Cancel(taskID) })
		} else {
			s.transitionTask(taskID, "fail", func() error { return s.taskTracker.Fail(taskID, err) })
		}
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
		s.transitionTask(taskID, "fail", func() error { return s.taskTracker.Fail(taskID, err) })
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

func (s *Service) runPipeline(
	ctx context.Context,
	taskID string,
	stream strata.FileStream,
	req *Command,
	stopStream context.CancelFunc,
) (strata.Stats, error) {
	processedFilesCh := make(chan *strata.PreparedArchive, s.config.ProcessBuffer)
	errs := &pipeline.Errors{}
	var recovered atomic.Bool
	var lastStatfsNS atomic.Int64
	var lastDeleted atomic.Int64
	lastDeleted.Store(-1)
	const statfsInterval = int64(200 * time.Millisecond)
	shouldStop := func() bool {
		if req == nil || req.Mode != strata.ArchiveModeDiskPressure {
			return false
		}
		if recovered.Load() {
			return true
		}
		var deleted int64
		if snap, err := s.taskTracker.Snapshot(taskID); err == nil {
			deleted = snap.Progress.Deleted
		}
		prevDel := lastDeleted.Load()
		now := time.Now().UnixNano()
		prev := lastStatfsNS.Load()
		if deleted == prevDel && prev != 0 && now-prev < statfsInterval {
			return false
		}
		lastDeleted.Store(deleted)
		lastStatfsNS.Store(now)
		disk, err := s.recheckDiskPressure(req)
		if err != nil {
			errs.Add(err)
			if recovered.CompareAndSwap(false, true) {
				stopStream()
			}
			return true
		}
		if disk.Skipped {
			if recovered.CompareAndSwap(false, true) {
				stopStream()
			}
			return true
		}
		return false
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s.processFiles(ctx, taskID, stream.Files, processedFilesCh, errs, shouldStop)
	}()
	go func() {
		defer wg.Done()
		s.uploadFiles(ctx, taskID, processedFilesCh, errs, shouldStop)
	}()
	wg.Wait()

	if err := stream.Wait(); err != nil {
		if recovered.Load() && errors.Is(err, context.Canceled) {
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
			s.transitionTask(taskID, "fail", func() error { return s.taskTracker.Fail(taskID, errVal) })
			return stats, errors.Join(errVal, err)
		}
		if errors.Is(err, context.Canceled) {
			s.transitionTask(taskID, "cancel", func() error { return s.taskTracker.Cancel(taskID) })
			return stats, err
		}
		s.transitionTask(taskID, "fail", func() error { return s.taskTracker.Fail(taskID, err) })
		return stats, err
	}

	if errVal != nil {
		s.transitionTask(taskID, "fail", func() error { return s.taskTracker.Fail(taskID, errVal) })
		return stats, errVal
	}
	s.transitionTask(taskID, "complete", func() error { return s.taskTracker.Complete(taskID) })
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

func (s *Service) transitionTask(taskID, transition string, apply func() error) {
	if err := apply(); err != nil {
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
