package ingest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kochabx/strata/internal/pipeline"
	"github.com/kochabx/strata/internal/strata"
)

// Service coordinates files into archive storage
type Service struct {
	audit        AuditStore
	machineID    string
	observations *Observations
	config       Config

	repo      ArchiveWriter
	storage   ObjectLookup
	planner   *Planner
	processor FileProcessor
	pusher    FilePusher
	diskUsage strata.DiskUsageReader

	taskTracker *jobTracker
	persisted   sync.Map // job IDs already written to the audit store
	tasks       *pipeline.TaskGroup

	serial              chan struct{}
	diskPressureWaiting atomic.Int32
	activeMu            sync.Mutex
	activeMode   strata.ArchiveMode
	activeCancel context.CancelFunc
	finalCtx     context.Context
	stopFinal    context.CancelFunc
	shutdownOnce sync.Once
	closeOnce    sync.Once
}

// NewService creates an archive service
func NewService(
	cfg Config,
	repo ArchiveWriter,
	storage ObjectLookup,
	scanner FileScanner,
	processor FileProcessor,
	pusher FilePusher,
	options ...Option,
) (*Service, error) {
	if repo == nil {
		return nil, errors.New("archive service: file repository is nil")
	}
	if storage == nil {
		return nil, errors.New("archive service: object store is nil")
	}
	if scanner == nil || processor == nil || pusher == nil {
		return nil, errors.New("archive service: filesystem dependency is nil")
	}

	cfg, err := normalizeArchiveConfig(cfg)
	if err != nil {
		return nil, err
	}
	planner, err := NewPlanner(PlannerConfig{
		Sources: cfg.Sources,
		Buffer:  cfg.FileBuffer,
	}, scanner)
	if err != nil {
		return nil, err
	}
	service := &Service{
		config:      cfg,
		repo:        repo,
		storage:     storage,
		planner:     planner,
		processor:   processor,
		pusher:      pusher,
		taskTracker: newJobTracker(),
		tasks:       pipeline.NewTaskGroup(),

		serial: make(chan struct{}, 1),
	}
	service.finalCtx, service.stopFinal = context.WithCancel(context.Background())
	service.observations = NewObservations(cfg.Sources)
	for _, option := range options {
		option(service)
	}
	return service, nil
}

// Run waits for the instance's execution slot and performs the archive in
// the caller's context. A canceled waiter never creates a job. Disk-pressure
// runs preempt any active scheduled push so emergency reclaim does not wait.
func (s *Service) Run(ctx context.Context, req *Command) (*strata.Summary, error) {
	if err := validateArchiveRequest(req); err != nil {
		return nil, err
	}
	finish, accepted := s.tasks.Start()
	if !accepted {
		return nil, context.Canceled
	}
	defer finish()
	ctx, cancel := s.tasks.Context(ctx)
	defer cancel()
	if req.Mode == strata.ArchiveModeDiskPressure {
		s.diskPressureWaiting.Add(1)
		s.activeMu.Lock()
		if s.activeCancel != nil && s.activeMode == strata.ArchiveModeScheduled {
			s.activeCancel()
		}
		s.activeMu.Unlock()
	}
	select {
	case s.serial <- struct{}{}:
		if req.Mode == strata.ArchiveModeDiskPressure {
			s.diskPressureWaiting.Add(-1)
		}
		defer func() { <-s.serial }()
	case <-ctx.Done():
		if req.Mode == strata.ArchiveModeDiskPressure {
			s.diskPressureWaiting.Add(-1)
		}
		return nil, ctx.Err()
	}
	if req.Mode == strata.ArchiveModeScheduled && s.diskPressureWaiting.Load() > 0 {
		return nil, context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.tasks.Err(); err != nil {
		return nil, err
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	s.activeMu.Lock()
	if req.Mode == strata.ArchiveModeScheduled && s.diskPressureWaiting.Load() > 0 {
		s.activeMu.Unlock()
		cancelRun()
		return nil, context.Canceled
	}
	s.activeMode = req.Mode
	s.activeCancel = cancelRun
	s.activeMu.Unlock()
	defer func() {
		s.activeMu.Lock()
		s.activeMode = ""
		s.activeCancel = nil
		s.activeMu.Unlock()
		cancelRun()
	}()
	job, err := s.taskTracker.Create(archiveProgress{Mode: req.Mode})
	if err != nil {
		return nil, err
	}
	id := job.ID()
	defer s.persistFinalJob(runCtx, id)
	if err := s.persistJob(runCtx, id); err != nil {
		s.observations.auditFailure()
		s.finishInterruptedTask(id, err)
		return nil, fmt.Errorf("admit archive job: %w", err)
	}
	if err := runCtx.Err(); err != nil {
		s.finishInterruptedTask(id, err)
		return nil, fmt.Errorf("admit archive job: %w", err)
	}
	stopHeartbeat := s.heartbeat(runCtx, id)
	defer stopHeartbeat()
	result, err := s.runArchive(runCtx, id, req)
	return &result, err
}

func validateArchiveRequest(req *Command) error {
	if req == nil {
		return fmt.Errorf("%w: archive request is nil", strata.ErrInvalidInput)
	}
	switch req.Mode {
	case strata.ArchiveModeScheduled:
		return nil
	case strata.ArchiveModeDiskPressure:
		if req.SourceName == "" || len(req.Paths) != 0 ||
			req.DiskLowWatermark <= 0 || req.DiskLowWatermark >= 100 {
			return fmt.Errorf("%w: disk pressure requires a source, no explicit paths, and a low watermark between 0 and 100", strata.ErrInvalidInput)
		}
		return nil
	case strata.ArchiveModeOnDemand:
		if len(req.Paths) == 0 && req.SourceName == "" {
			return fmt.Errorf("%w: manual archive requires at least one path", strata.ErrInvalidInput)
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown archive mode: %q", strata.ErrInvalidInput, req.Mode)
	}
}

// Status returns the archive job status
func (s *Service) Status(ctx context.Context, taskID string) (*strata.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if taskID == "" {
		return nil, fmt.Errorf("%w: task ID is empty", strata.ErrInvalidInput)
	}
	snapshot, err := s.taskTracker.Snapshot(taskID)
	if err != nil {
		if errors.Is(err, errJobNotFound) && s.audit != nil {
			record, loadErr := s.audit.LoadJob(ctx, taskID)
			if loadErr != nil {
				return nil, loadErr
			}
			return &record.Job, nil
		}
		if errors.Is(err, errJobNotFound) {
			return nil, fmt.Errorf("%w: task %s: %w", strata.ErrNotFound, taskID, err)
		}
		return nil, fmt.Errorf("get task status: %w", err)
	}
	job := jobFromSnapshot(snapshot)
	job.LastUpdatedAt = time.Now().UTC()
	return job, nil
}

// Close uses a bounded cleanup budget even for CLI callers without a deadline.
func (s *Service) Close() {
	_ = s.Stop(context.Background())
}

func (s *Service) Stop(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.config.ShutdownTimeout)
	defer cancel()
	s.shutdownOnce.Do(func() {
		// Bound final writes by the shutdown deadline even when callers
		// began finalizing before Stop.
		context.AfterFunc(ctx, s.stopFinal)
		s.tasks.Shutdown()
		go func() {
			s.tasks.Wait()
			s.release()
			s.stopFinal()
		}()
	})
	if err := s.tasks.WaitContext(ctx); err != nil {
		return err
	}
	s.release()
	return nil
}

func (s *Service) cleanupContext(ctx context.Context) (context.Context, func()) {
	base := context.WithoutCancel(ctx)
	if s.finalCtx == nil {
		return base, func() {}
	}
	return pipeline.JoinContexts(base, s.finalCtx)
}

func (s *Service) release() {
	s.closeOnce.Do(func() {
		s.taskTracker.Close()
	})
}
