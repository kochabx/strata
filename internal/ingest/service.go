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

	slotMu              sync.Mutex
	slotCond            *sync.Cond
	activeAll           bool
	activeSources       map[string]struct{}
	diskPressureWaiting atomic.Int32
	activeMu            sync.Mutex
	activeRuns          map[*context.CancelFunc]activeRun
	finalCtx            context.Context
	stopFinal           context.CancelFunc
	shutdownOnce        sync.Once
	closeOnce           sync.Once
}

type activeRun struct {
	policy strata.ArchivePolicy
	source string
	cancel context.CancelFunc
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

		activeSources: make(map[string]struct{}),
		activeRuns:    make(map[*context.CancelFunc]activeRun),
	}
	service.slotCond = sync.NewCond(&service.slotMu)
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
	urgent := req.Policy.Priority > 0
	if urgent {
		s.diskPressureWaiting.Add(1)
		s.activeMu.Lock()
		for _, run := range s.activeRuns {
			if run.policy.Preemptible && req.Policy.Priority > run.policy.Priority &&
				(req.SourceName == "" || run.source == "" || run.source == req.SourceName) {
				run.cancel()
			}
		}
		s.activeMu.Unlock()
	}
	if err := s.acquireSourceSlot(ctx, req.SourceName); err != nil {
		if urgent {
			s.diskPressureWaiting.Add(-1)
		}
		return nil, err
	}
	if urgent {
		s.diskPressureWaiting.Add(-1)
	}
	defer s.releaseSourceSlot(req.SourceName)
	if req.Policy.Preemptible && s.diskPressureWaiting.Load() > 0 {
		return nil, context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.tasks.Err(); err != nil {
		return nil, err
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	runKey := &cancelRun
	s.activeMu.Lock()
	if req.Policy.Preemptible && s.diskPressureWaiting.Load() > 0 {
		s.activeMu.Unlock()
		cancelRun()
		return nil, context.Canceled
	}
	s.activeRuns[runKey] = activeRun{policy: req.Policy, source: req.SourceName, cancel: cancelRun}
	s.activeMu.Unlock()
	defer func() {
		s.activeMu.Lock()
		delete(s.activeRuns, runKey)
		s.activeMu.Unlock()
		cancelRun()
	}()
	job, err := s.taskTracker.Create(archiveProgress{Trigger: req.Trigger, SkipEmptyAudit: req.Policy.SkipEmptyAudit})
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
	switch req.Trigger {
	case strata.TriggerManual, strata.TriggerScheduled, strata.TriggerDiskPressure:
	default:
		return fmt.Errorf("%w: unknown archive trigger: %q", strata.ErrInvalidInput, req.Trigger)
	}
	if req.Policy.Priority < 0 {
		return fmt.Errorf("%w: archive priority must be non-negative", strata.ErrInvalidInput)
	}
	if req.Policy.StopAtWatermark {
		if req.SourceName == "" || len(req.Paths) != 0 ||
			req.DiskLowWatermark <= 0 || req.DiskLowWatermark >= 100 {
			return fmt.Errorf("%w: stop-at-watermark requires a source, no explicit paths, and a low watermark between 0 and 100", strata.ErrInvalidInput)
		}
		return nil
	}
	if req.Trigger == strata.TriggerManual && len(req.Paths) == 0 && req.SourceName == "" {
		return fmt.Errorf("%w: manual archive requires at least one path", strata.ErrInvalidInput)
	}
	return nil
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

func (s *Service) acquireSourceSlot(ctx context.Context, source string) error {
	stop := context.AfterFunc(ctx, func() {
		s.slotMu.Lock()
		s.slotCond.Broadcast()
		s.slotMu.Unlock()
	})
	defer stop()

	s.slotMu.Lock()
	defer s.slotMu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if source == "" {
			if !s.activeAll && len(s.activeSources) == 0 {
				s.activeAll = true
				return nil
			}
		} else {
			if !s.activeAll {
				if _, busy := s.activeSources[source]; !busy {
					s.activeSources[source] = struct{}{}
					return nil
				}
			}
		}
		s.slotCond.Wait()
	}
}

func (s *Service) releaseSourceSlot(source string) {
	s.slotMu.Lock()
	if source == "" {
		s.activeAll = false
	} else {
		delete(s.activeSources, source)
	}
	s.slotCond.Broadcast()
	s.slotMu.Unlock()
}
