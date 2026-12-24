package scheduler

import (
	"context"
	"fmt"
	"sync"

	"github.com/kochabx/kit/log"
	"github.com/robfig/cron/v3"
)

// Task owns the implementation and dependencies of a periodic job.
type Task interface {
	Name() string
	Schedule() TaskSchedule
	Run(context.Context) error
}

// TaskSchedule controls when a task runs, independently of its business options.
type TaskSchedule struct {
	Enabled  bool
	Interval string
}

// Config lists the task implementations managed by the scheduler.
type Config struct {
	Tasks []Task
}

// Scheduler registers and runs tasks without knowing their business logic.
type Scheduler struct {
	config  Config
	cron    *cron.Cron
	mu      sync.Mutex
	cancel  context.CancelFunc
	stopped context.Context
}

func newCron(logger cronLogger) *cron.Cron {
	return cron.New(cron.WithLogger(logger), cron.WithChain(
		cron.SkipIfStillRunning(logger),
		cron.Recover(logger),
	))
}

func New(config Config) *Scheduler {
	return &Scheduler{
		config: config,
		cron:   newCron(cronLogger{}),
	}
}

// Start validates all enabled tasks before registering or starting any of them.
func (s *Scheduler) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return fmt.Errorf("scheduler is stopping")
	}
	if s.cancel != nil {
		return nil
	}
	type registration struct {
		task     Task
		schedule cron.Schedule
	}
	registrations := make([]registration, 0, len(s.config.Tasks))
	names := make(map[string]bool, len(s.config.Tasks))
	for _, task := range s.config.Tasks {
		if task == nil {
			return fmt.Errorf("scheduled task implementation is nil")
		}
		name := task.Name()
		if name == "" {
			return fmt.Errorf("scheduled task name is empty")
		}
		if names[name] {
			return fmt.Errorf("duplicate scheduled task %q", name)
		}
		names[name] = true

		settings := task.Schedule()
		if !settings.Enabled {
			continue
		}
		schedule, err := cron.ParseStandard(settings.Interval)
		if err != nil {
			return fmt.Errorf("task %q schedule: %w", name, err)
		}
		registrations = append(registrations, registration{
			task:     task,
			schedule: schedule,
		})
	}

	if s.cron == nil {
		s.cron = newCron(cronLogger{})
	}
	// Running tasks outlive the startup context; only Stop cancels them.
	ctx, s.cancel = context.WithCancel(context.WithoutCancel(ctx))
	for _, entry := range registrations {
		task := entry.task
		s.cron.Schedule(entry.schedule, cron.FuncJob(func() {
			if ctx.Err() != nil {
				return
			}
			if err := task.Run(ctx); err != nil {
				log.Error("Scheduled task failed", "error", err, "task", task.Name())
			}
		}))
		log.Info("Scheduled task registered", "task", task.Name())
	}
	s.cron.Start()
	return nil
}

// Stop cancels running tasks, then waits for them to finish or the shutdown
// context to expire.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.cancel == nil {
		s.mu.Unlock()
		return nil
	}
	if s.stopped == nil {
		s.cancel()
		s.stopped = s.cron.Stop()
	}
	stopCtx := s.stopped
	s.mu.Unlock()
	select {
	case <-stopCtx.Done():
	case <-ctx.Done():
		return ctx.Err()
	}
	s.mu.Lock()
	if s.stopped == stopCtx {
		s.cancel = nil
		s.stopped = nil
		s.cron = newCron(cronLogger{})
	}
	s.mu.Unlock()
	log.Debug("Cron job stopped")
	return nil
}

type cronLogger struct{}

func (cronLogger) Info(msg string, keysAndValues ...any) {
	log.Debug(msg, keysAndValues...)
}

func (cronLogger) Error(err error, msg string, keysAndValues ...any) {
	log.Error(msg, append(keysAndValues, "error", err)...)
}
