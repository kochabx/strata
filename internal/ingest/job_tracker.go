package ingest

import (
	"errors"
	"fmt"
	"sync"
	"time"
	"uuid"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

var (
	errJobNotFound      = errors.New("task not found")
	errJobTransition    = errors.New("invalid task status transition")
	errJobTrackerClosed = errors.New("task tracker is closed")
)

type jobSnapshot struct {
	ID         string
	CapturedAt time.Time
	Status     strata.JobStatus
	CreatedAt  time.Time
	StartedAt  *time.Time
	FinishedAt *time.Time
	Progress   archiveProgress
	Error      string
}

type trackedJob struct {
	mu sync.Mutex

	id         string
	snapshotAt time.Time
	status     strata.JobStatus
	createdAt  time.Time
	startedAt  *time.Time
	finishedAt *time.Time
	progress   archiveProgress
	err        string
}

func (t *trackedJob) ID() string {
	return t.id
}

func (t *trackedJob) snapshot() jobSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	// PostgreSQL stores timestamps at microsecond precision. Assign each snapshot
	// a strictly increasing capture time while holding the same lock as progress
	// and lifecycle mutations, so out-of-order saves cannot regress task state.
	captured := time.Now().UTC().Truncate(time.Microsecond)
	if !captured.After(t.snapshotAt) {
		captured = t.snapshotAt.Add(time.Microsecond)
	}
	t.snapshotAt = captured
	progress := t.progress
	progress.Reclaim = cloneReclaim(t.progress.Reclaim)
	return jobSnapshot{
		ID:         t.id,
		CapturedAt: captured,
		Status:     t.status,
		CreatedAt:  t.createdAt,
		StartedAt:  cloneTime(t.startedAt),
		FinishedAt: cloneTime(t.finishedAt),
		Progress:   progress,
		Error:      t.err,
	}
}

func (t *trackedJob) transition(next strata.JobStatus, taskError string, now time.Time) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if isTerminal(t.status) || !validTransition(t.status, next) {
		return fmt.Errorf("%w: %s -> %s", errJobTransition, t.status, next)
	}

	t.status = next
	if next == strata.JobRunning {
		startedAt := now
		t.startedAt = &startedAt
	}
	if isTerminal(next) {
		t.finishedAt = &now
	}
	if taskError != "" {
		t.err = taskError
	}
	return nil
}

func validTransition(current, next strata.JobStatus) bool {
	switch next {
	case strata.JobRunning:
		return current == strata.JobPending
	case strata.JobComplete:
		return current == strata.JobRunning
	case strata.JobFailed, strata.JobCanceled:
		return current == strata.JobPending || current == strata.JobRunning
	default:
		return false
	}
}

func (t *trackedJob) update(update func(*archiveProgress)) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if isTerminal(t.status) {
		return fmt.Errorf("%w: task is terminal", errJobTransition)
	}
	update(&t.progress)
	return nil
}

func isTerminal(status strata.JobStatus) bool {
	return status == strata.JobComplete || status == strata.JobFailed || status == strata.JobCanceled
}

type jobTrackerOption func(*trackerConfig)

type trackerConfig struct {
	now       func() time.Time
	retention time.Duration
	capacity  int
}

func withJobClock(now func() time.Time) jobTrackerOption {
	return func(config *trackerConfig) {
		if now != nil {
			config.now = now
		}
	}
}

func withJobRetention(retention time.Duration, capacity int) jobTrackerOption {
	return func(c *trackerConfig) {
		if retention > 0 {
			c.retention = retention
		}
		if capacity > 0 {
			c.capacity = capacity
		}
	}
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

type jobTracker struct {
	terminal  []string
	tasks     map[string]*trackedJob
	retention time.Duration
	capacity  int
	now       func() time.Time

	mu     sync.RWMutex
	closed bool
	once   sync.Once
}

func newJobTracker(options ...jobTrackerOption) *jobTracker {
	config := trackerConfig{now: time.Now, retention: 24 * time.Hour, capacity: 1000}
	for _, option := range options {
		option(&config)
	}
	tracker := &jobTracker{
		now:       config.now,
		tasks:     make(map[string]*trackedJob),
		retention: config.retention,
		capacity:  config.capacity,
	}
	return tracker
}

func (tracker *jobTracker) Create(progress archiveProgress) (*trackedJob, error) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.closed {
		return nil, errJobTrackerClosed
	}
	task := &trackedJob{
		id:        uuid.NewV7().String(),
		status:    strata.JobPending,
		createdAt: tracker.now(),
		progress:  progress,
	}
	tracker.prune()
	tracker.tasks[task.id] = task
	log.Debug("Archive job created", "task_id", task.id)
	return task, nil
}

func (tracker *jobTracker) get(taskID string) (*trackedJob, bool) {
	task, exists := tracker.tasks[taskID]
	// Terminal timestamps are written under the registry write lock.
	if exists && task.finishedAt != nil && !tracker.now().Before(task.finishedAt.Add(tracker.retention)) {
		return nil, false
	}
	return task, exists
}

func (tracker *jobTracker) Snapshot(taskID string) (jobSnapshot, error) {
	tracker.mu.RLock()
	defer tracker.mu.RUnlock()
	if tracker.closed {
		return jobSnapshot{}, errJobTrackerClosed
	}
	task, exists := tracker.get(taskID)
	if !exists {
		return jobSnapshot{}, fmt.Errorf("%w: %s", errJobNotFound, taskID)
	}
	return task.snapshot(), nil
}

func (tracker *jobTracker) deletedCount(taskID string) int64 {
	tracker.mu.RLock()
	defer tracker.mu.RUnlock()
	task, exists := tracker.get(taskID)
	if !exists {
		return 0
	}
	task.mu.Lock()
	defer task.mu.Unlock()
	return task.progress.Deleted
}

func (tracker *jobTracker) Start(taskID string) error {
	return tracker.transition(taskID, strata.JobRunning, "")
}

func (tracker *jobTracker) Complete(taskID string) error {
	return tracker.transition(taskID, strata.JobComplete, "")
}

func (tracker *jobTracker) Fail(taskID string, taskError error) error {
	message := ""
	if taskError != nil {
		message = taskError.Error()
	}
	return tracker.transition(taskID, strata.JobFailed, message)
}

func (tracker *jobTracker) Cancel(taskID string) error {
	return tracker.transition(taskID, strata.JobCanceled, "")
}

func (tracker *jobTracker) Update(taskID string, update func(*archiveProgress)) error {
	if update == nil {
		return errors.New("task update is nil")
	}
	// Keep the registry stable against Close/prune, while independent tasks
	// update concurrently under their own locks.
	tracker.mu.RLock()
	defer tracker.mu.RUnlock()
	if tracker.closed {
		return errJobTrackerClosed
	}
	task, exists := tracker.get(taskID)
	if !exists {
		return fmt.Errorf("%w: %s", errJobNotFound, taskID)
	}
	return task.update(update)
}

func (tracker *jobTracker) transition(taskID string, status strata.JobStatus, taskError string) error {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.closed {
		return errJobTrackerClosed
	}
	tracker.prune()
	task, exists := tracker.get(taskID)
	if !exists {
		return fmt.Errorf("%w: %s", errJobNotFound, taskID)
	}
	if err := task.transition(status, taskError, tracker.now()); err != nil {
		return err
	}
	if isTerminal(status) {
		tracker.terminal = append(tracker.terminal, taskID)
		tracker.prune()
	}
	return nil
}

func (tracker *jobTracker) Close() {
	tracker.once.Do(func() {
		tracker.mu.Lock()
		tracker.closed = true
		clear(tracker.tasks)
		tracker.terminal = nil
		tracker.mu.Unlock()
		log.Debug("Archive job tracker stopped")
	})
}

// prune is called with tracker.mu held; only terminal history is evicted.
func (tracker *jobTracker) prune() {
	now := tracker.now()
	for len(tracker.terminal) > 0 {
		id := tracker.terminal[0]
		finishedAt := tracker.tasks[id].finishedAt
		retained := finishedAt != nil && now.Before(finishedAt.Add(tracker.retention))
		if len(tracker.terminal) <= tracker.capacity && retained {
			break
		}
		delete(tracker.tasks, id)
		tracker.terminal[0] = ""
		tracker.terminal = tracker.terminal[1:]
	}
}
