package ingest

import (
	"errors"
	"fmt"
	"sync"
	"time"
	"uuid"

	"github.com/kochabx/kit/log"
)

type jobKind string

const (
	jobKindArchive jobKind = "archive"
)

var (
	errJobNotFound      = errors.New("task not found")
	errJobTransition    = errors.New("invalid task status transition")
	errJobTrackerClosed = errors.New("task tracker is closed")
)

type jobSnapshot[P any] struct {
	ID         string
	CapturedAt time.Time
	jobKind    jobKind
	Status     JobStatus
	CreatedAt  time.Time
	StartedAt  *time.Time
	FinishedAt *time.Time
	Progress   P
	Error      string
}

type trackedJob[P any] struct {
	mu sync.Mutex

	id         string
	snapshotAt time.Time
	kind       jobKind
	status     JobStatus
	createdAt  time.Time
	startedAt  *time.Time
	finishedAt *time.Time
	progress   P
	err        string
}

func (t *trackedJob[P]) ID() string {
	return t.id
}

func (t *trackedJob[P]) snapshot() jobSnapshot[P] {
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
	return jobSnapshot[P]{
		ID:         t.id,
		CapturedAt: captured,
		jobKind:    t.kind,
		Status:     t.status,
		CreatedAt:  t.createdAt,
		StartedAt:  cloneTime(t.startedAt),
		FinishedAt: cloneTime(t.finishedAt),
		Progress:   t.progress,
		Error:      t.err,
	}
}

func (t *trackedJob[P]) transition(next JobStatus, taskError string, now time.Time) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if isTerminal(t.status) || !validTransition(t.status, next) {
		return fmt.Errorf("%w: %s -> %s", errJobTransition, t.status, next)
	}

	t.status = next
	if next == JobRunning {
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

func validTransition(current, next JobStatus) bool {
	switch next {
	case JobRunning:
		return current == JobPending
	case JobComplete:
		return current == JobRunning
	case JobFailed, JobCanceled:
		return current == JobPending || current == JobRunning
	default:
		return false
	}
}

func (t *trackedJob[P]) update(update func(*P)) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if isTerminal(t.status) {
		return fmt.Errorf("%w: task is terminal", errJobTransition)
	}
	update(&t.progress)
	return nil
}

func isTerminal(status JobStatus) bool {
	return status == JobComplete || status == JobFailed || status == JobCanceled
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

type jobTracker[P any] struct {
	terminal  []string
	tasks     map[string]*trackedJob[P]
	retention time.Duration
	capacity  int
	now       func() time.Time

	mu     sync.RWMutex
	closed bool
	once   sync.Once
}

func newJobTracker[P any](options ...jobTrackerOption) *jobTracker[P] {
	config := trackerConfig{now: time.Now, retention: 24 * time.Hour, capacity: 1000}
	for _, option := range options {
		option(&config)
	}
	tracker := &jobTracker[P]{
		now:       config.now,
		tasks:     make(map[string]*trackedJob[P]),
		retention: config.retention,
		capacity:  config.capacity,
	}
	return tracker
}

func (tracker *jobTracker[P]) Create(kind jobKind, progress P) (*trackedJob[P], error) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.closed {
		return nil, errJobTrackerClosed
	}
	task := &trackedJob[P]{
		id:        uuid.NewV7().String(),
		kind:      kind,
		status:    JobPending,
		createdAt: tracker.now(),
		progress:  progress,
	}
	tracker.prune()
	tracker.tasks[task.id] = task
	log.Debug("Archive job created", "task_id", task.id, "task_kind", string(kind))
	return task, nil
}

func (tracker *jobTracker[P]) get(taskID string) (*trackedJob[P], bool) {
	value, exists := tracker.tasks[taskID]
	return value, exists
}

func (tracker *jobTracker[P]) Snapshot(taskID string) (jobSnapshot[P], error) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.closed {
		return jobSnapshot[P]{}, errJobTrackerClosed
	}
	tracker.prune()
	task, exists := tracker.get(taskID)
	if !exists {
		return jobSnapshot[P]{}, fmt.Errorf("%w: %s", errJobNotFound, taskID)
	}
	return task.snapshot(), nil
}

func (tracker *jobTracker[P]) Start(taskID string) error {
	return tracker.transition(taskID, JobRunning, "")
}

func (tracker *jobTracker[P]) Complete(taskID string) error {
	return tracker.transition(taskID, JobComplete, "")
}

func (tracker *jobTracker[P]) Fail(taskID string, taskError error) error {
	message := ""
	if taskError != nil {
		message = taskError.Error()
	}
	return tracker.transition(taskID, JobFailed, message)
}

func (tracker *jobTracker[P]) Cancel(taskID string) error {
	return tracker.transition(taskID, JobCanceled, "")
}

func (tracker *jobTracker[P]) Update(taskID string, update func(*P)) error {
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

func (tracker *jobTracker[P]) transition(taskID string, status JobStatus, taskError string) error {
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

func (tracker *jobTracker[P]) Close() {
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
func (tracker *jobTracker[P]) prune() {
	now := tracker.now()
	for len(tracker.terminal) > 0 {
		id := tracker.terminal[0]
		snapshot := tracker.tasks[id].snapshot()
		retained := snapshot.FinishedAt != nil && now.Before(snapshot.FinishedAt.Add(tracker.retention))
		if len(tracker.terminal) <= tracker.capacity && retained {
			break
		}
		delete(tracker.tasks, id)
		tracker.terminal[0] = ""
		tracker.terminal = tracker.terminal[1:]
	}
}
