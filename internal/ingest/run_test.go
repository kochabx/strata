package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type workerObjectStore struct {
	noopObjectStore
	started chan string
	release chan struct{}
}

func (s *workerObjectStore) Put(ctx context.Context, key string, r io.Reader, _ strata.ObjectMetadata) error {
	s.started <- key
	select {
	case <-s.release:
		_, err := io.Copy(io.Discard, r)
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func runTestService(t *testing.T) (*Service, *workerObjectStore, func(string) *Command) {
	t.Helper()
	dir := t.TempDir()
	store := &workerObjectStore{started: make(chan string, 8), release: make(chan struct{}, 8)}
	service, err := newTestArchiveService(t, Config{Sources: []strata.SourceConfig{{Name: "default", Path: dir}}}, noopFileRepository{}, store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(service.Close)
	command := func(name string) *Command {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
		return &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}}
	}
	return service, store, command
}

func expectWorkerStart(t *testing.T, store *workerObjectStore, name string) {
	t.Helper()
	select {
	case key := <-store.started:
		if !strings.Contains(key, name) {
			t.Fatalf("started %q, want %s", key, name)
		}
	case <-time.After(time.Second):
		t.Fatalf("%s did not start", name)
	}
}

func waitWorkerStatus(t *testing.T, s *Service, id string, want strata.JobStatus) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		status, err := s.Status(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if status.Status == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	status, _ := s.Status(t.Context(), id)
	t.Fatalf("job %s = %+v, want %v", id, status, want)
}

type workerAudit struct {
	AuditStore
	mu      sync.Mutex
	jobs    map[string]strata.JobRecord
	saveErr error
}

func (a *workerAudit) SaveJob(ctx context.Context, record strata.JobRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.saveErr != nil {
		return a.saveErr
	}
	a.jobs[record.ID] = record
	return nil
}

func (a *workerAudit) job(id string) strata.JobRecord {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.jobs[id]
}

func TestArchiveRunPersistenceFailureDoesNotExecute(t *testing.T) {
	s, store, command := runTestService(t)
	audit := &workerAudit{jobs: make(map[string]strata.JobRecord), saveErr: errors.New("database unavailable")}
	s.audit = audit
	if ref, err := s.Run(t.Context(), command("rejected.log")); ref != nil || !errors.Is(err, audit.saveErr) {
		t.Fatalf("persistence failure admission = (%+v, %v)", ref, err)
	}
	select {
	case key := <-store.started:
		t.Fatalf("unpersisted task executed: %s", key)
	default:
	}
	audit.mu.Lock()
	audit.saveErr = nil
	audit.mu.Unlock()
	store.release <- struct{}{}
	ref, err := s.Run(t.Context(), command("next.log"))
	if err != nil {
		t.Fatal(err)
	}
	expectWorkerStart(t, store, "next.log")
	waitWorkerStatus(t, s, ref.ID, strata.JobComplete)
}

type blockingAdmissionAudit struct {
	AuditStore
	entered chan struct{}
	calls   atomic.Int32
}

func (a *blockingAdmissionAudit) SaveJob(ctx context.Context, record strata.JobRecord) error {
	if record.Job.Status != strata.JobPending {
		return nil
	}
	if a.calls.Add(1) == 1 {
		close(a.entered)
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestArchiveRunShutdownCancelsAdmission(t *testing.T) {
	s, _, command := runTestService(t)
	audit := &blockingAdmissionAudit{entered: make(chan struct{})}
	s.audit = audit
	done := make(chan error, 1)
	req := command("admission.log")
	go func() { _, err := s.Run(t.Context(), req); done <- err }()
	select {
	case <-audit.entered:
	case <-time.After(time.Second):
		t.Fatal("admission did not reach persistence")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("admission error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("admission did not cancel")
	}
}

type slowFinalAudit struct{ workerAudit }

func (a *slowFinalAudit) SaveJob(ctx context.Context, job strata.JobRecord) error {
	if job.Job.Status == strata.JobCanceled || job.Job.Status == strata.JobFailed {
		<-ctx.Done()
		return ctx.Err()
	}
	return a.workerAudit.SaveJob(ctx, job)
}

func TestShutdownFinalWritesShareDeadline(t *testing.T) {
	s, store, command := runTestService(t)
	s.audit = &slowFinalAudit{workerAudit: workerAudit{jobs: make(map[string]strata.JobRecord)}}
	run := launchRun(s, t.Context(), command("active.log"))
	expectWorkerStart(t, store, "active.log")
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := s.Stop(ctx)
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if time.Since(start) > 400*time.Millisecond {
		t.Fatal("Stop exceeded its total cleanup budget")
	}
	select {
	case <-run:
	case <-time.After(400 * time.Millisecond):
		t.Fatal("final writes ignored shared shutdown deadline")
	}
	if err := s.tasks.WaitContext(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDiskArchiveReturnsExecutionSpaceBaseline(t *testing.T) {
	s, store, command := runTestService(t)
	s.diskUsage = func(string) (*strata.DiskUsage, error) {
		return &strata.DiskUsage{UsedPercent: 85, Available: 250}, nil
	}
	command("candidate.log")
	type outcome struct {
		summary *strata.Summary
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		summary, err := s.Run(t.Context(), &Command{Trigger: strata.TriggerDiskPressure, Policy: strata.DiskPressurePolicy(), SourceName: "default", DiskLowWatermark: 70})
		done <- outcome{summary, err}
	}()
	expectWorkerStart(t, store, "candidate.log")
	store.release <- struct{}{}
	select {
	case result := <-done:
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.summary.Disk == nil || result.summary.Disk.Skipped || result.summary.Disk.AvailableBefore != 250 {
			t.Fatalf("disk result=%+v", result.summary.Disk)
		}
	case <-time.After(time.Second):
		t.Fatal("disk run did not finish")
	}
}

func TestDiskArchiveRecheckFailureDoesNotBlockNextTask(t *testing.T) {
	s, store, command := runTestService(t)
	failure := errors.New("statfs failed")
	s.diskUsage = func(string) (*strata.DiskUsage, error) { return nil, failure }
	if _, err := s.Run(t.Context(), &Command{Trigger: strata.TriggerDiskPressure, Policy: strata.DiskPressurePolicy(), SourceName: "default", DiskLowWatermark: 70}); !errors.Is(err, failure) {
		t.Fatalf("recheck error=%v", err)
	}
	if n := s.DiskChecks(); n != 1 {
		t.Fatalf("disk checks after error=%d", n)
	}
	store.release <- struct{}{}
	ref, err := s.Run(t.Context(), command("next.log"))
	if err != nil {
		t.Fatal(err)
	}
	expectWorkerStart(t, store, "next.log")
	waitWorkerStatus(t, s, ref.ID, strata.JobComplete)
}

func TestDiskRecheckCancellationDoesNotCompleteTheJob(t *testing.T) {
	s, _, _ := runTestService(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	checked := make(chan struct{})
	s.diskUsage = func(string) (*strata.DiskUsage, error) {
		close(checked)
		cancel()
		return &strata.DiskUsage{UsedPercent: 65, Available: 500}, nil
	}
	summary, err := s.Run(ctx, &Command{Trigger: strata.TriggerDiskPressure, Policy: strata.DiskPressurePolicy(), SourceName: "default", DiskLowWatermark: 70})
	if !errors.Is(err, context.Canceled) || summary == nil {
		t.Fatalf("canceled recheck result=%+v error=%v", summary, err)
	}
	<-checked
	waitWorkerStatus(t, s, summary.ID, strata.JobCanceled)
}

type committedAdmissionAudit struct {
	workerAudit
	cancel    context.CancelFunc
	uncertain bool
	first     sync.Once
}

func (a *committedAdmissionAudit) SaveJob(ctx context.Context, record strata.JobRecord) error {
	if err := a.workerAudit.SaveJob(ctx, record); err != nil {
		return err
	}
	canceled := false
	a.first.Do(func() { canceled = true; a.cancel() })
	if canceled && a.uncertain {
		return context.Canceled
	}
	return nil
}
func TestCanceledAdmissionPersistsItsTerminalState(t *testing.T) {
	for _, uncertain := range []bool{false, true} {
		t.Run(fmt.Sprintf("uncertain-commit=%t", uncertain), func(t *testing.T) {
			s, store, command := runTestService(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			audit := &committedAdmissionAudit{workerAudit: workerAudit{jobs: make(map[string]strata.JobRecord)}, cancel: cancel, uncertain: uncertain}
			s.audit = audit
			if ref, err := s.Run(ctx, command("rejected.log")); ref != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("admission=%+v error=%v", ref, err)
			}
			audit.mu.Lock()
			defer audit.mu.Unlock()
			if len(audit.jobs) != 1 {
				t.Fatalf("jobs=%v", audit.jobs)
			}
			for _, record := range audit.jobs {
				if record.Job.Status != strata.JobCanceled || record.Job.FinishedAt == nil {
					t.Fatalf("orphaned pending job: %+v", record)
				}
			}
			select {
			case key := <-store.started:
				t.Fatalf("rejected job executed: %s", key)
			default:
			}
		})
	}
}

type runOutcome struct {
	summary *strata.Summary
	err     error
}

func launchRun(s *Service, ctx context.Context, req *Command) <-chan runOutcome {
	done := make(chan runOutcome, 1)
	go func() {
		summary, err := s.Run(ctx, req)
		done <- runOutcome{summary, err}
	}()
	return done
}

func receiveRun(t *testing.T, done <-chan runOutcome) runOutcome {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(time.Second):
		t.Fatal("Run did not finish")
		return runOutcome{}
	}
}

func TestRunSerializesAndCancelsWaitingCaller(t *testing.T) {
	s, store, command := runTestService(t)
	audit := &workerAudit{jobs: make(map[string]strata.JobRecord)}
	s.audit = audit
	first := launchRun(s, t.Context(), command("first.log"))
	expectWorkerStart(t, store, "first.log")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if summary, err := s.Run(ctx, command("canceled.log")); summary != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting Run result = (%+v, %v)", summary, err)
	}
	audit.mu.Lock()
	count := len(audit.jobs)
	audit.mu.Unlock()
	if count != 1 {
		t.Fatalf("waiting Run created an audit record, got %d jobs", count)
	}
	second := launchRun(s, t.Context(), command("second.log"))
	select {
	case key := <-store.started:
		t.Fatalf("upload %q started before the slot was released", key)
	case <-time.After(20 * time.Millisecond):
	}
	store.release <- struct{}{}
	if result := receiveRun(t, first); result.err != nil || result.summary.ID == "" {
		t.Fatalf("first Run = %+v", result)
	}
	expectWorkerStart(t, store, "second.log")
	store.release <- struct{}{}
	if result := receiveRun(t, second); result.err != nil || result.summary.ID == "" {
		t.Fatalf("second Run = %+v", result)
	}
}

func TestStopCancelsActiveRunAndWaiter(t *testing.T) {
	s, store, command := runTestService(t)
	first := launchRun(s, t.Context(), command("first.log"))
	expectWorkerStart(t, store, "first.log")
	waiter := launchRun(s, t.Context(), command("waiter.log"))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	active := receiveRun(t, first)
	if !errors.Is(active.err, context.Canceled) || active.summary == nil || active.summary.ID == "" {
		t.Fatalf("active Run = %+v", active)
	}
	waiting := receiveRun(t, waiter)
	if !errors.Is(waiting.err, context.Canceled) || waiting.summary != nil {
		t.Fatalf("waiting Run = %+v", waiting)
	}
}

func TestDiskArchiveRechecksAfterWaitingAndSkipsRecoveredPressure(t *testing.T) {
	s, store, command := runTestService(t)
	var used atomic.Int64
	used.Store(85)
	s.diskUsage = func(string) (*strata.DiskUsage, error) {
		return &strata.DiskUsage{UsedPercent: float64(used.Load()), Available: 200}, nil
	}
	first := launchRun(s, t.Context(), command("active.log"))
	expectWorkerStart(t, store, "active.log")
	command("candidate.log")
	disk := launchRun(s, t.Context(), &Command{Trigger: strata.TriggerDiskPressure, Policy: strata.DiskPressurePolicy(), SourceName: "default", DiskLowWatermark: 70})
	used.Store(65)
	store.release <- struct{}{}
	if result := receiveRun(t, first); result.err != nil {
		t.Fatal(result.err)
	}
	result := receiveRun(t, disk)
	if result.err != nil || result.summary.Disk == nil || !result.summary.Disk.Skipped {
		t.Fatalf("disk Run = %+v, %v", result.summary, result.err)
	}
}

func TestScheduledRunYieldsToWaitingDiskPressure(t *testing.T) {
	s, store, command := runTestService(t)
	s.diskUsage = func(string) (*strata.DiskUsage, error) {
		return &strata.DiskUsage{UsedPercent: 65, Available: 200}, nil
	}
	first := launchRun(s, t.Context(), command("active.log"))
	expectWorkerStart(t, store, "active.log")

	s.diskPressureWaiting.Store(1)
	defer s.diskPressureWaiting.Store(0)
	scheduled := launchRun(s, t.Context(), &Command{Trigger: strata.TriggerScheduled, Policy: strata.ScheduledPolicy()})
	time.Sleep(15 * time.Millisecond)
	store.release <- struct{}{}
	if result := receiveRun(t, first); result.err != nil {
		t.Fatal(result.err)
	}
	if result := receiveRun(t, scheduled); !errors.Is(result.err, context.Canceled) {
		t.Fatalf("scheduled Run = %+v, want context.Canceled when disk pressure is waiting", result)
	}
}
