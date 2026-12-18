package scheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type testTask struct {
	name     string
	schedule TaskSchedule
	run      func(context.Context) error
}

func (t testTask) Name() string           { return t.name }
func (t testTask) Schedule() TaskSchedule { return t.schedule }

func (t testTask) Run(ctx context.Context) error {
	if t.run != nil {
		return t.run(ctx)
	}
	return nil
}

func TestIndependentTaskRegistration(t *testing.T) {
	for _, tc := range []struct {
		name       string
		push, disk bool
		want       int
	}{
		{name: "both disabled"},
		{name: "push only", push: true, want: 1},
		{name: "disk only", disk: true, want: 1},
		{name: "both enabled", push: true, disk: true, want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disk, err := NewDiskTask(nil, DiskConfig{Schedule: TaskSchedule{Enabled: tc.disk, Interval: "@every 10m"}, Threshold: 80})
			if err != nil {
				t.Fatal(err)
			}
			s := New(Config{Tasks: []Task{
				NewPushTask(nil, PushConfig{
					Schedule: TaskSchedule{Enabled: tc.push, Interval: "@every 1h"},
				}),
				disk,
			}})
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Stop(context.Background()) })
			if got := len(s.cron.Entries()); got != tc.want {
				t.Fatalf("registered %d tasks, want %d", got, tc.want)
			}
		})
	}
}

func TestTaskValidationBeforeRegistration(t *testing.T) {
	valid := testTask{
		name:     "first",
		schedule: TaskSchedule{Enabled: true, Interval: "@every 1h"},
	}
	for _, tc := range []struct {
		name string
		task Task
	}{
		{name: "nil task"},
		{name: "empty name", task: testTask{}},
		{name: "duplicate name", task: valid},
		{
			name: "invalid interval",
			task: testTask{
				name:     "second",
				schedule: TaskSchedule{Enabled: true, Interval: "invalid"},
			},
		},
		{
			name: "empty interval",
			task: testTask{
				name:     "second",
				schedule: TaskSchedule{Enabled: true},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := New(Config{Tasks: []Task{valid, tc.task}})
			if err := s.Start(context.Background()); err == nil {
				t.Fatal("expected validation error")
			}
			if len(s.cron.Entries()) != 0 {
				t.Fatal("partially registered tasks after validation failure")
			}
		})
	}
}

func TestDisabledTaskDoesNotParseSchedule(t *testing.T) {
	s := New(Config{Tasks: []Task{
		testTask{
			name:     "disabled",
			schedule: TaskSchedule{Interval: "invalid"},
		},
	}})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(context.Background())
	if len(s.cron.Entries()) != 0 {
		t.Fatal("registered disabled task")
	}
}

func TestNewTaskRunsWithStartContext(t *testing.T) {
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "task-context")
	var received context.Context
	s := New(Config{Tasks: []Task{testTask{
		name:     "new-task",
		schedule: TaskSchedule{Enabled: true, Interval: "@every 1h"},
		run: func(ctx context.Context) error {
			received = ctx
			return nil
		},
	}}})
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(context.Background())
	s.cron.Entries()[0].Job.Run()
	if received == nil || received.Value(contextKey{}) != "task-context" {
		t.Fatal("task did not receive start context")
	}
}

func TestRunningTaskSkipsOverlappingInvocation(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	s := New(Config{Tasks: []Task{testTask{
		name:     "blocking",
		schedule: TaskSchedule{Enabled: true, Interval: "@every 1h"},
		run: func(context.Context) error {
			started <- struct{}{}
			<-release
			return nil
		},
	}}})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(context.Background())
	job := s.cron.Entries()[0].WrappedJob
	firstDone := make(chan struct{})
	go func() {
		job.Run()
		close(firstDone)
	}()
	<-started
	overlapDone := make(chan struct{})
	go func() {
		job.Run()
		close(overlapDone)
	}()
	select {
	case <-overlapDone:
	case <-time.After(time.Second):
		close(release)
		<-firstDone
		t.Fatal("overlapping invocation queued instead of skipping")
	}
	close(release)
	<-firstDone
	select {
	case <-started:
		t.Fatal("overlapping task executed")
	default:
	}
	job.Run()
	<-started
}

func TestStartRejectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := New(Config{Tasks: []Task{testTask{name: "canceled", schedule: TaskSchedule{Enabled: true, Interval: "@every 1h"}}}})
	if err := s.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v; want context.Canceled", err)
	}
	if len(s.cron.Entries()) != 0 {
		t.Fatal("tasks registered despite canceled start context")
	}
}

func TestTaskOutlivesStartContextUntilStop(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan struct{})
	exited := make(chan error, 1)
	s := New(Config{Tasks: []Task{testTask{name: "long", schedule: TaskSchedule{Enabled: true, Interval: "@every 1h"}, run: func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		exited <- ctx.Err()
		return nil
	}}}})
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	go s.cron.Entries()[0].Job.Run()
	<-started
	select {
	case <-exited:
		t.Fatal("canceling the start context canceled the running task")
	case <-time.After(50 * time.Millisecond):
	}
	stopCtx, stopCancel := context.WithTimeout(t.Context(), time.Second)
	defer stopCancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("task exit = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not cancel the running task")
	}
}

func TestSchedulerRunsOnIntervalAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runs := make(chan struct{}, 10)
		s := New(Config{Tasks: []Task{testTask{name: "tick", schedule: TaskSchedule{Enabled: true, Interval: "@every 1m"}, run: func(ctx context.Context) error {
			runs <- struct{}{}
			return nil
		}}}})
		if err := s.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3*time.Minute + time.Second)
		synctest.Wait()
		if got := len(runs); got != 3 {
			t.Fatalf("runs=%d, want 3", got)
		}
		if err := s.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if got := len(runs); got != 3 {
			t.Fatalf("ran after Stop: %d", got)
		}
	})
}
