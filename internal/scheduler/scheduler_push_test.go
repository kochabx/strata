package scheduler

import (
	"context"
	"errors"
	"github.com/kochabx/strata/internal/ingest"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type periodicArchiveFake struct {
	started chan strata.ArchiveTrigger
	release chan struct{}
	err     error
}

func (f *periodicArchiveFake) Run(ctx context.Context, command *ingest.Command) (*strata.Summary, error) {
	f.started <- command.Trigger
	select {
	case <-f.release:
		return &strata.Summary{}, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestPeriodicArchiveSkipsTicksUntilItsArchiveCompletes(t *testing.T) {
	failure := errors.New("archive failed")
	fake := &periodicArchiveFake{started: make(chan strata.ArchiveTrigger, 2), release: make(chan struct{}), err: failure}
	task := NewPushTask(fake, PushConfig{Schedule: TaskSchedule{Enabled: true, Interval: "@every 1h"}})
	scheduler := New(Config{Tasks: []Task{task}})
	if err := scheduler.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer scheduler.Stop(context.Background())
	job := scheduler.cron.Entries()[0].WrappedJob
	finished := make(chan struct{})
	go func() { job.Run(); close(finished) }()
	select {
	case mode := <-fake.started:
		if mode != strata.TriggerScheduled {
			t.Fatalf("trigger=%s", mode)
		}
	case <-time.After(time.Second):
		t.Fatal("periodic archive did not start")
	}
	overlap := make(chan struct{})
	go func() { job.Run(); close(overlap) }()
	select {
	case <-overlap:
	case <-time.After(time.Second):
		close(fake.release)
		t.Fatal("overlapping tick blocked instead of skipping")
	}
	select {
	case mode := <-fake.started:
		t.Fatalf("duplicate archive queued: %s", mode)
	default:
	}
	close(fake.release)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("periodic task did not finish")
	}
	if err := task.Run(t.Context()); !errors.Is(err, failure) {
		t.Fatalf("archive failure lost: %v", err)
	}
}
