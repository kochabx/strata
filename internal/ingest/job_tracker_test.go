package ingest

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testProgress struct {
	Completed int
	Total     int
}

func TestTrackerDoesNotCompleteCanceledTask(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()

	task, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Start(task.ID()); err != nil {
		t.Fatal(err)
	}
	if err := tracker.Cancel(task.ID()); err != nil {
		t.Fatal(err)
	}
	if err := tracker.Complete(task.ID()); !errors.Is(err, errJobTransition) {
		t.Fatalf("Complete() error = %v, want %v", err, errJobNotFound)
	}

	if snapshot, err := tracker.Snapshot(task.ID()); err != nil || snapshot.FinishedAt == nil {
		t.Fatalf("jobSnapshot() error = %v, want %v", err, errJobNotFound)
	}
}

func TestTrackerDoesNotUpdateAfterTerminalState(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()

	task, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Update(task.ID(), func(progress *testProgress) { progress.Total++ }); err != nil {
		t.Fatal(err)
	}
	if err := tracker.Fail(task.ID(), nil); err != nil {
		t.Fatal(err)
	}
	if err := tracker.Update(task.ID(), func(progress *testProgress) { progress.Completed++ }); !errors.Is(err, errJobTransition) {
		t.Fatalf("Update() error = %v, want %v", err, errJobNotFound)
	}
}

func TestTrackerSnapshotContainsLifecycleAndProgress(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()

	task, err := tracker.Create(jobKindArchive, testProgress{Total: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Start(task.ID()); err != nil {
		t.Fatal(err)
	}
	if err := tracker.Update(task.ID(), func(progress *testProgress) { progress.Completed++ }); err != nil {
		t.Fatal(err)
	}
	snapshot, err := tracker.Snapshot(task.ID())
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.jobKind != jobKindArchive || snapshot.Status != JobRunning {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	if snapshot.Progress.Total != 2 || snapshot.Progress.Completed != 1 {
		t.Fatalf("progress = %+v", snapshot.Progress)
	}
	if snapshot.StartedAt == nil || snapshot.StartedAt.IsZero() {
		t.Fatalf("timestamps = started %v", snapshot.StartedAt)
	}
	if err := tracker.Complete(task.ID()); err != nil {
		t.Fatal(err)
	}
	if snapshot, err := tracker.Snapshot(task.ID()); err != nil || snapshot.FinishedAt == nil {
		t.Fatalf("jobSnapshot() error = %v, want %v", err, errJobNotFound)
	}
}

func TestTrackerReturnsNotFound(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()

	if err := tracker.Start("missing"); !errors.Is(err, errJobNotFound) {
		t.Fatalf("Start() error = %v, want %v", err, errJobNotFound)
	}
	if _, err := tracker.Snapshot("missing"); !errors.Is(err, errJobNotFound) {
		t.Fatalf("jobSnapshot() error = %v, want %v", err, errJobNotFound)
	}
}

func TestTrackerRejectsCreateAfterClose(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	tracker.Close()

	if _, err := tracker.Create(jobKindArchive, testProgress{}); !errors.Is(err, errJobTrackerClosed) {
		t.Fatalf("Create() error = %v, want %v", err, errJobTrackerClosed)
	}
}

func TestTrackerUsesInjectedClock(t *testing.T) {
	now := time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC)
	tracker := newJobTracker[testProgress](withJobClock(func() time.Time { return now }))
	defer tracker.Close()

	task, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Start(task.ID()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := tracker.Snapshot(task.ID())
	if err != nil {
		t.Fatal(err)
	}
	if !snapshot.CreatedAt.Equal(now) || snapshot.StartedAt == nil || !snapshot.StartedAt.Equal(now) {
		t.Fatalf("unexpected timestamps: created=%v started=%v", snapshot.CreatedAt, snapshot.StartedAt)
	}
	if err := tracker.Complete(task.ID()); err != nil {
		t.Fatal(err)
	}
}

func TestTrackerRetainsTerminalTask(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()

	task, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Start(task.ID()); err != nil {
		t.Fatal(err)
	}
	if err := tracker.Complete(task.ID()); err != nil {
		t.Fatal(err)
	}
	if snapshot, err := tracker.Snapshot(task.ID()); err != nil || snapshot.FinishedAt == nil {
		t.Fatalf("jobSnapshot() error = %v, want %v", err, errJobNotFound)
	}
}

func TestTrackerExpiresHistoryAndBoundsCapacity(t *testing.T) {
	now := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	tracker := newJobTracker[testProgress](withJobClock(func() time.Time { return now }), withJobRetention(time.Hour, 1))
	defer tracker.Close()
	first, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Fail(first.ID(), nil); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	second, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Fail(second.ID(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tracker.Snapshot(first.ID()); !errors.Is(err, errJobNotFound) {
		t.Fatalf("capacity eviction=%v", err)
	}
	snapshot, err := tracker.Snapshot(second.ID())
	if err != nil {
		t.Fatal(err)
	}
	*snapshot.FinishedAt = time.Time{}
	if current, err := tracker.Snapshot(second.ID()); err != nil || current.FinishedAt.IsZero() {
		t.Fatal("snapshot exposed internal timestamp")
	}
	now = now.Add(time.Hour)
	if _, err := tracker.Snapshot(second.ID()); !errors.Is(err, errJobNotFound) {
		t.Fatalf("TTL eviction=%v", err)
	}
}

func BenchmarkTrackerUpdate(b *testing.B) {
	for _, count := range []int{1, 64} {
		b.Run(fmt.Sprintf("tasks=%d", count), func(b *testing.B) {
			tracker := newJobTracker[testProgress]()
			defer tracker.Close()
			ids := make([]string, count)
			for i := range ids {
				task, err := tracker.Create(jobKindArchive, testProgress{})
				if err != nil {
					b.Fatal(err)
				}
				ids[i] = task.ID()
			}
			var worker atomic.Uint64
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				id := ids[int(worker.Add(1)-1)%len(ids)]
				for pb.Next() {
					if err := tracker.Update(id, func(p *testProgress) { p.Completed++ }); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func TestTrackerUpdatesIndependentTasksConcurrently(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()
	first, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- tracker.Update(first.ID(), func(p *testProgress) {
			close(started)
			<-release
			p.Completed++
		})
	}()
	<-started
	secondDone := make(chan error, 1)
	go func() { secondDone <- tracker.Update(second.ID(), func(p *testProgress) { p.Completed++ }) }()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("one task blocked progress updates for another task")
	}
	unblock.Do(func() { close(release) })
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
}

func TestTrackerConcurrentUpdatesPreserveCounts(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()
	const tasks, workers, updates = 4, 8, 1000
	ids := make([]string, tasks)
	var wg sync.WaitGroup
	for i := range ids {
		task, err := tracker.Create(jobKindArchive, testProgress{})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = task.ID()
		for range workers {
			wg.Go(func() {
				for range updates {
					if err := tracker.Update(task.ID(), func(p *testProgress) { p.Completed++ }); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
	}
	wg.Wait()
	for _, id := range ids {
		snapshot, err := tracker.Snapshot(id)
		if err != nil {
			t.Fatal(err)
		}
		if snapshot.Progress.Completed != workers*updates {
			t.Fatalf("progress=%d want=%d", snapshot.Progress.Completed, workers*updates)
		}
	}
}

func TestTrackerCloseWaitsForActiveUpdate(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	task, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	updated := make(chan error, 1)
	go func() {
		updated <- tracker.Update(task.ID(), func(p *testProgress) {
			close(started)
			<-release
			p.Completed++
		})
	}()
	<-started
	closed := make(chan struct{})
	go func() {
		tracker.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("tracker closed during an active update")
	case <-time.After(10 * time.Millisecond):
	}
	unblock.Do(func() { close(release) })
	if err := <-updated; err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("tracker did not close after update finished")
	}
	called := false
	if err := tracker.Update(task.ID(), func(*testProgress) { called = true }); !errors.Is(err, errJobTrackerClosed) || called {
		t.Fatalf("closed update=%v called=%v", err, called)
	}
}

func TestSnapshotCaptureTimesMatchDatabasePrecisionAndNeverRegress(t *testing.T) {
	tracker := newJobTracker[testProgress]()
	defer tracker.Close()
	job, err := tracker.Create(jobKindArchive, testProgress{})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate the wall clock moving backwards relative to the prior snapshot.
	previous := time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour)
	job.mu.Lock()
	job.snapshotAt = previous
	job.mu.Unlock()
	for range 100 {
		snapshot, err := tracker.Snapshot(job.ID())
		if err != nil {
			t.Fatal(err)
		}
		if !snapshot.CapturedAt.After(previous) || snapshot.CapturedAt.Nanosecond()%1000 != 0 {
			t.Fatalf("capture timestamp %v after %v", snapshot.CapturedAt, previous)
		}
		previous = snapshot.CapturedAt
	}
}
