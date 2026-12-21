package scheduler

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/strata"
)

type diskFake struct {
	calls int
	run   func() (*strata.Summary, error)
}

func (f *diskFake) Run(context.Context, *ingest.Command) (*strata.Summary, error) {
	f.calls++
	return f.run()
}
func testDiskTask(f *diskFake) *DiskTask {
	task, err := NewDiskTask(f, DiskConfig{Sources: []strata.SourceConfig{{Name: "logs", Path: "/logs"}}, Threshold: 80})
	if err != nil {
		panic(err)
	}
	return task
}

func TestDiskTaskHysteresisAndActualSpaceGain(t *testing.T) {
	percent, available := 85.0, uint64(100)
	f := &diskFake{run: func() (*strata.Summary, error) {
		before := available
		percent = 69
		available += 10
		return &strata.Summary{Stats: strata.Stats{Deleted: 1}, Disk: &strata.DiskReclaimResult{AvailableBefore: before}}, nil
	}}
	task := testDiskTask(f)
	task.diskUsage = func(string) (*strata.DiskUsage, error) {
		return &strata.DiskUsage{UsedPercent: percent, Available: available}, nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.calls != 1 || task.states["logs"].pressured {
		t.Fatalf("calls=%d state=%+v", f.calls, task.states["logs"])
	}
	percent = 75 // Below high watermark, no new pressure cycle.
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.calls != 1 {
		t.Fatal("restarted below high watermark")
	}
}

func TestDiskTaskStalledReclaimAlertsAndResumesBelowHighWatermark(t *testing.T) {
	percent, available := 85.0, uint64(100)
	f := &diskFake{run: func() (*strata.Summary, error) {
		return &strata.Summary{Disk: &strata.DiskReclaimResult{AvailableBefore: available}}, nil
	}}
	task := testDiskTask(f)
	task.diskUsage = func(string) (*strata.DiskUsage, error) {
		return &strata.DiskUsage{UsedPercent: percent, Available: available}, nil
	}
	if err := task.Run(t.Context()); !errors.Is(err, ErrDiskReclaimStalled) {
		t.Fatal(err)
	}
	percent = 75 // Still above low watermark: pressure is latched across runs.
	if err := task.Run(t.Context()); !errors.Is(err, ErrDiskReclaimStalled) {
		t.Fatalf("stalled result=%v", err)
	}
	if !task.states["logs"].pressured || f.calls != 2 {
		t.Fatalf("state=%+v", f)
	}
	percent = 69
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if task.states["logs"].pressured || f.calls != 2 {
		t.Fatalf("pressure did not reset: %+v", f)
	}
}

func TestDiskTaskRunsOnceAndCollectsSourceFailures(t *testing.T) {
	available := uint64(100)
	f := &diskFake{run: func() (*strata.Summary, error) {
		before := available
		available++
		return &strata.Summary{Disk: &strata.DiskReclaimResult{AvailableBefore: before}}, nil
	}}
	task := testDiskTask(f)
	task.sources = append([]strata.SourceConfig{{Name: "bad", Path: "/bad"}}, task.sources...)
	task.diskUsage = func(path string) (*strata.DiskUsage, error) {
		if path == "/bad" {
			return nil, errors.New("statfs failed")
		}
		return &strata.DiskUsage{UsedPercent: 85, Available: available}, nil
	}
	if err := task.Run(t.Context()); err == nil {
		t.Fatal("source failure lost")
	}
	if f.calls != 1 || !task.states["logs"].pressured {
		t.Fatalf("cleanup repeated or later source skipped: %+v", f)
	}
}

func TestDiskTaskUsesWorkerBaselineAndSkipsRecoveredTask(t *testing.T) {
	var logs bytes.Buffer
	previous := log.Default()
	log.SetDefault(log.New(log.WithWriter(&logs), log.WithNoColor(true)))
	t.Cleanup(func() { log.SetDefault(previous) })
	available, percent := uint64(100), 85.0
	f := &diskFake{run: func() (*strata.Summary, error) {
		// Earlier queued work freed 100 bytes; this task itself freed only 10.
		available, percent = 210, 69
		return &strata.Summary{Disk: &strata.DiskReclaimResult{AvailableBefore: 200}}, nil
	}}
	task := testDiskTask(f)
	task.diskUsage = func(string) (*strata.DiskUsage, error) {
		return &strata.DiskUsage{UsedPercent: percent, Available: available}, nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.calls != 1 || !strings.Contains(logs.String(), "available_gain_bytes=10") {
		t.Fatalf("execution baseline log=%s calls=%d", logs.String(), f.calls)
	}
	available, percent = 100, 85
	f.run = func() (*strata.Summary, error) {
		available, percent = 500, 65
		return &strata.Summary{Disk: &strata.DiskReclaimResult{Skipped: true, AvailableBefore: 500, UsedPercentBefore: 65}}, nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.calls != 2 || task.states["logs"].pressured {
		t.Fatalf("recovered state=%+v", f)
	}
}
