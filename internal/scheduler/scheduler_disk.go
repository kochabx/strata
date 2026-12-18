package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/strata"
)

var ErrDiskReclaimStalled = errors.New("disk pressure remains without available-space gain")

type DiskConfig struct {
	Schedule  TaskSchedule
	Sources   []strata.SourceConfig
	Threshold float64
	DiskUsage strata.DiskUsageReader
}

type archiveRunner interface {
	Run(context.Context, *ingest.Command) (*ingest.Summary, error)
}

type diskPressureState struct {
	pressured bool
}

// DiskTask latches pressure until the low watermark and runs one complete cleanup.
type DiskTask struct {
	archiveService archiveRunner
	sources        []strata.SourceConfig
	threshold      float64
	lowThreshold   float64
	schedule       TaskSchedule

	mu     sync.Mutex
	states map[string]diskPressureState

	diskUsage strata.DiskUsageReader
}

func NewDiskTask(service archiveRunner, cfg DiskConfig) (*DiskTask, error) {
	if !(cfg.Threshold > 0 && cfg.Threshold < 100) {
		return nil, fmt.Errorf("disk threshold must be between 0 and 100")
	}
	return &DiskTask{
		archiveService: service,
		sources:        cfg.Sources,
		threshold:      cfg.Threshold,
		lowThreshold:   math.Max(cfg.Threshold-10, cfg.Threshold/2),
		schedule:       cfg.Schedule,
		states:         make(map[string]diskPressureState),
		diskUsage:      cfg.DiskUsage,
	}, nil
}

func (*DiskTask) Name() string             { return "disk" }
func (t *DiskTask) Schedule() TaskSchedule { return t.schedule }

func (t *DiskTask) Run(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var errs []error
	for _, source := range t.sources {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		if err := t.detectSourceDiskUsage(ctx, source); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (t *DiskTask) detectSourceDiskUsage(ctx context.Context, source strata.SourceConfig) error {
	if t.diskUsage == nil {
		return errors.New("disk usage reader is not configured")
	}
	usage, err := t.diskUsage(source.Path)
	if err != nil {
		return fmt.Errorf("get disk usage for %q: %w", source.Path, err)
	}
	state := t.states[source.Name]
	if usage.UsedPercent > t.threshold {
		state.pressured = true
	}
	if usage.UsedPercent <= t.lowThreshold {
		state = diskPressureState{}
	}
	log.Debug("Current disk usage",
		"source", source.Name,
		"available", strata.FormatSize(int64(usage.Available)),
		"usedPercent", usage.UsedPercent,
		"threshold", t.threshold,
		"lowThreshold", t.lowThreshold,
	)
	defer func() {
		t.states[source.Name] = state
	}()
	if !state.pressured {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	summary, err := t.archiveService.Run(ctx, &ingest.Command{
		Mode:             strata.ArchiveModeDiskPressure,
		SourceName:       source.Name,
		DiskLowWatermark: t.lowThreshold,
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("archive source %q: %w", source.Name, err)
	}
	if summary == nil || summary.Disk == nil {
		return fmt.Errorf("archive source %q: disk execution result is missing", source.Name)
	}
	usage, err = t.diskUsage(source.Path)
	if err != nil {
		return fmt.Errorf("measure disk after reclaim: %w", err)
	}
	if summary.Disk.Skipped {
		state.pressured = usage.UsedPercent > t.lowThreshold
		return nil
	}
	before := summary.Disk.AvailableBefore
	gain := uint64(0)
	if usage.Available > before {
		gain = usage.Available - before
	}
	deleted := summary.Stats.Deleted
	log.Info("Disk reclaim completed",
		"source", source.Name,
		"available_gain_bytes", gain,
		"deleted_files", deleted,
		"usedPercent", usage.UsedPercent,
	)
	if usage.UsedPercent <= t.lowThreshold {
		state = diskPressureState{}
		return nil
	}
	if gain == 0 && deleted == 0 {
		log.Warn("Disk reclaim made no available-space progress; check removal failures, retention rules and open deleted files",
			"source", source.Name,
			"usedPercent", usage.UsedPercent,
		)
		return fmt.Errorf("archive source %q: %w", source.Name, ErrDiskReclaimStalled)
	}

	return nil
}
