package config

import (
	"context"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/strata"
	"github.com/robfig/cron/v3"
)

// Schedule defines built-in tasks with shared controls and task-specific options.
type Schedule struct {
	Push TaskSchedule `json:"push"`
	Disk DiskSchedule `json:"disk"`
}

// TaskSchedule contains the common controls for every periodic task.
type TaskSchedule struct {
	Enabled  bool   `json:"enabled"`
	Interval string `json:"interval" validate:"required_if=Enabled true"`
}

// DiskSchedule extends the common controls with disk-pressure archival options.
type DiskSchedule struct {
	TaskSchedule
	Threshold float64 `json:"threshold" default:"80" validate:"gt=0,lt=100"`
}

// Archive controls shared execution resources and the built-in triggers, not
// per-source policy.
type Archive struct {
	Schedule Schedule `json:"schedule"`

	ShutdownTimeout time.Duration  `json:"shutdownTimeout" default:"30s" validate:"min=0"`
	Timeout         time.Duration  `json:"timeout" default:"1h" validate:"min=0"`
	Limits          Limits         `json:"limits"`
	Workers         ArchiveWorkers `json:"workers"`
}

func (a Archive) validate() error {
	for _, task := range []struct {
		name     string
		schedule TaskSchedule
	}{{"push", a.Schedule.Push}, {"disk", a.Schedule.Disk.TaskSchedule}} {
		if task.schedule.Enabled {
			if _, err := cron.ParseStandard(task.schedule.Interval); err != nil {
				return fmt.Errorf("%w: archive.schedule.%s.interval: %v", strata.ErrInvalidInput, task.name, err)
			}
		}
	}
	return nil
}

type ArchiveWorkers struct {
	Process int `json:"process" default:"1" validate:"gt=0"`
	Upload  int `json:"upload" default:"1" validate:"gt=0"`
}

// Limits controls aggregate push throughput. Zero disables limits.
type Limits struct {
	ReadBytesPerSecond   ByteSize `json:"readBytesPerSecond" validate:"min=0"`
	UploadBytesPerSecond ByteSize `json:"uploadBytesPerSecond" validate:"min=0"`
}

// Restore defines defaults for restore requests.
type Restore struct {
	Durable      bool          `json:"durable"`
	Mode         string        `json:"mode" default:"latest" validate:"oneof=latest merge"`
	MaxTempBytes ByteSize      `json:"maxTempBytes" validate:"min=0"`
	MinFreeBytes ByteSize      `json:"minFreeBytes" default:"1GiB" validate:"min=0"`
	Existing     string        `json:"existing" default:"overwrite" validate:"omitempty,oneof=fail overwrite skip"`
	Decompress   *bool         `json:"decompress" default:"true"`
	Workers      int           `json:"workers" default:"1" validate:"gt=0"`
	Timeout      time.Duration `json:"timeout" default:"1h" validate:"min=0"`
	Output       string        `json:"output" default:".strata"`
}

// DecompressEnabled defaults to true when unset.
func (r Restore) DecompressEnabled() bool { return r.Decompress == nil || *r.Decompress }

type ArchiveSettings struct {
	Sources  []Source `json:"sources" validate:"required,min=1,dive"`
	Archive  Archive  `json:"archive"`
	Database Database `json:"database"`
	Storage  Storage  `json:"storage"`
	Log      Log      `json:"log"`
}

func (c *ArchiveSettings) Validate(context.Context) error {
	if err := c.Archive.validate(); err != nil {
		return err
	}
	return validateSources(c.Sources)
}

func LoadArchive(ctx context.Context, path string) (*ArchiveSettings, error) {
	return loadConfig[ArchiveSettings](ctx, path)
}

type RestoreSettings struct {
	Restore  Restore  `json:"restore"`
	Database Database `json:"database"`
	Storage  Storage  `json:"storage"`
	Log      Log      `json:"log"`
}

func LoadRestore(ctx context.Context, path string) (*RestoreSettings, error) {
	return loadConfig[RestoreSettings](ctx, path)
}
