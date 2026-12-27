package scheduler

import (
	"context"
	"github.com/kochabx/strata/internal/ingest"

	"github.com/kochabx/strata/internal/strata"
)

// PushConfig contains the settings used by periodic archival.
type PushConfig struct {
	Schedule TaskSchedule
}

// PushTask waits for its periodic archive so cron can skip overlapping ticks.
type PushTask struct {
	archiveService archiveRunner
	schedule       TaskSchedule
}

func NewPushTask(service archiveRunner, config PushConfig) *PushTask {
	return &PushTask{
		archiveService: service,
		schedule:       config.Schedule,
	}
}

func (*PushTask) Name() string { return "push" }

func (t *PushTask) Schedule() TaskSchedule { return t.schedule }

func (t *PushTask) Run(ctx context.Context) error {
	_, err := t.archiveService.Run(ctx, &ingest.Command{
		Trigger: strata.TriggerScheduled,
		Policy:  strata.ScheduledPolicy(),
	})
	return err
}
