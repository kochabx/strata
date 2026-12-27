package ingest

import (
	"context"
	"errors"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestSubmitRejectsCanceledAdmission(t *testing.T) {
	service, err := newTestArchiveService(t, Config{}, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := service.Run(ctx, &Command{Trigger: strata.TriggerScheduled, Policy: strata.ScheduledPolicy()}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission=%v", err)
	}
}
