package ingest

import (
	"context"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// keepLease owns its renewal goroutine. The caller cancels ctx and waits for
// done before releasing a reservation, so renewal and release cannot race.
func keepLease(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	interval time.Duration,
	renew func(context.Context) error,
) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				renewCtx, stop := context.WithTimeout(ctx, strata.ArchiveLeaseRenewTimeout)
				err := renew(renewCtx)
				stop()
				if err != nil {
					cancel(fmt.Errorf("renew archive lease: %w", err))
					return
				}
			}
		}
	}()
	return done
}
