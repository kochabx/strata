package app

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/storage/postgres"
)

func diskGauges(sources []config.Source) func(context.Context) (map[string]float64, error) {
	return func(ctx context.Context) (map[string]float64, error) {
		values := map[string]float64{}
		if len(sources) == 0 {
			return values, nil
		}
		type diskResult struct {
			avail uint64
			err   error
		}
		results := make([]diskResult, len(sources))
		var wg sync.WaitGroup
		for i, source := range sources {
			wg.Go(func() {
				if err := ctx.Err(); err != nil {
					results[i].err = err
					return
				}
				disk, err := fs.GetDiskUsage(source.Path)
				if err != nil {
					results[i].err = fmt.Errorf("source disk: %w", err)
					return
				}
				results[i].avail = disk.Available
			})
		}
		wg.Wait()
		// Minimum available bytes across source volumes avoids path-valued labels.
		var available uint64
		for i, r := range results {
			if r.err != nil {
				return values, r.err
			}
			if i == 0 || r.avail < available {
				available = r.avail
			}
		}
		values["strata_source_min_available_bytes"] = float64(available)
		return values, nil
	}
}

// Each dependency owns a serial refresh loop; HTTP scrapes only read snapshots.
type metricSampler struct {
	mu      sync.RWMutex
	values  map[string]float64
	collect func(context.Context) (map[string]float64, error)
	cancel  context.CancelFunc
	done    chan struct{}
}

func (m *metricSampler) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done != nil {
		return nil
	}
	// The loop outlives the startup context; only Stop cancels it.
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	m.cancel, m.done = cancel, done
	go func() {
		defer close(done)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			if runCtx.Err() != nil {
				return
			}
			m.refresh(runCtx)
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return nil
}

func (m *metricSampler) refresh(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	values, err := m.collect(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.values == nil {
		m.values = map[string]float64{}
	}
	m.values["collection_success"] = 0
	m.values["collection_timestamp_seconds"] = float64(time.Now().Unix())
	if err == nil {
		maps.Copy(m.values, values)
		m.values["collection_success"] = 1
		m.values["last_success_timestamp_seconds"] = float64(time.Now().Unix())
	} else {
		log.Default().Slog().Warn("runtime metric collection failed", "error", err)
	}
}

func (m *metricSampler) Snapshot() map[string]float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	values := map[string]float64{
		"collection_success":             0,
		"collection_timestamp_seconds":   0,
		"last_success_timestamp_seconds": 0,
	}
	maps.Copy(values, m.values)
	return values
}

func (m *metricSampler) Stop(ctx context.Context) error {
	m.mu.Lock()
	cancel, done := m.cancel, m.done
	m.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runtimeMetrics exposes independent disk and database sampling results.
type runtimeMetrics struct {
	groups map[string]*metricSampler
}

// provideRuntimeMetrics samples source disks (when the role has sources) and
// database backlog gauges.
func provideRuntimeMetrics(sources []config.Source, repo *postgres.Repository) *runtimeMetrics {
	groups := map[string]*metricSampler{}
	if repo != nil {
		groups["database"] = &metricSampler{collect: repo.RuntimeGauges}
	}
	if len(sources) > 0 {
		groups["disk"] = &metricSampler{collect: diskGauges(sources)}
	}
	return &runtimeMetrics{groups: groups}
}

func (m *runtimeMetrics) Start(ctx context.Context) error {
	for _, group := range m.groups {
		if err := group.Start(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (m *runtimeMetrics) Snapshot() map[string]float64 {
	result := map[string]float64{}
	for name, group := range m.groups {
		snapshot := group.Snapshot()
		for key, value := range snapshot {
			switch key {
			case "collection_success", "collection_timestamp_seconds", "last_success_timestamp_seconds":
				result["strata_runtime_"+name+"_"+key] = value
			default:
				result[key] = value
			}
		}
	}
	return result
}

func (m *runtimeMetrics) Stop(ctx context.Context) error {
	for _, group := range m.groups {
		group.mu.Lock()
		cancel := group.cancel
		group.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	}
	var err error
	for _, group := range m.groups {
		err = errors.Join(err, group.Stop(ctx))
	}
	return err
}
