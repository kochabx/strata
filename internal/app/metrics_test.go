package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestRuntimeMetricsRetainsLastSuccessfulSnapshot(t *testing.T) {
	fail := false
	m := &metricSampler{
		collect: func(context.Context) (map[string]float64, error) {
			if fail {
				return map[string]float64{"value": 99}, errors.New("unavailable")
			}
			return map[string]float64{"value": 3}, nil
		},
	}
	m.refresh(context.Background())
	first := m.Snapshot()
	first["value"] = 50
	fail = true
	m.refresh(context.Background())
	got := m.Snapshot()
	if got["value"] != 3 || got["collection_success"] != 0 || got["last_success_timestamp_seconds"] == 0 {
		t.Fatalf("snapshot: %v", got)
	}
}

func TestRuntimeMetricsScrapesDoNotWaitForCollection(t *testing.T) {
	started := make(chan struct{})
	m := &metricSampler{
		collect: func(ctx context.Context) (map[string]float64, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-started
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { _ = m.Snapshot() })
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("scrapes blocked on collection")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := m.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDependencyMetricsRefreshIndependently(t *testing.T) {
	blocked := make(chan struct{})
	released := make(chan struct{})
	disk := &metricSampler{
		collect: func(ctx context.Context) (map[string]float64, error) {
			close(blocked)
			<-released // Simulate a filesystem call that does not obey context.
			return nil, errors.New("disk unavailable")
		},
	}
	database := &metricSampler{
		collect: func(context.Context) (map[string]float64, error) {
			return map[string]float64{"strata_pending_archives": 7}, nil
		},
	}
	metrics := &runtimeMetrics{groups: map[string]*metricSampler{"disk": disk, "database": database}}
	if err := metrics.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(released)
		if err := metrics.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	<-blocked
	// Exercise a refresh while the unrelated sampler is blocked.
	database.refresh(context.Background())
	got := metrics.Snapshot()
	if got["strata_pending_archives"] != 7 || got["strata_runtime_database_collection_success"] != 1 || got["strata_runtime_disk_collection_success"] != 0 {
		t.Fatalf("snapshot=%v", got)
	}
	for _, key := range []string{
		"strata_runtime_collection_success",
		"strata_runtime_collection_timestamp_seconds",
		"strata_runtime_last_success_timestamp_seconds",
	} {
		if _, exists := got[key]; exists {
			t.Fatalf("obsolete aggregate metric emitted: %s", key)
		}
	}
}

func TestSamplerRejectsCanceledStartContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	sampler := &metricSampler{collect: func(context.Context) (map[string]float64, error) {
		t.Error("collected after cancellation")
		return nil, nil
	}}
	if err := sampler.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v; want context.Canceled", err)
	}
	if err := sampler.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestSamplerOutlivesStartContextUntilStop(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	collected := make(chan struct{}, 1)
	var loopCtx context.Context
	var mu sync.Mutex
	sampler := &metricSampler{collect: func(c context.Context) (map[string]float64, error) {
		mu.Lock()
		loopCtx = c
		mu.Unlock()
		select {
		case collected <- struct{}{}:
		default:
		}
		return nil, nil
	}}
	if err := sampler.Start(ctx); err != nil {
		t.Fatal(err)
	}
	<-collected
	cancel()
	select {
	case <-sampler.done:
		t.Fatal("canceling the start context stopped the sampler")
	case <-time.After(50 * time.Millisecond):
	}
	done, cancelWait := context.WithTimeout(t.Context(), time.Second)
	defer cancelWait()
	if err := sampler.Stop(done); err != nil {
		t.Fatal("sampler did not stop:", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if loopCtx.Err() == nil {
		t.Fatal("Stop did not cancel the collection context")
	}
}
