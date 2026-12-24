package ingest

import (
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// Observations contains only configured-source labels; file paths and UUIDs never
// become metric labels. HTTP exposes snapshots without binding use cases to Prometheus.
type Observations struct {
	mu            sync.RWMutex
	sources       map[string]strata.SourceObservation
	auditFailures int64
	diskChecks    atomic.Int64
}

func NewObservations(sources []strata.SourceConfig) *Observations {
	o := &Observations{sources: map[string]strata.SourceObservation{"": {}}}
	for _, source := range sources {
		o.sources[source.Name] = strata.SourceObservation{}
	}
	return o
}

func (o *Observations) auditFailure() {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.auditFailures++
}

func (o *Observations) record(source string, stats strata.Stats, duration time.Duration, err error) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	entry, ok := o.sources[source]
	if !ok {
		return
	}
	entry.Jobs++
	entry.Scanned += stats.Scanned
	entry.Uploaded += stats.Pushed
	entry.ReclaimFailures += stats.Reclaim.Failed
	entry.DurationSeconds += duration.Seconds()
	if err != nil {
		entry.Failures++
	} else {
		entry.LastSuccess = time.Now().UTC()
	}
	o.sources[source] = entry
}

func (s *Service) ObservationSnapshot() (map[string]strata.SourceObservation, int64) {
	o := s.observations
	o.mu.RLock()
	defer o.mu.RUnlock()
	result := make(map[string]strata.SourceObservation, len(o.sources))
	maps.Copy(result, o.sources)
	return result, o.auditFailures
}

func (s *Service) DiskChecks() int64 {
	return s.observations.diskChecks.Load()
}
