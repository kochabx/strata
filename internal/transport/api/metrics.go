package api

import (
	"sync"

	"github.com/kochabx/strata/internal/strata"
	"github.com/prometheus/client_golang/prometheus"
)

type ObservationReader interface {
	ObservationSnapshot() (map[string]strata.SourceObservation, int64)
}

var runtimeDescriptors = map[string]*prometheus.Desc{
	"strata_audit_write_failures_total":             prometheus.NewDesc("strata_audit_write_failures_total", "Failed durable audit writes.", nil, nil),
	"strata_archive_jobs_total":                     prometheus.NewDesc("strata_archive_jobs_total", "Archive jobs by selected source; empty source means no explicit source selector.", []string{"source"}, nil),
	"strata_archive_job_failures_total":             prometheus.NewDesc("strata_archive_job_failures_total", "Failed archive jobs.", []string{"source"}, nil),
	"strata_archive_scanned_files_total":            prometheus.NewDesc("strata_archive_scanned_files_total", "Scanned archive candidates.", []string{"source"}, nil),
	"strata_archive_uploaded_files_total":           prometheus.NewDesc("strata_archive_uploaded_files_total", "Uploaded archive files.", []string{"source"}, nil),
	"strata_reclaim_failures_total":                 prometheus.NewDesc("strata_reclaim_failures_total", "Failed source reclaim operations.", []string{"source"}, nil),
	"strata_archive_last_success_timestamp_seconds": prometheus.NewDesc("strata_archive_last_success_timestamp_seconds", "Last successful archive job; zero means none this process.", []string{"source"}, nil),
	"strata_archive_duration_seconds_total":         prometheus.NewDesc("strata_archive_duration_seconds_total", "Total archive execution duration.", []string{"source"}, nil),
}

type runtimeCollector struct {
	extra    sync.Map
	reader   ObservationReader
	gauges   func() map[string]float64
	counters func() map[string]float64
}

func (c *runtimeCollector) Describe(ch chan<- *prometheus.Desc) {
	// Unchecked collector: configured source labels and gauge names are fixed by composition.
}

func (c *runtimeCollector) Collect(ch chan<- prometheus.Metric) {
	emit := func(desc *prometheus.Desc, value float64, kind prometheus.ValueType, source *string) {
		if source != nil {
			ch <- prometheus.MustNewConstMetric(desc, kind, value, *source)
			return
		}
		ch <- prometheus.MustNewConstMetric(desc, kind, value)
	}
	if c.reader != nil {
		sources, failures := c.reader.ObservationSnapshot()
		emit(runtimeDescriptors["strata_audit_write_failures_total"], float64(failures), prometheus.CounterValue, nil)
		for source, entry := range sources {
			emit(runtimeDescriptors["strata_archive_jobs_total"], float64(entry.Jobs), prometheus.CounterValue, &source)
			emit(runtimeDescriptors["strata_archive_job_failures_total"], float64(entry.Failures), prometheus.CounterValue, &source)
			emit(runtimeDescriptors["strata_archive_scanned_files_total"], float64(entry.Scanned), prometheus.CounterValue, &source)
			emit(runtimeDescriptors["strata_archive_uploaded_files_total"], float64(entry.Uploaded), prometheus.CounterValue, &source)
			emit(runtimeDescriptors["strata_reclaim_failures_total"], float64(entry.ReclaimFailures), prometheus.CounterValue, &source)
			last := float64(0)
			if !entry.LastSuccess.IsZero() {
				last = float64(entry.LastSuccess.Unix())
			}
			emit(runtimeDescriptors["strata_archive_last_success_timestamp_seconds"], last, prometheus.GaugeValue, &source)
			emit(runtimeDescriptors["strata_archive_duration_seconds_total"], entry.DurationSeconds, prometheus.CounterValue, &source)
		}
	}
	if c.counters != nil {
		for name, value := range c.counters() {
			emit(c.descriptor(name, "Strata query and cluster activity."), value, prometheus.CounterValue, nil)
		}
	}
	if c.gauges != nil {
		gauges := c.gauges()
		for name, value := range gauges {
			emit(c.descriptor(name, "Current Strata runtime state."), value, prometheus.GaugeValue, nil)
		}
	}
}

func (c *runtimeCollector) descriptor(name, help string) *prometheus.Desc {
	key := [2]string{name, help}
	if desc, ok := c.extra.Load(key); ok {
		return desc.(*prometheus.Desc)
	}
	desc, _ := c.extra.LoadOrStore(key, prometheus.NewDesc(name, help, nil, nil))
	return desc.(*prometheus.Desc)
}
