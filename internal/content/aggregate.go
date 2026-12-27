package content

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"github.com/kochabx/strata/internal/strata"
)

// Aggregator is a bounded streaming Monoid for grouped log counts.
type Aggregator struct {
	keys            []string
	maxGroups       int
	includeSample   bool
	buckets         map[string]*aggBucket
	totalMatched    int64
	otherCount      int64
	groupsTruncated bool
}

type aggBucket struct {
	values []string
	count  int64
	files  int
	sample string
}

// NewAggregator creates a bounded Aggregator with keys and maxGroups cap.
func NewAggregator(keys []string, maxGroups int, includeSample bool) *Aggregator {
	if maxGroups <= 0 {
		maxGroups = strata.DefaultMaxGroups
	}
	maxGroups = min(maxGroups, strata.MaxGroupsLimit)
	return &Aggregator{
		keys:          slices.Clone(keys),
		maxGroups:     maxGroups,
		includeSample: includeSample,
		buckets:       make(map[string]*aggBucket),
	}
}

func encodeGroupKey(values []string) string {
	if len(values) == 1 {
		return values[0]
	}
	var b strings.Builder
	size := 0
	for _, v := range values {
		size += len(v) + 4
	}
	b.Grow(size)
	for _, v := range values {
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte(':')
		b.WriteString(v)
	}
	return b.String()
}

// TotalMatched returns the running count of matched lines without copying or sorting buckets.
func (a *Aggregator) TotalMatched() int64 {
	return a.totalMatched
}

// Add records one matching line under values.
func (a *Aggregator) Add(values []string, sample string) {
	a.totalMatched++
	k := encodeGroupKey(values)
	if b, ok := a.buckets[k]; ok {
		b.count++
		if a.includeSample && b.sample == "" && sample != "" {
			b.sample = sample
		}
		return
	}
	if len(a.buckets) >= a.maxGroups {
		a.otherCount++
		a.groupsTruncated = true
		return
	}
	stored := slices.Clone(values)
	var keptSample string
	if a.includeSample {
		keptSample = sample
	}
	a.buckets[k] = &aggBucket{
		values: stored,
		count:  1,
		files:  1,
		sample: keptSample,
	}
}

// Merge combines a child ScanAggregate (from a single file or a node) into a.
func (a *Aggregator) Merge(other strata.ScanAggregate) {
	a.totalMatched += other.TotalMatched
	a.otherCount += other.OtherCount
	if other.GroupsTruncated {
		a.groupsTruncated = true
	}
	for _, ob := range other.Buckets {
		values := ob.Values
		if len(values) == 0 && len(a.keys) > 0 {
			values = make([]string, len(a.keys))
			for i, key := range a.keys {
				values[i] = ob.Key[key]
			}
		}
		files := max(ob.Files, 1)
		k := encodeGroupKey(values)
		if b, ok := a.buckets[k]; ok {
			b.count += ob.Count
			b.files += files
			if a.includeSample && b.sample == "" && ob.Sample != "" {
				b.sample = ob.Sample
			}
			continue
		}
		a.buckets[k] = &aggBucket{
			values: slices.Clone(values),
			count:  ob.Count,
			files:  files,
			sample: ob.Sample,
		}
	}
	a.enforceCap()
}

func (a *Aggregator) enforceCap() {
	if len(a.buckets) <= a.maxGroups {
		return
	}
	type entry struct {
		key    string
		bucket *aggBucket
	}
	all := make([]entry, 0, len(a.buckets))
	for k, b := range a.buckets {
		all = append(all, entry{key: k, bucket: b})
	}
	slices.SortFunc(all, func(x, y entry) int {
		return cmp.Or(cmp.Compare(y.bucket.count, x.bucket.count), cmp.Compare(x.key, y.key))
	})
	for _, dropped := range all[a.maxGroups:] {
		a.otherCount += dropped.bucket.count
		delete(a.buckets, dropped.key)
	}
	a.groupsTruncated = true
}

// Snapshot returns the sorted Top-N ScanAggregate (all buckets if topN <= 0).
func (a *Aggregator) Snapshot(topN int) strata.ScanAggregate {
	all := make([]*aggBucket, 0, len(a.buckets))
	for _, b := range a.buckets {
		all = append(all, b)
	}
	slices.SortFunc(all, func(x, y *aggBucket) int {
		return cmp.Or(cmp.Compare(y.count, x.count), slices.Compare(x.values, y.values))
	})
	if topN > 0 && len(all) > topN {
		all = all[:topN]
	}
	buckets := make([]strata.AggregateBucket, len(all))
	for i, b := range all {
		keyMap := make(map[string]string, len(a.keys))
		for idx, name := range a.keys {
			if idx < len(b.values) {
				keyMap[name] = b.values[idx]
			}
		}
		var share float64
		if a.totalMatched > 0 {
			share = float64(b.count) / float64(a.totalMatched)
		}
		buckets[i] = strata.AggregateBucket{
			Key:    keyMap,
			Values: slices.Clone(b.values),
			Count:  b.count,
			Files:  b.files,
			Share:  share,
			Sample: b.sample,
		}
	}
	return strata.ScanAggregate{
		Keys:            slices.Clone(a.keys),
		Buckets:         buckets,
		TotalMatched:    a.totalMatched,
		OtherCount:      a.otherCount,
		GroupsTruncated: a.groupsTruncated,
	}
}
