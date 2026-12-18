package strata

import "time"

type SourceObservation struct {
	Jobs            int64
	Failures        int64
	Scanned         int64
	Uploaded        int64
	ReclaimFailures int64
	LastSuccess     time.Time
	DurationSeconds float64
}
