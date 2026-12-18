package ingest

import "github.com/kochabx/strata/internal/strata"

// Report types live in strata so storage and output share them without
// depending on the write path.
type (
	Job               = strata.Job
	Stats             = strata.Stats
	DiskReclaimResult = strata.DiskReclaimResult
	Summary           = strata.Summary
	ReclaimStats      = strata.ReclaimStats
	ReclaimIssue      = strata.ReclaimIssue
	JobRecord         = strata.JobRecord
	ReclaimRecord     = strata.ReclaimRecord
	JobStatus         = strata.JobStatus
	PreviewEntry      = strata.PreviewEntry
)

const (
	JobPending  = strata.JobPending
	JobRunning  = strata.JobRunning
	JobComplete = strata.JobComplete
	JobFailed   = strata.JobFailed
	JobCanceled = strata.JobCanceled
)
