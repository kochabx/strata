package strata

import "time"

// Archive job, reclaim and preview reports: produced by the write path,
// stored by the audit repository and rendered by the CLI.

type Job struct {
	LastUpdatedAt time.Time
	Stale         bool
	Status        JobStatus
	CreatedAt     time.Time
	StartedAt     *time.Time
	FinishedAt    *time.Time
	Total         int64
	Completed     int64
	Stats         Stats
	Error         string
}

type Stats struct {
	Reclaim    ReclaimStats
	Scanned    int64
	Processed  int64
	Pushed     int64
	Failed     int64
	ScanErrors int64
	Skipped    int64
	Deleted    int64
}

type DiskReclaimResult struct {
	AvailableBefore   uint64
	UsedPercentBefore float64
	Skipped           bool
}

type Summary struct {
	Disk  *DiskReclaimResult
	ID    string
	Stats Stats
}

type ReclaimStats struct {
	Deleted  int64
	Retained int64
	Changed  int64
	Missing  int64
	Canceled int64
	Failed   int64
	Issues   []ReclaimIssue
	Omitted  int64
}

type ReclaimIssue struct {
	SourcePath string
	ObjectKey  string
	Phase      string
	Outcome    ReclaimOutcome
	Reason     ReclaimReason
	Error      string
	OccurredAt time.Time
}

type JobRecord struct {
	ID        string
	MachineID string
	UpdatedAt time.Time
	Job       Job
}

type ReclaimRecord struct {
	Phase         string
	ID            string
	TaskID        string
	MachineID     string
	SourceName    string
	Name          string
	Path          string
	Fingerprint   string
	ObjectKey     string
	Outcome       ReclaimOutcome
	Reason        ReclaimReason
	Error         string
	Attempts      int
	UpdatedAt     time.Time
	NextAttemptAt time.Time
	LeaseToken    string    `json:"-"`
	LeaseUntil    time.Time `json:"-"`
}

// JobStatus is persisted as text; see archive_jobs_status_check.
type JobStatus string

const (
	JobPending  JobStatus = "pending"
	JobRunning  JobStatus = "running"
	JobComplete JobStatus = "complete"
	JobFailed   JobStatus = "failed"
	JobCanceled JobStatus = "canceled"
)

func (s JobStatus) String() string {
	if s == "" {
		return "unknown"
	}
	return string(s)
}

type PreviewEntry struct {
	Source       string `json:"source"`
	Path         string `json:"path"`
	DisplayGroup string `json:"display_group"`
	SourcePath   string `json:"source_path"`
	Size         int64  `json:"size"`
	Decision     string `json:"decision"`
	Reason       string `json:"reason"`
	Compressed   bool   `json:"compressed"`
	Reclaim      string `json:"reclaim"`
	ObjectKey    string `json:"object_key,omitzero"`
}

// ReclaimOutcome describes local cleanup independently of archival success.
type ReclaimOutcome string

const (
	ReclaimPhaseArchived = "archived"
	ReclaimPhaseExcluded = "excluded"
)

const (
	ReclaimPending  ReclaimOutcome = "pending"
	ReclaimDeleted  ReclaimOutcome = "deleted"
	ReclaimRetained ReclaimOutcome = "retained"
	ReclaimChanged  ReclaimOutcome = "changed"
	ReclaimMissing  ReclaimOutcome = "missing"
	ReclaimCanceled ReclaimOutcome = "canceled"
	ReclaimFailed   ReclaimOutcome = "failed"
)

type ReclaimReason string

const (
	ReclaimAuditFailed       ReclaimReason = "audit-failed"
	ReclaimRemoved           ReclaimReason = "removed"
	ReclaimPolicyDisabled    ReclaimReason = "policy-disabled"
	ReclaimRetentionDisabled ReclaimReason = "retention-disabled"
	ReclaimNotExpired        ReclaimReason = "not-expired"
	ReclaimNotRegular        ReclaimReason = "not-regular"
	ReclaimLocked            ReclaimReason = "locked"
	ReclaimSourceChanged     ReclaimReason = "source-changed"
	ReclaimAlreadyMissing    ReclaimReason = "already-missing"
	ReclaimContextCanceled   ReclaimReason = "context-canceled"
	ReclaimOpenFailed        ReclaimReason = "open-failed"
	ReclaimVerifyFailed      ReclaimReason = "verify-failed"
	ReclaimRemoveFailed      ReclaimReason = "remove-failed"
)

type ReclaimResult struct {
	Outcome ReclaimOutcome
	Reason  ReclaimReason
	Err     error
}
