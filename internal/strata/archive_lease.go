package strata

import "time"

// Archive lease timings are shared by the repository and upload transaction.
const (
	ArchiveLeaseDuration       = 2 * time.Minute
	ArchiveLeaseRenewInterval  = 30 * time.Second
	ArchiveLeaseRenewTimeout   = 10 * time.Second
	ArchiveLeaseReleaseTimeout = 5 * time.Second
)
