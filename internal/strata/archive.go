package strata

// ArchiveMode selects readiness and admission rules for an archive request.
type ArchiveMode string

const (
	ArchiveModeOnDemand     ArchiveMode = "on-demand"
	ArchiveModeScheduled    ArchiveMode = "scheduled"
	ArchiveModeDiskPressure ArchiveMode = "disk-pressure"
)
