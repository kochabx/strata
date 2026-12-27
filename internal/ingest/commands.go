package ingest

import (
	"github.com/kochabx/strata/internal/strata"
)

type Command struct {
	Trigger          strata.ArchiveTrigger
	Policy           strata.ArchivePolicy
	Paths            []string
	SourceName       string
	DiskLowWatermark float64
}
