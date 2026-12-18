package ingest

import (
	"github.com/kochabx/strata/internal/strata"
)

type Command struct {
	Mode             strata.ArchiveMode
	Paths            []string
	SourceName       string
	DiskLowWatermark float64
}
