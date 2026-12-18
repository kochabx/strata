package ingest

import "github.com/kochabx/strata/internal/strata"

type archiveProgress struct {
	Stats
	Mode      strata.ArchiveMode
	Total     int64
	Completed int64
}

func (p archiveProgress) stats() Stats {
	stats := p.Stats
	stats.Reclaim = cloneReclaim(stats.Reclaim)
	return stats
}
