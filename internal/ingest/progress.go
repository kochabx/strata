package ingest

import "github.com/kochabx/strata/internal/strata"

type archiveProgress struct {
	strata.Stats
	Mode      strata.ArchiveMode
	Total     int64
	Completed int64
}

func (p archiveProgress) stats() strata.Stats {
	stats := p.Stats
	stats.Reclaim = cloneReclaim(stats.Reclaim)
	return stats
}
