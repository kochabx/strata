package app

import (
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/strata"
)

func archiveSources(configs []config.Source) []strata.SourceConfig {
	sources := make([]strata.SourceConfig, len(configs))
	for i, source := range configs {
		sources[i] = source.Domain()
	}
	return sources
}
