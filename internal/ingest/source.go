package ingest

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func withinRoot(root, name string) bool {
	relative, err := filepath.Rel(root, name)
	return err == nil && (relative == "." || filepath.IsLocal(relative))
}

func (s *Planner) sourceFilter(
	source *strata.SourceConfig,
	scanPath string,
	mode strata.ArchiveMode,
) *strata.DiscoveryFilter {
	f := &strata.DiscoveryFilter{
		Path:               scanPath,
		Root:               source.Path,
		MinAge:             source.MinAge,
		MinIdle:            source.MinIdle,
		IncludeUnqualified: s.shouldReclaimExcluded,
		Configure: func(file *strata.SourceFile) {
			file.SourceName = source.Name
			file.DisplayGroup = source.DisplayGroup
			if pattern := s.displayMatches[source.Name]; pattern != nil {
				file.DisplayGroup = ""
				if match := pattern.FindStringSubmatchIndex(file.Name); match != nil {
					file.DisplayGroup = string(pattern.ExpandString(nil, source.DisplayGroup, file.Name, match))
				}
			}
			if file.DisplayGroup == "" {
				file.DisplayGroup = source.Name
			}
		},
	}
	f.EnforceTimeConstraints = strata.EnforceTimeConstraints{
		CreationAge:     mode == strata.ArchiveModeScheduled,
		ModificationAge: mode != strata.ArchiveModeOnDemand,
	}
	return f
}

func (s *Planner) sourceByName(name string) *strata.SourceConfig { return s.sources[name] }

func (s *Planner) Plan(file *strata.SourceFile) (strata.ArchivePlan, error) {
	source := s.sourceByName(file.SourceName)
	if source == nil {
		return strata.ArchivePlan{}, fmt.Errorf("%w: unknown source %q", strata.ErrInvalidInput, file.SourceName)
	}
	return strata.ArchivePlan{
		File:              file,
		Upload:            s.filters[file.SourceName].Matches(file.Name),
		Compressed:        source.Policy.Compressed,
		CompressionLevel:  source.Policy.CompressionLevel,
		DeleteSource:      source.Policy.DeleteSource,
		ExcludedRetention: source.Policy.ExcludedRetention,
	}, nil
}

func (s *Planner) shouldUpload(file *strata.SourceFile) bool {
	plan, err := s.Plan(file)
	return err == nil && plan.Upload
}

func (s *Planner) shouldReclaimExcluded(file *strata.SourceFile) bool {
	plan, err := s.Plan(file)
	if err != nil || plan.Upload || plan.ExcludedRetention <= 0 {
		return false
	}
	cutoff := time.Now().Add(-plan.ExcludedRetention)
	return !time.Unix(file.Metadata.ModifyTime, 0).After(cutoff)
}
