package ingest

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"

	"github.com/kochabx/strata/internal/strata"
)

type PlannerConfig struct {
	Sources []strata.SourceConfig
	Buffer  int
}

type Planner struct {
	config         PlannerConfig
	filters        map[string]*UploadFilter
	sources        map[string]*strata.SourceConfig
	displayMatches map[string]*regexp.Regexp
	storeMatches   map[string]*regexp.Regexp
	scanner        FileScanner
}

func NewPlanner(cfg PlannerConfig, scanner FileScanner) (*Planner, error) {
	if scanner == nil || len(cfg.Sources) == 0 {
		return nil, fmt.Errorf("%w: planner requires sources and scanner", strata.ErrInvalidInput)
	}
	cfg.Sources = cloneSources(cfg.Sources)
	if err := strata.ValidateSources(cfg.Sources); err != nil {
		return nil, err
	}
	paths := make([]string, len(cfg.Sources))
	for i, source := range cfg.Sources {
		paths[i] = source.Path
	}
	if err := scanner.ValidatePaths(paths); err != nil {
		return nil, err
	}
	filters := map[string]*UploadFilter{}
	sources := map[string]*strata.SourceConfig{}
	displayMatches := map[string]*regexp.Regexp{}
	storeMatches := map[string]*regexp.Regexp{}
	for i := range cfg.Sources {
		source := &cfg.Sources[i]
		sources[source.Name] = source
		if source.DisplayMatch != "" {
			pattern, err := regexp.Compile(source.DisplayMatch)
			if err != nil {
				return nil, err
			}
			displayMatches[source.Name] = pattern
		}
		if source.StoreMatch != "" {
			pattern, err := regexp.Compile(source.StoreMatch)
			if err != nil {
				return nil, err
			}
			storeMatches[source.Name] = pattern
		}
		filter, err := NewUploadFilter(source.Policy.Include, source.Policy.Exclude)
		if err != nil {
			return nil, err
		}
		filters[source.Name] = filter
	}
	return &Planner{
		config:         cfg,
		scanner:        scanner,
		filters:        filters,
		sources:        sources,
		displayMatches: displayMatches,
		storeMatches:   storeMatches,
	}, nil
}

// Prepare snapshots and samples the file, then applies the common naming policy.
// The returned archive owns the source handle and lock.
func (p *Planner) Prepare(
	ctx context.Context,
	plan *strata.ArchivePlan,
	processor FileProcessor,
	release func(),
) (*strata.PreparedArchive, error) {
	prepared, err := processor.Process(ctx, plan, release)
	if err != nil {
		return nil, err
	}
	name, err := p.archiveName(prepared.Entry.SourceName, prepared.Entry.Name, prepared.OriginalFile.SourcePath)
	if err != nil {
		_ = prepared.Close()
		return nil, err
	}
	key, err := strata.BuildObjectName(prepared.Entry.SourceName, name, prepared.Entry.Fingerprint, prepared.Compressed)
	if err != nil {
		_ = prepared.Close()
		return nil, err
	}
	prepared.Entry.Name = name
	prepared.ObjectKey = key
	return prepared, nil
}

func cloneSources(sources []strata.SourceConfig) []strata.SourceConfig {
	result := append([]strata.SourceConfig(nil), sources...)
	for i := range result {
		result[i] = result[i].WithMappingDefaults()
		result[i].Path = filepath.Clean(result[i].Path)
		policy := &result[i].Policy
		policy.Include = append([]string(nil), policy.Include...)
		policy.Exclude = append([]string(nil), policy.Exclude...)
		if policy.CompressionLevel != nil {
			level := *policy.CompressionLevel
			policy.CompressionLevel = &level
		}
	}
	return result
}

// archiveName defines the logical name used by storage, queries and restores.
// Discovery filters and display rules use the original source-relative name.
func (p *Planner) archiveName(sourceName, name, sourcePath string) (string, error) {
	source := p.sourceByName(sourceName)
	if source == nil {
		return "", fmt.Errorf("%w: unknown source %q", strata.ErrInvalidInput, sourceName)
	}
	if source.StoreGroup == "" {
		return name, nil
	}
	mapped := source.StoreGroup
	if pattern := p.storeMatches[sourceName]; pattern != nil {
		input := filepath.ToSlash(filepath.Clean(sourcePath))
		match := pattern.FindStringSubmatchIndex(input)
		if match == nil {
			return name, nil
		}
		mapped = string(pattern.ExpandString(nil, source.StoreGroup, input, match))
	}
	if err := strata.ValidateArchivePath(mapped); err != nil {
		return "", fmt.Errorf("store.group for %q: %w", name, err)
	}
	return mapped, nil
}
