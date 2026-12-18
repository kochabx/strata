package config

import (
	"context"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type Source struct {
	Name        string           `json:"name" validate:"required"`
	Path        string           `json:"path" validate:"required"`
	Display     PathMapping      `json:"display"`
	Store       PathMapping      `json:"store"`
	Match       Match            `json:"match"`
	Ready       Ready            `json:"ready"`
	Compression CompressionLevel `json:"compression"`
	Retention   Retention        `json:"retention"`
}

type PathMapping struct {
	Match string `json:"match"`
	Group string `json:"group"`
}

type Match struct {
	Include []string `json:"include"`
	Exclude []string `json:"exclude"`
}

type Ready struct {
	MinAge  *time.Duration `json:"minAge" default:"1h" validate:"omitempty,min=0"`
	MinIdle *time.Duration `json:"minIdle" default:"24h" validate:"omitempty,min=0"`
}

// CompressionLevel is zero for uncompressed uploads.
type CompressionLevel int

type Retention struct {
	ArchivedAction string        `json:"archivedAction" default:"retain" validate:"omitempty,oneof=retain delete"`
	ExcludedMaxAge time.Duration `json:"excludedMaxAge" validate:"min=0"`
}

// Domain translates the external configuration into its business definition.
func (s Source) Domain() strata.SourceConfig {
	var minAge, minIdle time.Duration
	if s.Ready.MinAge != nil {
		minAge = *s.Ready.MinAge
	}
	if s.Ready.MinIdle != nil {
		minIdle = *s.Ready.MinIdle
	}
	var level *int
	if s.Compression != 0 {
		level = new(int(s.Compression))
	}
	return strata.SourceConfig{
		Name:         s.Name,
		Path:         s.Path,
		DisplayGroup: s.Display.Group,
		DisplayMatch: s.Display.Match,
		StoreGroup:   s.Store.Group,
		StoreMatch:   s.Store.Match,
		MinAge:       minAge,
		MinIdle:      minIdle,
		Policy: strata.SourcePolicy{
			Compressed:        s.Compression != 0,
			CompressionLevel:  level,
			DeleteSource:      s.Retention.ArchivedAction == "delete",
			ExcludedRetention: s.Retention.ExcludedMaxAge,
			Include:           s.Match.Include,
			Exclude:           s.Match.Exclude,
		},
	}
}

func validateSources(sources []Source) error {
	definitions := make([]strata.SourceConfig, len(sources))
	for i := range sources {
		source := &sources[i]
		definition := source.Domain().WithMappingDefaults()
		source.Display = PathMapping{Match: definition.DisplayMatch, Group: definition.DisplayGroup}
		source.Store = PathMapping{Match: definition.StoreMatch, Group: definition.StoreGroup}
		definitions[i] = definition
	}
	return strata.ValidateSources(definitions)
}

type PreviewSettings struct {
	Sources []Source `json:"sources" validate:"required,min=1,dive"`
	Log     Log      `json:"log"`
}

func (p *PreviewSettings) Validate(context.Context) error { return validateSources(p.Sources) }

func LoadPreview(ctx context.Context, path string) (*PreviewSettings, error) {
	return loadConfig[PreviewSettings](ctx, path)
}

// Query settings only apply source defaults and validation when they read
// local sources. The other source-bearing loaders validate sources by tags.
func sourcesForDefaults(candidate any) (sources []Source, validateTags bool) {
	switch cfg := candidate.(type) {
	case *Config:
		return cfg.Sources, false
	case *AgentConfig:
		return cfg.Sources, false
	case *ArchiveSettings:
		return cfg.Sources, false
	case *PreviewSettings:
		return cfg.Sources, false
	case *QuerySettings:
		if cfg.Mode.HasOnline() && !cfg.Cluster.Enabled {
			return cfg.Sources, true
		}
	}
	return nil, false
}
