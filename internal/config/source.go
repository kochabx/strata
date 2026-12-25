package config

import (
	"strings"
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
	Time        SourceTime       `json:"time"`
}

type SourceTime struct {
	Field  string `json:"field"`
	Layout string `json:"layout"`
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
		Time: strata.TimeConfig{
			Field:  strings.TrimSpace(s.Time.Field),
			Layout: strings.TrimSpace(s.Time.Layout),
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
