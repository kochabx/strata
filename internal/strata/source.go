package strata

import "time"

const (
	MinCompressionLevel     = 1
	DefaultCompressionLevel = 3
	MaxCompressionLevel     = 22
)

// SourcePolicy defines one source. Planning resolves it into explicit execution
// options; object keys and display groups never imply a policy.
type SourcePolicy struct {
	Compressed        bool
	CompressionLevel  *int
	DeleteSource      bool
	ExcludedRetention time.Duration
	Include, Exclude  []string
}

// ArchivePlan is the local decision shared by execution and preview.
// It contains no database lease or remote deduplication result.
type ArchivePlan struct {
	File              *SourceFile
	Upload            bool
	Compressed        bool
	CompressionLevel  *int
	DeleteSource      bool
	ExcludedRetention time.Duration
}

// SourceConfig is the validated runtime definition of a log source.
type SourceConfig struct {
	Name         string
	Path         string
	DisplayGroup string
	DisplayMatch string
	StoreMatch   string
	StoreGroup   string
	MinAge       time.Duration
	MinIdle      time.Duration
	Policy       SourcePolicy
}

// WithMappingDefaults makes the implicit mappings explicit without changing
// custom rules. A match without a group remains invalid.
func (s SourceConfig) WithMappingDefaults() SourceConfig {
	if s.DisplayMatch == "" && s.DisplayGroup == "" {
		s.DisplayMatch = "^([^/]+)/"
		s.DisplayGroup = "${1}"
	}
	return s
}
