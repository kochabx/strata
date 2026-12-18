package config

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// Query configures the read path shared by the API, MCP and CLI.
type Query struct {
	ReadBytesPerSecond ByteSize      `json:"readBytesPerSecond" validate:"min=0"`
	Cache              QueryCache    `json:"cache"`
	ScanChunkBytes     ByteSize      `json:"scanChunkBytes" default:"256MiB" validate:"min=0"`
	ScanChunkTimeout   time.Duration `json:"scanChunkTimeout" default:"30s" validate:"min=0"`
	// SearchConcurrency bounds files (and agents) scanned at once per search page.
	SearchConcurrency int    `json:"searchConcurrency" default:"4" validate:"min=0,max=10"`
	Redact            Redact `json:"redact"`
}

// QueryCache bounds the in-memory frame cache; zero bytes disables it.
type QueryCache struct {
	MaxBytes ByteSize      `json:"maxBytes" default:"256MiB" validate:"min=0"`
	TTL      time.Duration `json:"ttl" default:"10m" validate:"min=0"`
}

// Redact masks secrets in search and read results; archives are never modified.
type Redact struct {
	Enabled  bool         `json:"enabled"`
	Builtins []string     `json:"builtins"`
	Rules    []RedactRule `json:"rules" validate:"dive"`
}

// RedactRule is a RE2 pattern. Each match is replaced by replacement (which may
// use $1 or ${1}; default "[REDACTED]"), or, with keepPrefix/keepSuffix, keeps
// that many characters of the match (or of its (?P<value>...) group) around
// "****", e.g. 138****5678.
type RedactRule struct {
	Name        string   `json:"name" validate:"required"`
	Pattern     string   `json:"pattern" validate:"required"`
	Replacement string   `json:"replacement"`
	KeepPrefix  int      `json:"keepPrefix" validate:"min=0"`
	KeepSuffix  int      `json:"keepSuffix" validate:"min=0"`
	Sources     []string `json:"sources"`
	// Searchable lets a text search find the complete original value (results
	// stay masked; regex searches only see the masked text). Leave false for
	// secrets.
	Searchable bool `json:"searchable"`
}

// AgentQuery holds the query settings used by the agent.
type AgentQuery struct {
	ReadBytesPerSecond ByteSize `json:"readBytesPerSecond" validate:"min=0"`
}

// Builtin redaction rule names accepted by query.redact.builtins.
var RedactBuiltins = []string{"bearer", "kv_secret", "aws_key", "private_key"}

func (q Query) validate() error {
	if q.Redact.Enabled && len(q.Redact.Builtins) == 0 && len(q.Redact.Rules) == 0 {
		return fmt.Errorf("%w: query.redact requires at least one builtin or custom rule when enabled", strata.ErrInvalidInput)
	}
	names := map[string]bool{}
	for _, name := range q.Redact.Builtins {
		if !slices.Contains(RedactBuiltins, name) {
			return fmt.Errorf("%w: unknown redact builtin %q", strata.ErrInvalidInput, name)
		}
		names[name] = true
	}
	for _, rule := range q.Redact.Rules {
		if names[rule.Name] {
			return fmt.Errorf("%w: duplicate redact rule %q", strata.ErrInvalidInput, rule.Name)
		}
		names[rule.Name] = true
		if _, err := regexp.Compile(rule.Pattern); err != nil {
			return fmt.Errorf("%w: redact rule %q: %v", strata.ErrInvalidInput, rule.Name, err)
		}
		if (rule.KeepPrefix > 0 || rule.KeepSuffix > 0) && rule.Replacement != "" {
			return fmt.Errorf("%w: redact rule %q: replacement cannot be combined with keepPrefix/keepSuffix",
				strata.ErrInvalidInput, rule.Name)
		}
	}
	return nil
}

// QuerySettings serves ls, search, cat, nodes and status. Sources are
// optional: when present (single-host install) live files are read in
// process; with cluster.enabled agents are reached over the internal RPC.
type QuerySettings struct {
	Mode     strata.Mode `json:"mode" default:"online" validate:"strata_mode"`
	Database Database    `json:"database" validate:"-"`
	Storage  Storage     `json:"storage" validate:"-"`
	Query    Query       `json:"query"`
	Cluster  Cluster     `json:"cluster" validate:"-"`
	Sources  []Source    `json:"sources" validate:"-"`
	Log      Log         `json:"log"`
}

func (c *QuerySettings) Validate(ctx context.Context) error {
	if err := validateRole(ctx, c.Mode, c.Database, c.Storage, c.Cluster, false); err != nil {
		return err
	}
	if err := c.Query.validate(); err != nil {
		return err
	}
	if c.Mode.HasOnline() && !c.Cluster.Enabled {
		if c.Mode == strata.ModeOnline && len(c.Sources) == 0 {
			return fmt.Errorf("%w: online mode without a cluster requires sources", strata.ErrInvalidInput)
		}
		return validateSources(c.Sources)
	}
	return nil
}

func LoadQuery(ctx context.Context, path string) (*QuerySettings, error) {
	return loadConfig[QuerySettings](ctx, path)
}
