package config

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
	"github.com/robfig/cron/v3"
)

// Config is the complete application configuration.
type Config struct {
	Mode     strata.Mode `json:"mode" default:"online" validate:"oneof=online archive hybrid"`
	Server   Server      `json:"server"`
	Database Database    `json:"database" validate:"-"`
	Storage  Storage     `json:"storage" validate:"-"`
	Sources  []Source    `json:"sources" validate:"required,min=1,dive"`
	Archive  Archive     `json:"archive" validate:"-"`
	Restore  Restore     `json:"restore" validate:"-"`
	Query    Query       `json:"query"`
	Cluster  Cluster     `json:"cluster" validate:"-"`
	Log      Log         `json:"log"`
}

// AgentConfig is what `strata agent` needs: the archive data plane plus the
// internal hot-read endpoint. It reads the hot-read limit from query.
type AgentConfig struct {
	Mode     strata.Mode `json:"mode" default:"online" validate:"oneof=online archive hybrid"`
	Server   AgentServer `json:"server"`
	Database Database    `json:"database" validate:"-"`
	Storage  Storage     `json:"storage" validate:"-"`
	Sources  []Source    `json:"sources" validate:"required,min=1,dive"`
	Archive  Archive     `json:"archive" validate:"-"`
	Query    AgentQuery  `json:"query"`
	Cluster  Cluster     `json:"cluster" validate:"-"`
	Log      Log         `json:"log"`
}

// AgentServer is the monitoring listener of an agent (/health, /ready, /metrics).
type AgentServer struct {
	HTTP HTTP `json:"http"`
}

func (c *AgentConfig) Validate(ctx context.Context) error {
	if c.Mode == strata.ModeOnline && !c.Cluster.Enabled {
		return fmt.Errorf("%w: online agent requires cluster.enabled", strata.ErrInvalidInput)
	}
	if err := validateRole(ctx, c.Mode, c.Database, c.Storage, c.Cluster, true, c.Archive); err != nil {
		return err
	}
	return validateSources(c.Sources)
}

// ServerConfig is what `strata server` needs: the read-only query plane. It has
// no sources or archive settings and never touches local disks.
type ServerConfig struct {
	Mode     strata.Mode `json:"mode" default:"online" validate:"oneof=online archive hybrid"`
	Server   Server      `json:"server"`
	Database Database    `json:"database" validate:"-"`
	Storage  Storage     `json:"storage" validate:"-"`
	Query    Query       `json:"query"`
	Cluster  Cluster     `json:"cluster" validate:"-"`
	Log      Log         `json:"log"`
}

func (c *ServerConfig) Validate(ctx context.Context) error {
	if err := validateRole(ctx, c.Mode, c.Database, c.Storage, c.Cluster, false); err != nil {
		return err
	}
	if err := c.Server.validate(); err != nil {
		return err
	}
	if err := c.Query.validate(); err != nil {
		return err
	}
	return nil
}

// Server server configuration
type Server struct {
	HTTP    HTTP    `json:"http"`
	OpenAPI OpenAPI `json:"openapi"`
	Auth    Auth    `json:"auth"`
}

// Auth protects /v1/* and /mcp with Bearer tokens. /health, /ready, /metrics
// and /openapi are always public.
type Auth struct {
	Enabled bool `json:"enabled"`
	// Tokens grant access; each may restrict sources and scopes.
	Tokens []Token `json:"tokens" validate:"dive"`
}

// Token scopes: where a server.auth.tokens credential is accepted.
const (
	ScopeAPI = "api" // /v1/* when server.auth.enabled
	ScopeMCP = "mcp" // explicit opt-in to /mcp
)

// Token is one Bearer credential and its policy.
type Token struct {
	Name           string   `json:"name"`
	Value          string   `json:"value"`
	AllowedSources []string `json:"allowedSources"`
	// Scopes limits the token to api and/or mcp; empty means api.
	Scopes []string `json:"scopes" validate:"dive,oneof=api mcp"`
}

// Allows reports whether the token is accepted for scope.
func (t Token) Allows(scope string) bool {
	return (len(t.Scopes) == 0 && scope == ScopeAPI) || slices.Contains(t.Scopes, scope)
}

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

// Cluster configures agent registration and the internal hot-read RPC.
type Cluster struct {
	Enabled bool          `json:"enabled"`
	Token   string        `json:"token"`
	Agent   ClusterAgent  `json:"agent"`
	Server  ClusterServer `json:"server"`
}

type ClusterAgent struct {
	Address           string        `json:"address" default:":9090"`
	AdvertiseURL      string        `json:"advertiseUrl"`
	HeartbeatInterval time.Duration `json:"heartbeatInterval" default:"10s" validate:"min=0"`
	LeaseTTL          time.Duration `json:"leaseTTL" default:"30s" validate:"min=0"`
}

type ClusterServer struct {
	DialTimeout time.Duration    `json:"dialTimeout" default:"1s" validate:"min=0"`
	NodeTimeout time.Duration    `json:"nodeTimeout" default:"5s" validate:"min=0"`
	Discovery   ClusterDiscovery `json:"discovery"`
}

type ClusterDiscovery struct {
	Endpoints []string      `json:"endpoints"`
	TTL       time.Duration `json:"ttl" default:"10s" validate:"min=0"`
}

// AgentQuery holds the query settings used by the agent.
type AgentQuery struct {
	ReadBytesPerSecond ByteSize `json:"readBytesPerSecond" validate:"min=0"`
}

// HTTP HTTP server configuration
type HTTP struct {
	QueryTimeout time.Duration `json:"queryTimeout" default:"60s" validate:"min=0"`
	Address      string        `json:"address" default:":8080"`
}

// OpenAPI controls OpenAPI UI exposure.
type OpenAPI struct {
	Enabled bool `json:"enabled" default:"true"`
}

// Database database configuration
type Database struct {
	Host     string `json:"host" default:"localhost"`
	Port     int    `json:"port" default:"5432" validate:"min=1,max=65535"`
	User     string `json:"user" default:"admin"`
	Password string `json:"password" validate:"required"`
	Name     string `json:"name" default:"strata"`
	SSLMode  string `json:"sslMode" default:"disable"`
	TimeZone string `json:"timezone" default:"Asia/Shanghai"`
	LogLevel string `json:"logLevel" default:"silent" validate:"oneof=silent error warn info"` // SQL log level
}

// Storage storage configuration
type Storage struct {
	S3 S3 `json:"s3"`
}

// S3 configures the single supported object-storage backend.
type S3 struct {
	Lifecycle       S3Lifecycle `json:"lifecycle"`
	Region          string      `json:"region" default:"us-east-1"`
	Bucket          string      `json:"bucket" validate:"required"`
	Endpoint        string      `json:"endpoint"`
	AccessKey       string      `json:"accessKey" validate:"required_with=SecretKey"`
	SecretKey       string      `json:"secretKey" validate:"required_with=AccessKey"`
	PathStyle       bool        `json:"pathStyle"`
	WaitAfterUpload bool        `json:"waitAfterUpload"`
	KMSKeyID        string      `json:"kmsKeyID"`
	StorageClass    string      `json:"storageClass" default:"STANDARD_IA" validate:"oneof=STANDARD STANDARD_IA ONEZONE_IA GLACIER_IR GLACIER DEEP_ARCHIVE INTELLIGENT_TIERING"`
}

// S3Lifecycle configures expiration for objects tagged by Strata.
type S3Lifecycle struct {
	ExpirationDays int32 `json:"expirationDays" validate:"min=0"`
}

// Schedule defines built-in tasks with shared controls and task-specific options.
type Schedule struct {
	Push TaskSchedule `json:"push"`
	Disk DiskSchedule `json:"disk"`
}

// TaskSchedule contains the common controls for every periodic task.
type TaskSchedule struct {
	Enabled  bool   `json:"enabled"`
	Interval string `json:"interval" validate:"required_if=Enabled true"`
}

// DiskSchedule extends the common controls with disk-pressure archival options.
type DiskSchedule struct {
	TaskSchedule
	Threshold float64 `json:"threshold" default:"80" validate:"gt=0,lt=100"`
}

// Archive controls shared execution resources and the built-in triggers, not
// per-source policy.
type Archive struct {
	Schedule Schedule `json:"schedule"`

	ShutdownTimeout time.Duration  `json:"shutdownTimeout" default:"30s" validate:"min=0"`
	Timeout         time.Duration  `json:"timeout" default:"1h" validate:"min=0"`
	Limits          Limits         `json:"limits"`
	Workers         ArchiveWorkers `json:"workers"`
}

func (a Archive) validate() error {
	for _, task := range []struct {
		name     string
		schedule TaskSchedule
	}{{"push", a.Schedule.Push}, {"disk", a.Schedule.Disk.TaskSchedule}} {
		if task.schedule.Enabled {
			if _, err := cron.ParseStandard(task.schedule.Interval); err != nil {
				return fmt.Errorf("%w: archive.schedule.%s.interval: %v", strata.ErrInvalidInput, task.name, err)
			}
		}
	}
	return nil
}

type ArchiveWorkers struct {
	Process int `json:"process" default:"1" validate:"gt=0"`
	Upload  int `json:"upload" default:"1" validate:"gt=0"`
}

// Limits controls aggregate push throughput. Zero disables limits.
type Limits struct {
	ReadBytesPerSecond   ByteSize `json:"readBytesPerSecond" validate:"min=0"`
	UploadBytesPerSecond ByteSize `json:"uploadBytesPerSecond" validate:"min=0"`
}

// Restore defines defaults for restore requests.
type Restore struct {
	Durable      bool          `json:"durable"`
	Mode         string        `json:"mode" default:"latest" validate:"oneof=latest merge"`
	MaxTempBytes ByteSize      `json:"maxTempBytes" validate:"min=0"`
	MinFreeBytes ByteSize      `json:"minFreeBytes" default:"1GiB" validate:"min=0"`
	Existing     string        `json:"existing" default:"overwrite" validate:"omitempty,oneof=fail overwrite skip"`
	Decompress   *bool         `json:"decompress" default:"true"`
	Workers      int           `json:"workers" default:"1" validate:"gt=0"`
	Timeout      time.Duration `json:"timeout" default:"1h" validate:"min=0"`
	Output       string        `json:"output" default:".strata"`
}

// DecompressEnabled defaults to true when unset.
func (r Restore) DecompressEnabled() bool { return r.Decompress == nil || *r.Decompress }

// Log log configuration
type Log struct {
	Level string `json:"level" default:"info" validate:"oneof=debug info warn error fatal"`
}

var bearerTokenPattern = regexp.MustCompile(`^[A-Za-z0-9._~+/-]{32,256}={0,2}$`)

// Validate checks server settings and normalizes source defaults after decoding.
func (c *Config) Validate(ctx context.Context) error {
	if err := validateRole(ctx, c.Mode, c.Database, c.Storage, c.Cluster, true, c.Archive); err != nil {
		return err
	}
	if err := c.Server.validate(); err != nil {
		return err
	}
	if err := c.Query.validate(); err != nil {
		return err
	}
	return validateSources(c.Sources)
}

func (s Server) validate() error {
	names := map[string]bool{}
	var api bool
	for _, token := range s.Auth.Tokens {
		if !bearerTokenPattern.MatchString(token.Value) {
			return fmt.Errorf("%w: token %q must be a Bearer token with at least 32 characters", strata.ErrInvalidInput, token.Name)
		}
		if token.Name != "" && names[token.Name] {
			return fmt.Errorf("%w: duplicate token name %q", strata.ErrInvalidInput, token.Name)
		}
		names[token.Name] = true
		api = api || token.Allows(ScopeAPI)
	}
	if s.Auth.Enabled && !api {
		return fmt.Errorf("%w: server.auth.tokens needs a token with scope api when auth is enabled", strata.ErrInvalidInput)
	}
	return nil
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

func (c Cluster) validate(agent bool) error {
	for _, endpoint := range c.Server.Discovery.Endpoints {
		address := strings.TrimPrefix(endpoint, "dns:///")
		host, port, err := net.SplitHostPort(address)
		number, portErr := strconv.Atoi(port)
		if err != nil || host == "" || strings.ContainsAny(host, "/?# \t\r\n") || portErr != nil || number < 1 || number > 65535 {
			return fmt.Errorf("%w: invalid cluster.server.discovery.endpoints entry %q, expected host:port or dns:///host:port", strata.ErrInvalidInput, endpoint)
		}
	}
	if !c.Enabled {
		return nil
	}
	if c.Token == "" || !bearerTokenPattern.MatchString(c.Token) {
		return fmt.Errorf("%w: cluster.token must be a Bearer token with at least 32 characters when cluster is enabled", strata.ErrInvalidInput)
	}
	heartbeat, ttl := c.Agent.HeartbeatInterval, c.Agent.LeaseTTL
	if agent && ttl/2 < heartbeat {
		return fmt.Errorf("%w: cluster.agent.leaseTTL (%s) must be at least twice cluster.agent.heartbeatInterval (%s)", strata.ErrInvalidInput, ttl, heartbeat)
	}
	return nil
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
