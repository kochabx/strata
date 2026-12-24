package config

import (
	"context"
	"fmt"
	"slices"

	"github.com/kochabx/kit/x/validate"
	"github.com/kochabx/strata/internal/strata"
)

// Scope selects which sections of Config a command validates.
type Scope string

const (
	ScopeLog             Scope = "log"
	ScopeMode            Scope = "mode"
	ScopeRun             Scope = "run"
	ScopeAgent           Scope = "agent"
	ScopeServer          Scope = "server"
	ScopeQuery           Scope = "query"
	ScopeArchive         Scope = "archive"
	ScopeRestore         Scope = "restore"
	ScopePreview         Scope = "preview"
	ScopeStorage         Scope = "storage"
	ScopeDatabase        Scope = "database"
	ScopeDatabaseStorage Scope = "database-storage"
	ScopeThaw            Scope = "thaw"
)

// Config is the unified application configuration across all roles and commands.
type Config struct {
	Mode     strata.Mode `json:"mode" default:"online" validate:"strata_mode"`
	Server   Server      `json:"server"`
	Database Database    `json:"database" validate:"-"`
	Storage  Storage     `json:"storage" validate:"-"`
	Sources  []Source    `json:"sources" validate:"-"`
	Archive  Archive     `json:"archive" validate:"-"`
	Restore  Restore     `json:"restore" validate:"-"`
	Query    Query       `json:"query"`
	Cluster  Cluster     `json:"cluster" validate:"-"`
	Log      Log         `json:"log"`
}

// Log configures structured logging.
type Log struct {
	Level string `json:"level" default:"info" validate:"oneof=debug info warn error fatal"`
}

// Validate validates Config for the default standalone run scope.
func (c *Config) Validate(ctx context.Context) error {
	return c.ValidateFor(ctx, ScopeRun)
}

// ValidateFor validates only the sections required by scope.
func (c *Config) ValidateFor(ctx context.Context, scope Scope) error {
	validator, err := configValidator()
	if err != nil {
		return err
	}
	switch scope {
	case ScopeLog:
		return validator.Struct(ctx, c.Log)
	case ScopeMode:
		return validator.Var(ctx, c.Mode, "strata_mode")
	case ScopeDatabase:
		return errorsJoin(validator.Struct(ctx, c.Log), validator.Struct(ctx, c.Database), c.Database.validate())
	case ScopeStorage:
		return errorsJoin(validator.Struct(ctx, c.Log), validator.Struct(ctx, c.Storage))
	case ScopeDatabaseStorage:
		return errorsJoin(validator.Struct(ctx, c.Log), validator.Struct(ctx, c.Database), c.Database.validate(), validator.Struct(ctx, c.Storage))
	case ScopePreview:
		if err := validator.Struct(ctx, c.Log); err != nil {
			return err
		}
		return validateSourceList(ctx, validator, c.Sources)
	case ScopeArchive:
		if err := errorsJoin(
			validator.Struct(ctx, c.Log),
			validator.Struct(ctx, c.Database),
			c.Database.validate(),
			validator.Struct(ctx, c.Storage),
			validator.Struct(ctx, c.Archive),
			c.Archive.validate(),
		); err != nil {
			return err
		}
		return validateSourceList(ctx, validator, c.Sources)
	case ScopeRestore:
		return errorsJoin(
			validator.Struct(ctx, c.Log),
			validator.Struct(ctx, c.Database),
			c.Database.validate(),
			validator.Struct(ctx, c.Storage),
			validator.Struct(ctx, c.Restore),
		)
	case ScopeThaw:
		return errorsJoin(
			validator.Struct(ctx, c.Log),
			validator.Struct(ctx, c.Database),
			c.Database.validate(),
			validator.Struct(ctx, c.Storage),
			validator.Var(ctx, c.Restore.Mode, "oneof=latest merge"),
		)
	case ScopeQuery:
		if err := validator.Struct(ctx, c.Log); err != nil {
			return err
		}
		if err := validateRole(ctx, validator, c.Mode, c.Database, c.Storage, c.Cluster, false); err != nil {
			return err
		}
		if err := validator.Struct(ctx, c.Query); err != nil {
			return err
		}
		if err := c.Query.validate(); err != nil {
			return err
		}
		if c.Mode.HasOnline() && !c.Cluster.Enabled {
			if c.Mode == strata.ModeOnline && len(c.Sources) == 0 {
				return fmt.Errorf("%w: online mode without a cluster requires sources", strata.ErrInvalidInput)
			}
			if len(c.Sources) > 0 {
				return validateSourceList(ctx, validator, c.Sources)
			}
		}
		return nil
	case ScopeServer:
		if err := errorsJoin(
			validator.Struct(ctx, c.Log),
			validator.Struct(ctx, c.Server),
			validator.Struct(ctx, c.Query),
		); err != nil {
			return err
		}
		if err := validateRole(ctx, validator, c.Mode, c.Database, c.Storage, c.Cluster, false); err != nil {
			return err
		}
		if err := c.Server.validate(); err != nil {
			return err
		}
		return c.Query.validate()
	case ScopeAgent:
		if err := errorsJoin(
			validator.Struct(ctx, c.Log),
			validator.Struct(ctx, c.Server.HTTP),
			validator.Var(ctx, c.Query.ReadBytesPerSecond.Int64(), "min=0"),
		); err != nil {
			return err
		}
		if c.Mode == strata.ModeOnline && !c.Cluster.Enabled {
			return fmt.Errorf("%w: online agent requires cluster.enabled", strata.ErrInvalidInput)
		}
		if err := validateRole(ctx, validator, c.Mode, c.Database, c.Storage, c.Cluster, true, c.Archive); err != nil {
			return err
		}
		return validateSourceList(ctx, validator, c.Sources)
	case ScopeRun:
		if err := errorsJoin(
			validator.Struct(ctx, c.Log),
			validator.Struct(ctx, c.Server),
			validator.Struct(ctx, c.Query),
			validator.Struct(ctx, c.Restore),
		); err != nil {
			return err
		}
		if err := validateRole(ctx, validator, c.Mode, c.Database, c.Storage, c.Cluster, true, c.Archive); err != nil {
			return err
		}
		if err := c.Server.validate(); err != nil {
			return err
		}
		if err := c.Query.validate(); err != nil {
			return err
		}
		return validateSourceList(ctx, validator, c.Sources)
	default:
		return fmt.Errorf("%w: unknown config scope %q", strata.ErrInvalidInput, scope)
	}
}

func validateSourceList(ctx context.Context, validator *validate.Validator, sources []Source) error {
	if len(sources) == 0 {
		return fmt.Errorf("%w: sources must contain at least one source", strata.ErrInvalidInput)
	}
	if err := validator.Var(ctx, sources, "dive"); err != nil {
		return err
	}
	return validateSources(sources)
}

func errorsJoin(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func validateRole(ctx context.Context, validator *validate.Validator, mode strata.Mode, database Database, storage Storage, cluster Cluster, agent bool, archives ...Archive) error {
	if err := validator.Var(ctx, mode, "strata_mode"); err != nil {
		return err
	}
	if mode.HasArchive() {
		if err := validator.Struct(ctx, database); err != nil {
			return err
		}
		if err := database.validate(); err != nil {
			return err
		}
		if err := validator.Struct(ctx, storage); err != nil {
			return err
		}
		for _, archive := range archives {
			if err := validator.Struct(ctx, archive); err != nil {
				return err
			}
			if err := archive.validate(); err != nil {
				return err
			}
		}
	}
	if mode.HasOnline() {
		if err := validator.Struct(ctx, cluster); err != nil {
			return err
		}
		if err := cluster.validate(agent); err != nil {
			return err
		}
		if !agent && mode == strata.ModeOnline && cluster.Enabled && len(cluster.Server.Discovery.Endpoints) == 0 {
			return fmt.Errorf("%w: online cluster requires cluster.server.discovery.endpoints", strata.ErrInvalidInput)
		}
	}
	return nil
}

func (c *Config) cloneForValidation() *Config {
	out := *c
	out.Sources = slices.Clone(c.Sources)
	return &out
}

func LoadScope(ctx context.Context, path string, scope Scope) (*Config, error) {
	return loadConfig(ctx, path, scope)
}

func Load(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeRun)
}

func LoadAgent(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeAgent)
}

func LoadServer(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeServer)
}

func LoadQuery(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeQuery)
}

func LoadArchive(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeArchive)
}

func LoadRestore(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeRestore)
}

func LoadPreview(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopePreview)
}

func LoadStorage(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeStorage)
}

func LoadDatabase(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeDatabase)
}

func LoadDatabaseStorage(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeDatabaseStorage)
}

func LoadThaw(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeThaw)
}

func LoadLog(ctx context.Context, path string) (*Config, error) {
	return loadConfig(ctx, path, ScopeLog)
}

func LoadMode(ctx context.Context, path string) (strata.Mode, error) {
	cfg, err := loadConfig(ctx, path, ScopeMode)
	if err != nil {
		return "", err
	}
	return cfg.Mode, nil
}
