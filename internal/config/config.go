package config

import (
	"context"
	"fmt"

	"github.com/kochabx/strata/internal/strata"
)

// Config is the complete application configuration.
type Config struct {
	Mode     strata.Mode `json:"mode" default:"online" validate:"strata_mode"`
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
	Mode     strata.Mode `json:"mode" default:"online" validate:"strata_mode"`
	Server   AgentServer `json:"server"`
	Database Database    `json:"database" validate:"-"`
	Storage  Storage     `json:"storage" validate:"-"`
	Sources  []Source    `json:"sources" validate:"required,min=1,dive"`
	Archive  Archive     `json:"archive" validate:"-"`
	Query    AgentQuery  `json:"query"`
	Cluster  Cluster     `json:"cluster" validate:"-"`
	Log      Log         `json:"log"`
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
	Mode     strata.Mode `json:"mode" default:"online" validate:"strata_mode"`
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

// Load validates the standalone run configuration. All loaders check the full
// schema for unknown keys and validate values for their selected role.
func Load(ctx context.Context, path string) (*Config, error) { return loadConfig[Config](ctx, path) }

// LoadAgent loads only the agent role sections.
func LoadAgent(ctx context.Context, path string) (*AgentConfig, error) {
	return loadConfig[AgentConfig](ctx, path)
}

// LoadServer loads only the query server role sections; sources are not required.
func LoadServer(ctx context.Context, path string) (*ServerConfig, error) {
	return loadConfig[ServerConfig](ctx, path)
}

type ModeSettings struct {
	Mode strata.Mode `json:"mode" default:"online" validate:"strata_mode"`
}

func LoadMode(ctx context.Context, path string) (strata.Mode, error) {
	settings, err := loadConfig[ModeSettings](ctx, path)
	if err != nil {
		return "", err
	}
	return settings.Mode, nil
}

func validateRole(ctx context.Context, mode strata.Mode, database Database, storage Storage, cluster Cluster, agent bool, archives ...Archive) error {
	validator, err := configValidator()
	if err != nil {
		return err
	}
	if mode.HasArchive() {
		if err := validator.Struct(ctx, database); err != nil {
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
