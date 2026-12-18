package config

import (
	"context"
	"fmt"

	"github.com/kochabx/strata/internal/strata"
)

// Load validates the complete server configuration. Command loaders below only
// validate the sections needed by that command; all loaders reject unknown keys.
func Load(ctx context.Context, path string) (*Config, error) { return loadConfig[Config](ctx, path) }

// LoadAgent loads only the agent role sections.
func LoadAgent(ctx context.Context, path string) (*AgentConfig, error) {
	return loadConfig[AgentConfig](ctx, path)
}

// LoadServer loads only the query server role sections; sources are not required.
func LoadServer(ctx context.Context, path string) (*ServerConfig, error) {
	return loadConfig[ServerConfig](ctx, path)
}

type LogSettings struct {
	Log Log `json:"log"`
}

func LoadLog(ctx context.Context, path string) (*LogSettings, error) {
	return loadConfig[LogSettings](ctx, path)
}

type StorageSettings struct {
	Storage Storage `json:"storage"`
	Log     Log     `json:"log"`
}

func LoadStorage(ctx context.Context, path string) (*StorageSettings, error) {
	return loadConfig[StorageSettings](ctx, path)
}

type DatabaseStorageSettings struct {
	Storage  Storage  `json:"storage"`
	Database Database `json:"database"`
	Log      Log      `json:"log"`
}

func LoadDatabaseStorage(ctx context.Context, path string) (*DatabaseStorageSettings, error) {
	return loadConfig[DatabaseStorageSettings](ctx, path)
}

type DatabaseSettings struct {
	Database Database `json:"database"`
	Log      Log      `json:"log"`
}

func LoadDatabase(ctx context.Context, path string) (*DatabaseSettings, error) {
	return loadConfig[DatabaseSettings](ctx, path)
}

// QuerySettings serves ls, search, cat, nodes and status. Sources are
// optional: when present (single-host install) live files are read in
// process; with cluster.enabled agents are reached over the internal RPC.
type QuerySettings struct {
	Mode     strata.Mode `json:"mode" default:"online" validate:"oneof=online archive hybrid"`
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

type ArchiveSettings struct {
	Sources  []Source `json:"sources" validate:"required,min=1,dive"`
	Archive  Archive  `json:"archive"`
	Database Database `json:"database"`
	Storage  Storage  `json:"storage"`
	Log      Log      `json:"log"`
}

func (c *ArchiveSettings) Validate(context.Context) error {
	if err := c.Archive.validate(); err != nil {
		return err
	}
	return validateSources(c.Sources)
}

func LoadArchive(ctx context.Context, path string) (*ArchiveSettings, error) {
	return loadConfig[ArchiveSettings](ctx, path)
}

type RestoreSettings struct {
	Restore  Restore  `json:"restore"`
	Database Database `json:"database"`
	Storage  Storage  `json:"storage"`
	Log      Log      `json:"log"`
}

func LoadRestore(ctx context.Context, path string) (*RestoreSettings, error) {
	return loadConfig[RestoreSettings](ctx, path)
}

type PreviewSettings struct {
	Sources []Source `json:"sources" validate:"required,min=1,dive"`
	Log     Log      `json:"log"`
}

func (p *PreviewSettings) Validate(context.Context) error { return validateSources(p.Sources) }

func LoadPreview(ctx context.Context, path string) (*PreviewSettings, error) {
	return loadConfig[PreviewSettings](ctx, path)
}

// ThawSettings shares restore selection defaults without requiring local output settings.
type ThawSettings struct {
	Storage  Storage  `json:"storage"`
	Database Database `json:"database"`
	Log      Log      `json:"log"`
	Restore  struct {
		Mode string `json:"mode" default:"latest" validate:"oneof=latest merge"`
	} `json:"restore"`
}

func LoadThaw(ctx context.Context, path string) (*ThawSettings, error) {
	return loadConfig[ThawSettings](ctx, path)
}

type ModeSettings struct {
	Mode strata.Mode `json:"mode" default:"online" validate:"oneof=online archive hybrid"`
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
