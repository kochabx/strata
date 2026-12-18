package config

import (
	"context"
)

// Log log configuration
type Log struct {
	Level string `json:"level" default:"info" validate:"oneof=debug info warn error fatal"`
}

type LogSettings struct {
	Log Log `json:"log"`
}

func LoadLog(ctx context.Context, path string) (*LogSettings, error) {
	return loadConfig[LogSettings](ctx, path)
}
