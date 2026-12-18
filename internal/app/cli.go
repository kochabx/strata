package app

import (
	"context"
	"fmt"

	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/strata"
)

// WithConfigSnapshot loads the configuration once and attaches it to ctx.
func WithConfigSnapshot(ctx context.Context, path string) (context.Context, error) {
	return config.WithSnapshot(ctx, path)
}

// LogLevel returns the configured log level name.
func LogLevel(ctx context.Context, path string) (string, error) {
	settings, err := config.LoadLog(ctx, path)
	if err != nil {
		return "", err
	}
	return settings.Log.Level, nil
}

func requireArchive(ctx context.Context, path string) error {
	mode, err := config.LoadMode(ctx, path)
	if err != nil {
		return err
	}
	if !mode.HasArchive() {
		return fmt.Errorf("%w: this command requires mode: archive or hybrid", strata.ErrInvalidInput)
	}
	return nil
}
