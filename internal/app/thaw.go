package app

import (
	"context"

	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/strata"
)

type thawRuntime struct {
	mode  strata.RestoreMode
	repo  restore.ArchiveRestoreReader
	store restore.ObjectThawer
}

func newThawRuntime(
	settings *config.Config,
	repo restore.ArchiveRestoreReader,
	store restore.ObjectThawer,
) *thawRuntime {
	return &thawRuntime{mode: strata.RestoreMode(settings.Restore.Mode), repo: repo, store: store}
}

func Thaw(ctx context.Context, path string, command restore.ThawCommand, emit func(restore.ThawResult) error) error {
	if err := command.Validate(); err != nil {
		return err
	}
	if err := requireArchive(ctx, path); err != nil {
		return err
	}
	runtime, cleanup, err := initializeThawRuntime(ctx, path)
	if err != nil {
		return err
	}
	defer cleanup()
	if command.Mode == "" {
		command.Mode = runtime.mode
	}
	return restore.Thaw(ctx, runtime.repo, runtime.store, command, emit)
}
