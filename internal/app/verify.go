package app

import (
	"context"

	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/strata"
)

type verifyRuntime struct {
	history restore.ArchiveHistoryReader
	writer  restore.ObjectObservationWriter
	store   restore.ObjectInspector
}

func newVerifyRuntime(
	history restore.ArchiveHistoryReader,
	writer restore.ObjectObservationWriter,
	store restore.ObjectInspector,
) *verifyRuntime {
	return &verifyRuntime{history: history, writer: writer, store: store}
}

func Verify(ctx context.Context, path string, criteria strata.Filter, emit func(restore.VerifyResult) error) error {
	if err := criteria.Validate(); err != nil {
		return err
	}
	if err := requireArchive(ctx, path); err != nil {
		return err
	}
	runtime, cleanup, err := initializeVerifyRuntime(ctx, path)
	if err != nil {
		return err
	}
	defer cleanup()
	return restore.Verify(ctx, runtime.history, runtime.writer, runtime.store, criteria, emit)
}
