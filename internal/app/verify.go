package app

import (
	"context"

	"github.com/kochabx/strata/internal/storage"
	"github.com/kochabx/strata/internal/strata"
)

type verifyRuntime struct {
	history storage.ArchiveHistoryReader
	writer  storage.ObjectObservationWriter
	store   storage.ObjectInspector
}

func newVerifyRuntime(
	history storage.ArchiveHistoryReader,
	writer storage.ObjectObservationWriter,
	store storage.ObjectInspector,
) *verifyRuntime {
	return &verifyRuntime{history: history, writer: writer, store: store}
}

func Verify(ctx context.Context, path string, criteria strata.Filter, emit func(storage.VerifyResult) error) error {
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
	return storage.Verify(ctx, runtime.history, runtime.writer, runtime.store, criteria, emit)
}
