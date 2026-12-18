package app

import (
	"context"

	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/query"
)

func initializeQueryRouter(ctx context.Context, path string) (*query.Router, func(), error) {
	cfg, err := config.LoadQuery(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	redactor, err := provideRedactor(cfg.Query)
	if err != nil {
		return nil, nil, err
	}
	var backend archiveBackend
	closeBackend := func() {}
	if cfg.Mode.HasArchive() {
		backend, closeBackend, err = openArchiveBackend(ctx, cfg.Database, cfg.Storage)
		if err != nil {
			return nil, nil, err
		}
	}
	router, closeRouter, err := provideCLIRouter(provideQueryConfig(cfg.Query, redactor), cfg.Mode, cfg.Cluster, cfg.Sources, queryReadLimit(cfg.Query), backend.repository, backend.store)
	if err != nil {
		closeBackend()
		return nil, nil, err
	}
	return router, func() {
		closeRouter()
		closeBackend()
	}, nil
}

func initializeReadRuntime(ctx context.Context, path string) (*ReadRuntime, func(), error) {
	router, cleanup, err := initializeQueryRouter(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	return &ReadRuntime{Reader: router}, cleanup, nil
}
