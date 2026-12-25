package app

import (
	"context"
	"sync"

	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/query"
)

func initializeQueryRuntime(ctx context.Context, path string) (*query.Router, config.MCP, func(), error) {
	cfg, err := config.LoadQuery(ctx, path)
	if err != nil {
		return nil, config.MCP{}, nil, err
	}
	redactor, err := provideRedactor(cfg.Query)
	if err != nil {
		return nil, config.MCP{}, nil, err
	}
	router, cleanup, err := openQueryResources(
		func() (archiveBackend, func(), error) {
			if cfg.Mode.HasArchive() {
				return openArchiveBackend(ctx, cfg.Database, cfg.Storage)
			}
			return archiveBackend{}, func() {}, nil
		},
		func(backend archiveBackend) (*query.Router, func(), error) {
			return provideCLIRouter(provideQueryConfig(cfg.Query, cfg.Sources, redactor), cfg.Mode, cfg.Cluster, cfg.Sources,
				queryReadLimit(cfg.Query), backend.repository, backend.store)
		},
	)
	if err != nil {
		return nil, config.MCP{}, nil, err
	}
	return router, cfg.Query.MCP, cleanup, nil
}

func openQueryResources(
	openBackend func() (archiveBackend, func(), error),
	openRouter func(archiveBackend) (*query.Router, func(), error),
) (*query.Router, func(), error) {
	backend, closeBackend, err := openBackend()
	if err != nil {
		return nil, nil, err
	}
	router, closeRouter, err := openRouter(backend)
	if err != nil {
		closeBackend()
		return nil, nil, err
	}
	return router, sync.OnceFunc(func() {
		defer closeBackend()
		closeRouter()
	}), nil
}

func initializeQueryRouter(ctx context.Context, path string) (*query.Router, func(), error) {
	router, _, cleanup, err := initializeQueryRuntime(ctx, path)
	return router, cleanup, err
}

func initializeReadRuntime(ctx context.Context, path string) (*ReadRuntime, func(), error) {
	router, cleanup, err := initializeQueryRouter(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	return &ReadRuntime{Reader: router}, cleanup, nil
}
