package app

import (
	"context"

	"github.com/kochabx/kit/app"
	kithttp "github.com/kochabx/kit/x/transport/http"
	"github.com/kochabx/strata/internal/cluster"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/api"
)

func initializeApp(ctx context.Context, path string) (*app.Application, func(), error) {
	cfg, err := config.Load(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	redactor, err := provideRedactor(cfg.Query)
	if err != nil {
		return nil, nil, err
	}
	deps, cleanup, err := assembleAgent(ctx, cfg.Mode, cfg.Database, cfg.Storage, cfg.Archive, cfg.Sources, cfg.Cluster, queryReadLimit(cfg.Query))
	if err != nil {
		return nil, nil, err
	}
	metrics := provideRuntimeMetrics(cfg.Sources, deps.backend.repository)
	queryCfg := provideQueryConfig(cfg.Query, cfg.Sources, redactor)
	router := provideStandaloneRouter(queryCfg, cfg.Mode, deps.reader, deps.backend.repository, deps.backend.store, deps.service)
	http := api.NewHTTPServer(provideRunHTTPConfig(cfg, deps.backend.db, metrics, router, deps.service), provideFileHandler(router))
	return finishWorkerApplication(cfg.Mode, cfg.Archive, cfg.Sources, deps, metrics, http, cleanup)
}

func initializeAgent(ctx context.Context, path string) (*app.Application, func(), error) {
	cfg, err := config.LoadAgent(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	deps, cleanup, err := assembleAgent(ctx, cfg.Mode, cfg.Database, cfg.Storage, cfg.Archive, cfg.Sources, cfg.Cluster, agentReadLimit(cfg.Query))
	if err != nil {
		return nil, nil, err
	}
	metrics := provideRuntimeMetrics(cfg.Sources, deps.backend.repository)
	http := api.NewHTTPServer(provideAgentHTTPConfig(cfg, deps.backend.db, metrics, deps.service), nil)
	return finishWorkerApplication(cfg.Mode, cfg.Archive, cfg.Sources, deps, metrics, http, cleanup)
}

func finishWorkerApplication(mode strata.Mode, archive config.Archive, sources []config.Source, deps agentDependencies, metrics *runtimeMetrics, http *kithttp.Server, cleanup func()) (*app.Application, func(), error) {
	var application *app.Application
	var err error
	if mode.HasArchive() {
		tasks, scheduleErr := newArchiveScheduler(archive, sources, deps.service)
		if scheduleErr != nil {
			cleanup()
			return nil, nil, scheduleErr
		}
		application, err = newArchiveWorkerApplication(archive, deps.backend.db, metrics, deps.liveClose, deps.service, tasks, deps.agent, http)
	} else {
		application, err = newOnlineWorkerApplication(metrics, deps.liveClose, deps.agent, http)
	}
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return application, cleanup, nil
}

// agentDependencies are shared by the standalone and dedicated ingest roles.
type agentDependencies struct {
	backend   archiveBackend
	service   *ingest.Service
	reader    *query.NodeReader
	liveClose *liveCloser
	agent     *clusterAgent
}

func assembleAgent(ctx context.Context, mode strata.Mode, db config.Database, storage config.Storage, archive config.Archive, sources []config.Source, clusterCfg config.Cluster, limit liveReadLimit) (agentDependencies, func(), error) {
	id, err := provideMachineID()
	if err != nil {
		return agentDependencies{}, nil, err
	}
	var backend archiveBackend
	var service *ingest.Service
	var nodes cluster.NodeStore
	cleanup := func() {}
	if mode.HasArchive() {
		backend, service, cleanup, err = openIngest(ctx, db, storage, archive, sources)
		if err != nil {
			return agentDependencies{}, nil, err
		}
		nodes = backend.repository
	}
	reader, closeReader := provideNodeReader(mode, id, sources, limit)
	lc := &liveCloser{close: closeReader}
	agent, err := provideClusterAgent(mode, clusterCfg, id, reader, sources, nodes)
	if err != nil {
		_ = lc.Stop(context.Background())
		cleanup()
		return agentDependencies{}, nil, err
	}
	return agentDependencies{backend: backend, service: service, reader: reader, liveClose: lc, agent: agent}, func() {
		_ = lc.Stop(context.Background())
		cleanup()
	}, nil
}

func initializeServer(ctx context.Context, path string) (*app.Application, func(), error) {
	cfg, err := config.LoadServer(ctx, path)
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
	q, closeQuery, err := provideServerRouter(provideQueryConfig(cfg.Query, cfg.Sources, redactor), cfg.Mode, cfg.Cluster, backend.repository, backend.store)
	if err != nil {
		closeBackend()
		return nil, nil, err
	}
	cleanup := func() {
		closeQuery()
		closeBackend()
	}
	metrics := provideRuntimeMetrics(nil, backend.repository)
	http := api.NewHTTPServer(provideServerHTTPConfig(cfg, backend.db, metrics, q), provideFileHandler(q.router))
	var application *app.Application
	if cfg.Mode.HasArchive() {
		application, err = newServerApplication(cfg.Server.HTTP.QueryTimeout, backend.db, q, metrics, http)
	} else {
		application, err = newOnlineServerApplication(cfg.Server.HTTP.QueryTimeout, metrics, q, http)
	}
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return application, cleanup, nil
}
