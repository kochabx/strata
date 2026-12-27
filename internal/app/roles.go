package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"sync"
	"time"

	kitapp "github.com/kochabx/kit/app"
	"github.com/kochabx/kit/cx"
	"github.com/kochabx/kit/log"
	"github.com/kochabx/kit/x/store/pg"
	kithttp "github.com/kochabx/kit/x/transport/http"
	"github.com/kochabx/strata/internal/cluster"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/scheduler"
	"github.com/kochabx/strata/internal/storage/postgres"
	"github.com/kochabx/strata/internal/storage/s3"
	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/api"
	"github.com/kochabx/strata/internal/transport/mcp"
)

// clusterAgent is the agent side of the cluster: the internal live-read
// listener and the lease heartbeat. Both are nil when the cluster is disabled.
type clusterAgent struct {
	server    *cluster.Server
	heartbeat *cluster.Heartbeat
}

func provideClusterAgent(
	mode strata.Mode,
	cfg config.Cluster,
	id machineID,
	reader *query.NodeReader,
	sources []config.Source,
	store cluster.NodeStore,
) (*clusterAgent, error) {
	if !mode.HasOnline() || !cfg.Enabled {
		return &clusterAgent{}, nil
	}
	logger := log.Default().Slog()
	names := make([]string, len(sources))
	for i, source := range sources {
		names[i] = source.Name
	}
	cfgRPC := cluster.ServerConfig{
		Address: cfg.Agent.Address, Token: cfg.Token,
		TLS: clusterTLSConfig(cfg.TLS),
		MachineID: string(id), Sources: names, Version: Version,
		Debug: logger.Enabled(context.Background(), slog.LevelDebug), Logger: logger,
	}
	agent := &clusterAgent{}
	if store != nil {
		heartbeat, err := cluster.NewHeartbeat(cluster.HeartbeatConfig{
			MachineID: string(id), AdvertiseURL: cfg.Agent.AdvertiseURL, ListenAddress: cfg.Agent.Address,
			Sources: names, Version: Version, Interval: cfg.Agent.HeartbeatInterval, TTL: cfg.Agent.LeaseTTL,
		}, store)
		if err != nil {
			return nil, err
		}
		agent.heartbeat = heartbeat
		cfgRPC.InstanceID = heartbeat.Lease().InstanceID
	}
	server, err := cluster.NewServer(cfgRPC, reader)
	if err != nil {
		return nil, err
	}
	agent.server = server
	return agent, nil
}

// Start binds the listener before announcing the lease, so the server never
// routes to an address that is not accepting yet.
func (a *clusterAgent) Start(ctx context.Context) error {
	if a.server == nil {
		return nil
	}
	if err := a.server.Start(ctx); err != nil {
		return err
	}
	log.Info("Cluster agent listening", "address", a.server.Addr())
	if a.heartbeat == nil {
		return nil
	}
	if err := a.heartbeat.Start(ctx); err != nil {
		return errors.Join(err, a.server.Stop(ctx))
	}
	return nil
}

// Stop withdraws the lease first, then drains the listener.
func (a *clusterAgent) Stop(ctx context.Context) error {
	if a.server == nil {
		return nil
	}
	if a.heartbeat == nil {
		return a.server.Stop(ctx)
	}
	return errors.Join(a.heartbeat.Stop(ctx), a.server.Stop(ctx))
}

func (a *clusterAgent) Done() <-chan struct{} {
	if a.server == nil {
		return nil
	}
	return a.server.Done()
}

func (a *clusterAgent) Err() error {
	if a.server == nil {
		return nil
	}
	return a.server.Err()
}

type liveReadLimit int64

func queryReadLimit(cfg config.Query) liveReadLimit {
	return liveReadLimit(cfg.ReadBytesPerSecond.Int64())
}
func agentReadLimit(cfg config.Query) liveReadLimit {
	return liveReadLimit(cfg.ReadBytesPerSecond.Int64())
}

func provideNodeReader(mode strata.Mode, id machineID, sources []config.Source, limit liveReadLimit) (*query.NodeReader, func()) {
	if !mode.HasOnline() {
		return nil, func() {}
	}
	return newNodeReader(id, sources, int64(limit))
}

// provideStandaloneRouter serves `strata run`: live files in process, no network hop.
func provideStandaloneRouter(
	cfg query.Config,
	mode strata.Mode,
	reader *query.NodeReader,
	repo *postgres.Repository,
	store *s3.Store,
	service *ingest.Service,
) *query.Router {
	cfg.Mode = mode
	var nodes query.Nodes
	if mode.HasOnline() {
		nodes = query.NewDirectNodes(reader)
	}
	return newRouter(cfg, repo, objectOpener{store}, store, nodes, serviceJobs{service})
}

func provideFileHandler(router *query.Router) *api.FileHandler { return api.NewFileHandler(router) }

func sourcesReady(sources []config.Source) error {
	for _, source := range sources {
		info, err := os.Stat(source.Path)
		if err != nil {
			return err
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("source path must be a regular file or directory")
		}
	}
	return nil
}

func apiCredentials(in []credential) []api.Credential {
	out := make([]api.Credential, len(in))
	for i, c := range in {
		out[i] = api.Credential{Token: c.token, Principal: c.principal}
	}
	return out
}

// httpConfig builds the shared listener settings for every role.
func httpConfig(server config.Server, ready func(context.Context) error, gauges func() map[string]float64) api.Config {
	return api.Config{
		Ready:          ready,
		Gauges:         gauges,
		Address:        server.HTTP.Address,
		QueryTimeout:   server.HTTP.QueryTimeout,
		OpenAPIEnabled: server.OpenAPI.Enabled,
		Auth: api.AuthConfig{
			Enabled:        server.Auth.Enabled,
			Credentials:    apiCredentials(authPrincipals(server.Auth, config.ScopeAPI)),
			MCPCredentials: apiCredentials(authPrincipals(server.Auth, config.ScopeMCP)),
		},
	}
}

// withQuery adds the read path: MCP over HTTP, cache and fan-out metrics.
func withQuery(
	cfg api.Config,
	mcpCfg config.MCP,
	router *query.Router,
	client *cluster.Client,
) api.Config {
	if len(cfg.Auth.MCPCredentials) > 0 {
		metrics := mcp.NewMetrics()
		cfg.Collectors = append(cfg.Collectors, metrics.Collectors()...)
		cfg.MCPHandler = mcp.HTTPHandler(newMCPServer(router, nil, mcpCfg, cfg.QueryTimeout, metrics))
	}
	base := cfg.Gauges
	cfg.Gauges = func() map[string]float64 {
		values := map[string]float64{}
		if base != nil {
			values = base()
		}
		maps.Copy(values, queryGauges(router))
		return values
	}
	cfg.Counters = queryCounters(router, client)
	return cfg
}

func schemaReady(db *pg.Client) func(context.Context) error {
	return cacheReady(2*time.Second, func(ctx context.Context) error {
		return postgres.CheckSchema(ctx, db.Pool())
	})
}

func cacheReady(ttl time.Duration, check func(context.Context) error) func(context.Context) error {
	var mu sync.Mutex
	var expires time.Time
	var lastErr error
	return func(ctx context.Context) error {
		mu.Lock()
		if time.Now().Before(expires) {
			err := lastErr
			mu.Unlock()
			return err
		}
		mu.Unlock()
		err := check(ctx)
		mu.Lock()
		lastErr = err
		expires = time.Now().Add(ttl)
		mu.Unlock()
		return err
	}
}

// provideRunHTTPConfig: `strata run` checks the schema and local sources.
func provideRunHTTPConfig(cfg *config.Config, db *pg.Client, metrics *runtimeMetrics, router *query.Router, service *ingest.Service) api.Config {
	out := withQuery(httpConfig(cfg.Server, roleReady(db, cfg.Sources), metrics.Snapshot), cfg.Query.MCP, router, nil)
	if service != nil {
		out.Observations = service
		addDiskCounters(&out, service)
	}
	return out
}

func addDiskCounters(out *api.Config, service *ingest.Service) {
	base := out.Counters
	out.Counters = func() map[string]float64 {
		values := map[string]float64{}
		if base != nil {
			maps.Copy(values, base())
		}
		values["strata_ingest_disk_checks_total"] = float64(service.DiskChecks())
		return values
	}
}

func roleReady(db *pg.Client, sources []config.Source) func(context.Context) error {
	return cacheReady(2*time.Second, func(ctx context.Context) error {
		if db != nil {
			if err := postgres.CheckSchema(ctx, db.Pool()); err != nil {
				return err
			}
		}
		return sourcesReady(sources)
	})
}

func provideAgentHTTPConfig(cfg *config.Config, db *pg.Client, metrics *runtimeMetrics, service *ingest.Service) api.Config {
	out := httpConfig(config.Server{HTTP: cfg.Server.HTTP}, roleReady(db, cfg.Sources), metrics.Snapshot)
	if service != nil {
		out.Observations = service
		addDiskCounters(&out, service)
	}
	return out
}

type serverQuery struct {
	router  *query.Router
	client  *cluster.Client
	cleanup func()
}

func (*serverQuery) Start(context.Context) error  { return nil }
func (q *serverQuery) Stop(context.Context) error { q.cleanup(); return nil }

func provideServerHTTPConfig(cfg *config.Config, db *pg.Client, metrics *runtimeMetrics, q *serverQuery) api.Config {
	return withQuery(httpConfig(cfg.Server, roleReady(db, nil), metrics.Snapshot), cfg.Query.MCP, q.router, q.client)
}

// component registers one lifecycle value in the container.
type component func(*cx.Container) error

func supply[T any](name string, value T, options ...cx.ProvideOption) component {
	return func(c *cx.Container) error { return c.Supply(cx.NewKey[T](name), value, options...) }
}

// buildApplication registers components in start order, then the HTTP server.
// componentStopTimeout = max(10s, archive.shutdownTimeout).
func buildApplication(
	archiveStop time.Duration,
	server *kithttp.Server,
	components ...component,
) (*kitapp.Application, error) {
	componentStop, shutdown := shutdownBudget(archiveStop)
	container := cx.New(
		cx.WithShutdownTimeout(shutdown),
		cx.WithComponentStopTimeout(componentStop),
		cx.WithRollbackTimeout(shutdown),
	)
	for _, register := range append(components, supply("app:server:0", kitapp.Server(server))) {
		if err := register(container); err != nil {
			return nil, fmt.Errorf("register component: %w", err)
		}
	}
	return kitapp.New(
		kitapp.WithContainer(container),
		kitapp.WithShutdownTimeout(shutdown),
		kitapp.WithLogger(log.Default().Slog()),
	)
}

type liveCloser struct {
	once  sync.Once
	close func()
}

func (l *liveCloser) Start(context.Context) error { return nil }

func (l *liveCloser) Stop(context.Context) error {
	if l != nil && l.close != nil {
		l.once.Do(l.close)
	}
	return nil
}

var databaseKey = cx.NewKey[*pg.Client]("db")
var archiveServiceKey = cx.NewKey[*ingest.Service]("archive-service")
var liveFilesKey = cx.NewKey[*liveCloser]("live-files")

// newArchiveWorkerApplication registers the shared lifecycle for run and agent.
func newArchiveWorkerApplication(
	cfg config.Archive,
	db *pg.Client,
	metrics *runtimeMetrics,
	liveClose *liveCloser,
	service *ingest.Service,
	scheduler *scheduler.Scheduler,
	agent *clusterAgent,
	server *kithttp.Server,
) (*kitapp.Application, error) {
	return buildApplication(cfg.ShutdownTimeout, server,
		supply("db", db),
		supply("runtime-metrics", metrics),
		supply("live-files", liveClose),
		supply("archive-service", service),
		supply("scheduler", scheduler, cx.DependsOn(databaseKey, archiveServiceKey)),
		supply("cluster-agent", agent, cx.DependsOn(databaseKey, archiveServiceKey, liveFilesKey)),
	)
}

// newServerApplication: `strata server`, the stateless query plane.
func newServerApplication(
	queryTimeout time.Duration,
	db *pg.Client,
	q *serverQuery,
	metrics *runtimeMetrics,
	server *kithttp.Server,
) (*kitapp.Application, error) {
	return buildApplication(queryTimeout, server,
		supply("db", db),
		supply("server-query", q, cx.DependsOn(databaseKey)),
		supply("runtime-metrics", metrics),
	)
}

func newOnlineWorkerApplication(metrics *runtimeMetrics, liveClose *liveCloser, agent *clusterAgent, server *kithttp.Server) (*kitapp.Application, error) {
	return buildApplication(0, server,
		supply("runtime-metrics", metrics),
		supply("live-files", liveClose),
		supply("cluster-agent", agent, cx.DependsOn(liveFilesKey)),
	)
}

func newOnlineServerApplication(queryTimeout time.Duration, metrics *runtimeMetrics, q *serverQuery, server *kithttp.Server) (*kitapp.Application, error) {
	return buildApplication(queryTimeout, server, supply("runtime-metrics", metrics), supply("server-query", q))
}
