package app

import (
	"context"
	"io"
	"iter"

	"github.com/kochabx/strata/internal/cluster"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/storage/postgres"
	"github.com/kochabx/strata/internal/storage/s3"
	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/mcp"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// machineID is this host's stable identity.
type machineID string

func provideMachineID() (machineID, error) {
	id, err := fs.MachineID()
	return machineID(id), err
}

func provideRedactor(cfg config.Query) (*content.Redactor, error) {
	if !cfg.Redact.Enabled {
		return nil, nil
	}
	rules := make([]strata.RedactRule, len(cfg.Redact.Rules))
	for i, r := range cfg.Redact.Rules {
		rules[i] = strata.RedactRule{
			Name:        r.Name,
			Pattern:     r.Pattern,
			Replacement: r.Replacement,
			KeepPrefix:  r.KeepPrefix,
			KeepSuffix:  r.KeepSuffix,
			Sources:     r.Sources,
			Searchable:  r.Searchable,
		}
	}
	return content.NewRedactor(cfg.Redact.Builtins, rules)
}

func provideQueryConfig(cfg config.Query, redactor *content.Redactor) query.Config {
	return query.Config{
		ScanChunkBytes:    cfg.ScanChunkBytes.Int64(),
		ScanChunkTimeout:  cfg.ScanChunkTimeout,
		CacheBytes:        cfg.Cache.MaxBytes.Int64(),
		CacheTTL:          cfg.Cache.TTL,
		Redactor:          redactor,
		SearchConcurrency: cfg.SearchConcurrency,
	}
}

// objectOpener gives the query router ranged access to S3 objects.
type objectOpener struct{ store *s3.Store }

func (o objectOpener) ReaderAt(ctx context.Context, key string, size int64) io.ReaderAt {
	return o.store.RangeReader(ctx, key, size)
}

func (o objectOpener) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	return o.store.Open(ctx, key)
}

// hotStore adapts the os.Root sandbox to the query port.
type hotStore struct{ files *fs.HotFiles }

func (h hotStore) List(ctx context.Context, req strata.LocalFilesRequest) iter.Seq2[strata.FileInfo, error] {
	return h.files.List(ctx, req)
}

func (h hotStore) Open(ctx context.Context, source, name string) (query.HotFile, error) {
	return h.files.Open(ctx, source, name)
}

func (h hotStore) Sources() []string { return h.files.Sources() }

func newLocal(id machineID, sources []config.Source, readBytesPerSecond int64) *query.Local {
	return query.NewLocal(string(id), hotStore{fs.NewHotFiles(archiveSources(sources), readBytesPerSecond)})
}

// repoJobs reads durable job records (server and CLI roles).
type repoJobs struct{ repo *postgres.Repository }

func (j repoJobs) JobStatus(ctx context.Context, id string) (any, error) {
	record, err := j.repo.LoadJob(ctx, id)
	if err != nil {
		return nil, err
	}
	return &record.Job, nil
}

// serviceJobs reads live and durable jobs from the local archive service.
type serviceJobs struct{ service *ingest.Service }

func (j serviceJobs) JobStatus(ctx context.Context, id string) (any, error) {
	return j.service.Status(ctx, id)
}

func newRouter(cfg query.Config, archives query.ArchiveReader, objects query.ObjectOpener, thaw query.ThawStatusReader, nodes query.Nodes, jobs query.JobReader) *query.Router {
	return query.NewRouter(cfg, query.Deps{Archives: archives, Objects: objects, Thaw: thaw, Nodes: nodes, Jobs: jobs})
}

func clusterClientConfig(cfg config.Cluster) cluster.ClientConfig {
	return cluster.ClientConfig{
		Token:       cfg.Token,
		DialTimeout: cfg.Server.DialTimeout,
		NodeTimeout: cfg.Server.NodeTimeout,
	}
}

func clusterClient(cfg config.Cluster, nodes cluster.NodeLister) (*cluster.Client, error) {
	return cluster.NewClient(clusterClientConfig(cfg), nodes)
}

func clusterNodes(mode strata.Mode, cfg config.Cluster, repo *postgres.Repository) (*cluster.Client, error) {
	if !mode.HasOnline() || !cfg.Enabled {
		return nil, nil
	}
	return clusterClient(cfg, repo)
}

func clusterNodesWithDiscovery(cfg config.Cluster) (*cluster.Client, func(), error) {
	if !cfg.Enabled {
		return nil, func() {}, nil
	}
	discovery, err := cluster.NewEndpointDiscovery(cluster.DiscoveryConfig{Client: clusterClientConfig(cfg), Endpoints: cfg.Server.Discovery.Endpoints, TTL: cfg.Server.Discovery.TTL})
	if err != nil {
		return nil, nil, err
	}
	client, err := clusterClient(cfg, discovery)
	if err != nil {
		_ = discovery.Close()
		return nil, nil, err
	}
	return client, func() { _ = client.Close(); _ = discovery.Close() }, nil
}

func provideServerRouter(cfg query.Config, mode strata.Mode, clusterCfg config.Cluster, repo *postgres.Repository, store *s3.Store) (*serverQuery, func(), error) {
	cfg.Mode = mode
	if mode == strata.ModeOnline {
		client, cleanup, err := clusterNodesWithDiscovery(clusterCfg)
		if err != nil {
			return nil, nil, err
		}
		var nodes query.Nodes
		if client != nil {
			nodes = client
		}
		return &serverQuery{router: newRouter(cfg, nil, nil, nil, nodes, nil), client: client, cleanup: cleanup}, cleanup, nil
	}
	client, err := clusterNodes(mode, clusterCfg, repo)
	if err != nil {
		return nil, nil, err
	}
	var nodes query.Nodes
	cleanup := func() {}
	if client != nil {
		nodes = client
		cleanup = func() { _ = client.Close() }
	}
	return &serverQuery{router: newRouter(cfg, repo, objectOpener{store}, store, nodes, repoJobs{repo}), client: client, cleanup: cleanup}, cleanup, nil
}

func provideCLIRouter(cfg query.Config, mode strata.Mode, clusterCfg config.Cluster, sources []config.Source, limit hotReadLimit, repo *postgres.Repository, store *s3.Store) (*query.Router, func(), error) {
	if mode.HasOnline() && !clusterCfg.Enabled && len(sources) > 0 {
		nodes, err := localNodes(sources, limit)
		if err != nil {
			return nil, nil, err
		}
		cfg.Mode = mode
		if mode == strata.ModeOnline {
			return newRouter(cfg, nil, nil, nil, nodes, nil), func() {}, nil
		}
		return newRouter(cfg, repo, objectOpener{store}, store, nodes, repoJobs{repo}), func() {}, nil
	}
	server, cleanup, err := provideServerRouter(cfg, mode, clusterCfg, repo, store)
	if err != nil {
		return nil, nil, err
	}
	return server.router, cleanup, nil
}

func localNodes(sources []config.Source, limit hotReadLimit) (query.Nodes, error) {
	id, err := provideMachineID()
	if err != nil {
		return nil, err
	}
	return query.NewLocalNodes(newLocal(id, sources, int64(limit))), nil
}

// queryCounters exposes frame cache and fan-out activity as counters.
func queryCounters(router *query.Router, client *cluster.Client) func() map[string]float64 {
	return func() map[string]float64 {
		values := map[string]float64{}
		if cache := router.Cache(); cache != nil {
			hits, misses, _ := cache.Stats()
			values["strata_query_cache_hits_total"] = float64(hits)
			values["strata_query_cache_misses_total"] = float64(misses)
		}
		if client != nil {
			calls, failures, seconds := client.Stats()
			values["strata_cluster_rpc_calls_total"] = float64(calls)
			values["strata_cluster_rpc_failures_total"] = float64(failures)
			values["strata_cluster_rpc_duration_seconds_total"] = seconds
		}
		return values
	}
}

func queryGauges(router *query.Router) map[string]float64 {
	if cache := router.Cache(); cache != nil {
		_, _, bytes := cache.Stats()
		return map[string]float64{"strata_query_cache_bytes": float64(bytes)}
	}
	return nil
}

// newMCPServer builds the read-only tool server. Thawing cold archives is
// a CLI operation (strata storage thaw), never an agent tool.
func newMCPServer(router *query.Router, principal *strata.Principal) *mcpsdk.Server {
	return mcp.New(router, mcp.Options{Principal: principal, Version: Version, OnlineOnly: !router.ArchivesEnabled()})
}

// authPrincipals returns the server.auth.tokens entries accepted for scope.
func authPrincipals(cfg config.Auth, scope string) []credential {
	out := make([]credential, 0, len(cfg.Tokens))
	for _, t := range cfg.Tokens {
		if t.Allows(scope) {
			out = append(out, credential{t.Value, strata.Principal{Name: t.Name, AllowedSources: t.AllowedSources}})
		}
	}
	return out
}

type credential struct {
	token     string
	principal strata.Principal
}
