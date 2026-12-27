package app

import (
	"context"
	"io"
	"sync"
	"time"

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

func provideQueryConfig(cfg config.Query, sources []config.Source, redactor *content.Redactor) query.Config {
	var sourceTime map[string]strata.TimeConfig
	for _, s := range sources {
		tc := s.Domain().Time
		if tc.Field == "" {
			continue
		}
		if sourceTime == nil {
			sourceTime = make(map[string]strata.TimeConfig)
		}
		sourceTime[s.Name] = tc
	}
	return query.Config{
		ScanChunkBytes:    cfg.ScanChunkBytes.Int64(),
		ScanChunkTimeout:  cfg.ScanChunkTimeout,
		CacheBytes:        cfg.Cache.MaxBytes.Int64(),
		CacheTTL:          cfg.Cache.TTL,
		CacheDiskPath:     cfg.Cache.DiskPath,
		CacheDiskMaxBytes: cfg.Cache.DiskMaxBytes.Int64(),
		Redactor:          redactor,
		SearchConcurrency: cfg.SearchConcurrency,
		SourceTime:        sourceTime,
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

func (o objectOpener) RangeReads() int64 { return o.store.RangeReads() }

// liveStore adapts the os.Root sandbox to the query port.
type liveStore struct{ *fs.LiveFiles }

func (h liveStore) Open(ctx context.Context, source, name string) (query.LiveFile, error) {
	return h.LiveFiles.Open(ctx, source, name)
}

func (h liveStore) OpenLeased(ctx context.Context, source, name, identity string) (query.LiveFile, error) {
	return h.LiveFiles.OpenLeased(ctx, source, name, identity)
}

func newNodeReader(id machineID, sources []config.Source, readBytesPerSecond int64) (*query.NodeReader, func()) {
	live := fs.NewLiveFiles(archiveSources(sources), readBytesPerSecond)
	live.StartWatcher()
	return query.NewNodeReader(string(id), liveStore{live}), func() { _ = live.Close() }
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

func clusterTLSConfig(cfg config.ClusterTLS) cluster.TLSConfig {
	return cluster.TLSConfig{
		Enabled:    cfg.Enabled,
		CertFile:   cfg.CertFile,
		KeyFile:    cfg.KeyFile,
		CAFile:     cfg.CAFile,
		ServerName: cfg.ServerName,
	}
}

func clusterClientConfig(cfg config.Cluster) cluster.ClientConfig {
	return cluster.ClientConfig{
		Token:       cfg.Token,
		TLS:         clusterTLSConfig(cfg.TLS),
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
	return clusterClient(cfg, &cachedNodeLister{inner: repo, ttl: 2 * time.Second})
}

// cachedNodeLister caches active agent leases for a short TTL so uncached
// single-RPC calls do not repeatedly query PostgreSQL and unmarshal JSONB.
type cachedNodeLister struct {
	inner   cluster.NodeLister
	ttl     time.Duration
	mu      sync.RWMutex
	nodes   []strata.NodeLease
	expires time.Time
}

func (c *cachedNodeLister) ListActiveNodes(ctx context.Context) ([]strata.NodeLease, error) {
	now := time.Now()
	c.mu.RLock()
	if now.Before(c.expires) {
		nodes := c.nodes
		c.mu.RUnlock()
		return nodes, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Now().Before(c.expires) {
		return c.nodes, nil
	}
	nodes, err := c.inner.ListActiveNodes(ctx)
	if err != nil {
		if c.nodes != nil {
			return c.nodes, nil
		}
		return nil, err
	}
	c.nodes = nodes
	c.expires = time.Now().Add(c.ttl)
	return nodes, nil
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

func newRoleRouter(cfg query.Config, repo *postgres.Repository, store *s3.Store, nodes query.Nodes) *query.Router {
	if cfg.Mode == strata.ModeOnline {
		return newRouter(cfg, nil, nil, nil, nodes, nil)
	}
	return newRouter(cfg, repo, objectOpener{store}, store, nodes, repoJobs{repo})
}

func provideServerRouter(cfg query.Config, mode strata.Mode, clusterCfg config.Cluster, repo *postgres.Repository, store *s3.Store) (*serverQuery, func(), error) {
	cfg.Mode = mode
	var client *cluster.Client
	var err error
	cleanup := func() {}
	if mode == strata.ModeOnline {
		client, cleanup, err = clusterNodesWithDiscovery(clusterCfg)
	} else {
		client, err = clusterNodes(mode, clusterCfg, repo)
		if client != nil {
			cleanup = func() { _ = client.Close() }
		}
	}
	if err != nil {
		return nil, nil, err
	}
	var nodes query.Nodes
	if client != nil {
		nodes = client
	}
	cleanup = sync.OnceFunc(cleanup)
	return &serverQuery{router: newRoleRouter(cfg, repo, store, nodes), client: client, cleanup: cleanup}, cleanup, nil
}

func provideCLIRouter(cfg query.Config, mode strata.Mode, clusterCfg config.Cluster, sources []config.Source, limit liveReadLimit, repo *postgres.Repository, store *s3.Store) (*query.Router, func(), error) {
	if mode.HasOnline() && !clusterCfg.Enabled && len(sources) > 0 {
		nodes, closeNodes, err := directNodes(sources, limit)
		if err != nil {
			return nil, nil, err
		}
		cfg.Mode = mode
		return newRoleRouter(cfg, repo, store, nodes), closeNodes, nil
	}
	server, cleanup, err := provideServerRouter(cfg, mode, clusterCfg, repo, store)
	if err != nil {
		return nil, nil, err
	}
	return server.router, cleanup, nil
}

func directNodes(sources []config.Source, limit liveReadLimit) (query.Nodes, func(), error) {
	id, err := provideMachineID()
	if err != nil {
		return nil, nil, err
	}
	reader, closeReader := newNodeReader(id, sources, int64(limit))
	return query.NewDirectNodes(reader), closeReader, nil
}

// queryCounters exposes frame cache and fan-out activity as counters.
func queryCounters(router *query.Router, client *cluster.Client) func() map[string]float64 {
	return func() map[string]float64 {
		files, bytes := router.ScanStats()
		bloomFiles, bloomFrames := router.BloomStats()
		values := map[string]float64{
			"strata_query_scanned_files_total":       float64(files),
			"strata_query_scanned_bytes_total":       float64(bytes),
			"strata_query_bloom_skipped_files_total": float64(bloomFiles),
			"strata_query_bloom_skipped_frames_total": float64(bloomFrames),
			"strata_archive_range_reads_total":       float64(router.ArchiveRangeReads()),
		}
		if cache := router.Cache(); cache != nil {
			hits, misses, _ := cache.Stats()
			values["strata_query_cache_hits_total"] = float64(hits)
			values["strata_query_cache_misses_total"] = float64(misses)
			loads, waiters, evictions, _ := cache.LoadStats()
			values["strata_query_cache_loads_total"] = float64(loads)
			values["strata_query_cache_waiters_total"] = float64(waiters)
			values["strata_query_cache_evictions_total"] = float64(evictions)
			diskHits, diskMisses, _ := cache.DiskStats()
			values["strata_query_disk_cache_hits_total"] = float64(diskHits)
			values["strata_query_disk_cache_misses_total"] = float64(diskMisses)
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
		_, _, _, inflight := cache.LoadStats()
		_, _, diskBytes := cache.DiskStats()
		return map[string]float64{
			"strata_query_cache_bytes":          float64(bytes),
			"strata_query_cache_inflight_bytes": float64(inflight),
			"strata_query_disk_cache_bytes":     float64(diskBytes),
		}
	}
	return nil
}

// newMCPServer builds the read-only tool server. Thawing cold archives is
// a CLI operation (strata storage thaw), never an agent tool.
func newMCPServer(router *query.Router, principal *strata.Principal, cfg config.MCP, timeout time.Duration, metrics *mcp.Metrics) *mcpsdk.Server {
	return mcp.New(router, mcp.Options{
		Principal:      principal,
		Metrics:        metrics,
		Version:        Version,
		OnlineOnly:     !router.ArchivesEnabled(),
		MaxResultBytes: int(cfg.MaxResultBytes.Int64()),
		ToolTimeout:    timeout,
	})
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
