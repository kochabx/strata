package api

import (
	"context"
	"net/http"
	"time"

	"github.com/kochabx/kit/log"
	kithttp "github.com/kochabx/kit/x/transport/http"
	"github.com/kochabx/kit/x/transport/http/prom"
	"github.com/kochabx/strata/docs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Config struct {
	Collectors            []prometheus.Collector
	Observations          ObservationReader
	QueryTimeout          time.Duration
	MaxConcurrentRequests int
	Ready                 func(context.Context) error
	Gauges                func() map[string]float64
	Counters              func() map[string]float64
	Address               string
	OpenAPIEnabled        bool
	MCPHandler            http.Handler
	Auth                  AuthConfig
}

func NewHTTPServer(cfg Config, fileHandler *FileHandler) *kithttp.Server {
	logger := log.Default().Slog()
	timeout := cfg.QueryTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	mux := http.NewServeMux()
	keys := newKeyring(cfg.Auth.Credentials)
	maxConcurrent := cfg.MaxConcurrentRequests
	if maxConcurrent <= 0 {
		maxConcurrent = 32
	}
	querySem := make(chan struct{}, maxConcurrent)
	fastSem := make(chan struct{}, max(16, maxConcurrent/2))
	v1Wrap := func(next http.Handler) http.Handler {
		heavy := concurrencyLimitHandler(querySem, next)
		fast := concurrencyLimitHandler(fastSem, next)
		split := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case SearchPath, AggregatePath:
				heavy.ServeHTTP(w, r)
			default:
				fast.ServeHTTP(w, r)
			}
		})
		h := timeoutHandler(timeout, split)
		if cfg.Auth.Enabled {
			h = keys.requireAuth("strata")(h)
		}
		return h
	}
	fileHandler.RegisterRoutes(mux, v1Wrap)

	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if cfg.Ready != nil {
			if err := cfg.Ready(ctx); err != nil {
				logger.Warn("readiness check failed", "error", err)
				kithttp.JSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not-ready"})
				return
			}
		}
		kithttp.JSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})

	registry := prometheus.NewRegistry()
	registry.MustRegister(cfg.Collectors...)
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registry.MustRegister(&runtimeCollector{reader: cfg.Observations, gauges: cfg.Gauges, counters: cfg.Counters})

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		kithttp.JSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.Handle("GET /metrics", prom.Handler(registry))

	if cfg.MCPHandler != nil {
		// /mcp always requires one of its own credentials, even without auth.enabled.
		mcpKeys := newKeyring(cfg.Auth.MCPCredentials)
		mux.Handle("/mcp", mcpKeys.mcpAuth(cfg.MCPHandler))
	}

	handler := kithttp.Recovery(logger)(kithttp.Logger(logger, kithttp.SkipConfig{
		Paths: []string{"/health", "/ready", "/metrics"},
	})(mux))

	opts := []kithttp.ServerOption{
		kithttp.WithName("strata"),
		kithttp.WithAddr(cfg.Address),
		kithttp.WithLogger(logger),
	}
	if cfg.MCPHandler != nil || fileHandler != nil {
		// Keep the connection open with headroom beyond the full tool/search deadline.
		opts = append(opts, kithttp.WithTimeouts(10*time.Second, max(75*time.Second, timeout+15*time.Second), 60*time.Second))
	}
	if cfg.OpenAPIEnabled {
		opts = append(opts, kithttp.WithOpenAPI(kithttp.OpenAPIConfig{
			UIPath:   "/openapi/",
			SpecPath: "/openapi.json",
			Spec:     docs.OpenAPIJSON,
		}))
	}

	return kithttp.NewServer(handler, opts...)
}

func timeoutHandler(timeout time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func concurrencyLimitHandler(sem chan struct{}, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
			next.ServeHTTP(w, r)
		case <-r.Context().Done():
			writeDetailed(w, r, r.Context().Err())
		}
	})
}
