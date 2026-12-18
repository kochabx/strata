package api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kochabx/kit/log"
	kithttp "github.com/kochabx/kit/x/transport/http"
	kitgin "github.com/kochabx/kit/x/transport/http/gin"
	"github.com/kochabx/kit/x/transport/http/prom"
	"github.com/kochabx/strata/docs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Config struct {
	Observations   ObservationReader
	QueryTimeout   time.Duration
	Ready          func(context.Context) error
	Gauges         func() map[string]float64
	Counters       func() map[string]float64
	Address        string
	Debug          bool // Gin debug mode (route logging); release otherwise
	OpenAPIEnabled bool
	MCPHandler     http.Handler
	Auth           AuthConfig
}

func NewHTTPServer(cfg Config, fileHandler *FileHandler) *kithttp.Server {
	gin.SetMode(gin.ReleaseMode)
	if cfg.Debug {
		gin.SetMode(gin.DebugMode)
	}
	engine := gin.New()
	logger := log.Default().Slog()
	engine.Use(kitgin.Adapt(kithttp.Recovery(logger)))
	timeout := cfg.QueryTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	engine.Use(func(c *gin.Context) {
		if path := c.Request.URL.Path; strings.HasPrefix(path, v1Prefix) {
			ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
			defer cancel()
			c.Request = c.Request.WithContext(ctx)
		}
		c.Next()
	})
	keys := newKeyring(cfg.Auth.Credentials)
	routes := engine.Group("/")
	if cfg.Auth.Enabled {
		routes.Use(keys.requireAuth("strata"))
	}
	fileHandler.RegisterRoutes(routes)
	engine.GET("/ready", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
		defer cancel()
		if cfg.Ready != nil {
			if err := cfg.Ready(ctx); err != nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not-ready"})
				return
			}
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
	})
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registry.MustRegister(&runtimeCollector{reader: cfg.Observations, gauges: cfg.Gauges, counters: cfg.Counters})

	engine.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	engine.GET("/metrics", gin.WrapH(prom.Handler(registry)))

	opts := []kithttp.ServerOption{
		kithttp.WithName("strata"),
		kithttp.WithAddr(cfg.Address),
		kithttp.WithLogger(logger),
	}
	if cfg.MCPHandler != nil {
		// /mcp always requires one of its own credentials, even without auth.enabled.
		mcpKeys := newKeyring(cfg.Auth.MCPCredentials)
		engine.Any("/mcp", gin.WrapH(mcpKeys.mcpAuth(cfg.MCPHandler)))
	}
	if cfg.MCPHandler != nil || fileHandler != nil {
		// Keep the connection open for the full tool and search deadline.
		opts = append(opts, kithttp.WithTimeouts(10*time.Second, max(75*time.Second, timeout), 60*time.Second))
	}

	if cfg.OpenAPIEnabled {
		opts = append(opts, kithttp.WithOpenAPI(kithttp.OpenAPIConfig{
			UIPath:   "/openapi/",
			SpecPath: "/openapi.json",
			Spec:     docs.OpenAPIJSON,
		}))
	}

	return kithttp.NewServer(engine, opts...)
}
