package config

import (
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// Server server configuration
type Server struct {
	HTTP    HTTP    `json:"http"`
	OpenAPI OpenAPI `json:"openapi"`
	Auth    Auth    `json:"auth"`
}

// Auth protects /v1/* and /mcp with Bearer tokens. /health, /ready, /metrics
// and /openapi are always public.
type Auth struct {
	Enabled bool `json:"enabled"`
	// Tokens grant access; each may restrict sources and scopes.
	Tokens []Token `json:"tokens" validate:"dive"`
}

// Token scopes: where a server.auth.tokens credential is accepted.
const (
	ScopeAPI = "api" // /v1/* when server.auth.enabled
	ScopeMCP = "mcp" // explicit opt-in to /mcp
)

// Token is one Bearer credential and its policy.
type Token struct {
	Name           string   `json:"name"`
	Value          string   `json:"value"`
	AllowedSources []string `json:"allowedSources"`
	// Scopes limits the token to api and/or mcp; empty means api.
	Scopes []string `json:"scopes" validate:"dive,oneof=api mcp"`
}

// Allows reports whether the token is accepted for scope.
func (t Token) Allows(scope string) bool {
	return (len(t.Scopes) == 0 && scope == ScopeAPI) || slices.Contains(t.Scopes, scope)
}

// HTTP HTTP server configuration
type HTTP struct {
	QueryTimeout time.Duration `json:"queryTimeout" default:"60s" validate:"min=0"`
	Address      string        `json:"address" default:":8080"`
}

// OpenAPI controls OpenAPI UI exposure.
type OpenAPI struct {
	Enabled bool `json:"enabled" default:"true"`
}

var bearerTokenPattern = regexp.MustCompile(`^[A-Za-z0-9._~+/-]{32,256}={0,2}$`)

func (s Server) validate() error {
	names := map[string]bool{}
	values := map[string]bool{}
	var api bool
	for _, token := range s.Auth.Tokens {
		if !bearerTokenPattern.MatchString(token.Value) {
			return fmt.Errorf("%w: token %q must be a Bearer token with at least 32 characters", strata.ErrInvalidInput, token.Name)
		}
		if values[token.Value] {
			return fmt.Errorf("%w: duplicate token value for %q", strata.ErrInvalidInput, token.Name)
		}
		values[token.Value] = true
		if token.Name != "" && names[token.Name] {
			return fmt.Errorf("%w: duplicate token name %q", strata.ErrInvalidInput, token.Name)
		}
		names[token.Name] = true
		api = api || token.Allows(ScopeAPI)
	}
	if s.Auth.Enabled && !api {
		return fmt.Errorf("%w: server.auth.tokens needs a token with scope api when auth is enabled", strata.ErrInvalidInput)
	}
	return nil
}
