package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/kochabx/kit/fault"
	"github.com/kochabx/strata/internal/strata"
)

// Credential is one Bearer token and the principal it authenticates.
type Credential struct {
	Token     string
	Principal strata.Principal
}

// AuthConfig protects /v1/* and /mcp. /health, /ready, /metrics and /openapi
// are always public.
type AuthConfig struct {
	// Enabled requires a credential on /v1/*; when false /v1/* stays open (v1 behavior).
	Enabled     bool
	Credentials []Credential
	// MCPCredentials are the complete set accepted on /mcp.
	MCPCredentials []Credential
}

type keyring []struct {
	digest    [sha256.Size]byte
	principal *strata.Principal
}

func newKeyring(credentials ...[]Credential) keyring {
	var ring keyring
	for _, group := range credentials {
		for _, c := range group {
			if c.Token == "" {
				continue
			}
			principal := c.Principal
			ring = append(ring, struct {
				digest    [sha256.Size]byte
				principal *strata.Principal
			}{sha256.Sum256([]byte(c.Token)), &principal})
		}
	}
	return ring
}

// authenticate compares against every key in constant time per key, so the
// match position does not leak through timing.
func (k keyring) authenticate(r *http.Request) *strata.Principal {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		return nil
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return nil
	}
	actual := sha256.Sum256([]byte(parts[1]))
	var found *strata.Principal
	for _, key := range k {
		if subtle.ConstantTimeCompare(actual[:], key.digest[:]) == 1 && found == nil {
			found = key.principal
		}
	}
	return found
}

const maxMCPBodyBytes = 1 << 20

// requireAuth guards /v1/* routes with Problem Details on failure.
func (k keyring) requireAuth(realm string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			principal := k.authenticate(r)
			if principal == nil {
				w.Header().Set("WWW-Authenticate", `Bearer realm="`+realm+`"`)
				writeFault(w, r, fault.Unauthorized("unauthorized"))
				return
			}
			next.ServeHTTP(w, r.WithContext(strata.WithPrincipal(r.Context(), principal)))
		})
	}
}

// mcpAuth wraps the MCP handler and bounds request body size.
func (k keyring) mcpAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal := k.authenticate(r)
		if principal == nil {
			w.Header().Set("WWW-Authenticate", `Bearer realm="strata-mcp"`)
			writeFault(w, r, fault.Unauthorized("unauthorized"))
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxMCPBodyBytes)
		next.ServeHTTP(w, r.WithContext(strata.WithPrincipal(r.Context(), principal)))
	})
}
