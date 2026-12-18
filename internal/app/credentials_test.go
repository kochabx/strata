package app

import (
	"testing"

	"github.com/kochabx/strata/internal/config"
)

func TestCredentialScopes(t *testing.T) {
	server := config.Server{
		Auth: config.Auth{Tokens: []config.Token{
			{Name: "ops", Value: "ops"},
			{Name: "api", Value: "api", Scopes: []string{config.ScopeAPI}},
			{Name: "ai", Value: "ai", Scopes: []string{config.ScopeMCP}, AllowedSources: []string{"logs"}},
		}},
	}
	names := func(in []credential) (out []string) {
		for _, c := range in {
			out = append(out, c.principal.Name)
		}
		return out
	}
	if got := names(authPrincipals(server.Auth, config.ScopeAPI)); len(got) != 2 || got[0] != "ops" || got[1] != "api" {
		t.Fatalf("api = %v", got)
	}
	mcp := authPrincipals(server.Auth, config.ScopeMCP)
	if got := names(mcp); len(got) != 1 || got[0] != "ai" {
		t.Fatalf("mcp = %v", got)
	}
	if mcp[0].principal.AllowedSources[0] != "logs" {
		t.Fatal("allowedSources")
	}
}
