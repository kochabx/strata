package mcp

import (
	"context"
	"net/http"
	"time"

	"github.com/kochabx/strata/internal/strata"
	"github.com/modelcontextprotocol/go-sdk/auth"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const principalExtra = "strata.principal"

// HTTPHandler serves Streamable HTTP. The caller authenticates the request
// first and stores the principal with strata.WithPrincipal; requests without
// one are rejected.
func HTTPHandler(server *mcpsdk.Server) http.Handler {
	getServer := func(*http.Request) *mcpsdk.Server { return server }
	handler := mcpsdk.NewStreamableHTTPHandler(getServer, &mcpsdk.StreamableHTTPOptions{
		Stateless:                    true,
		JSONResponse:                 true,
		PropagateRequestCancellation: true,
	})
	verify := func(_ context.Context, _ string, r *http.Request) (*auth.TokenInfo, error) {
		principal := strata.PrincipalFrom(r.Context())
		if principal == nil {
			return nil, auth.ErrInvalidToken
		}
		return &auth.TokenInfo{
			UserID:     principal.Name,
			Expiration: time.Now().Add(toolTimeout + time.Minute),
			Extra:      map[string]any{principalExtra: principal},
		}, nil
	}
	return http.NewCrossOriginProtection().Handler(auth.RequireBearerToken(verify, nil)(handler))
}

func (t *tools) principal(extra *mcpsdk.RequestExtra) *strata.Principal {
	if extra != nil && extra.TokenInfo != nil {
		if p, ok := extra.TokenInfo.Extra[principalExtra].(*strata.Principal); ok {
			return p
		}
	}
	return t.opts.Principal
}
