package mcp

import (
	"context"
	"net/http"

	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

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
	authGuard := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strata.PrincipalFrom(r.Context()) == nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	})
	return http.NewCrossOriginProtection().Handler(authGuard)
}

func (t *tools) principal(ctx context.Context) *strata.Principal {
	if p := strata.PrincipalFrom(ctx); p != nil {
		return p
	}
	return t.opts.Principal
}
