package app

import (
	"context"

	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/mcp"
)

// RunMCP serves MCP over stdio; logs go to stderr so stdout stays JSON-RPC.
func RunMCP(ctx context.Context, path string, allowedSources []string) error {
	router, mcpCfg, cleanup, err := initializeQueryRuntime(ctx, path)
	if err != nil {
		return err
	}
	defer cleanup()
	principal := &strata.Principal{Name: "stdio", AllowedSources: allowedSources}
	return mcp.ServeStdio(ctx, newMCPServer(router, principal, mcpCfg, 0, nil))
}
