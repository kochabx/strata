package app

import (
	"context"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

// Re-exported read-path types, so commands depend on app only.
type (
	SearchRequest    = query.SearchRequest
	SearchResult     = query.SearchResult
	SearchedFile     = query.SearchedFile
	AggregateRequest = query.AggregateRequest
	AggregateResult  = query.AggregateResult
	ReadRequest      = query.ReadRequest
	FilesRequest     = query.FilesRequest
	FilesResult      = query.FilesResult
	StatusRequest    = query.StatusRequest
	StatusResult     = query.StatusResult
)

// Reader is the read path used by ls, search, aggregate, cat, nodes and check-status,
// served in process or by a remote strata server.
type Reader interface {
	Files(context.Context, query.FilesRequest) (query.FilesResult, error)
	Search(context.Context, query.SearchRequest) (query.SearchResult, error)
	Aggregate(context.Context, query.AggregateRequest) (query.AggregateResult, error)
	Read(context.Context, query.ReadRequest) (strata.ReadResult, error)
	ListNodes(context.Context) ([]strata.NodeLease, error)
	CheckStatus(context.Context, query.StatusRequest) (query.StatusResult, error)
}

// ReadRuntime is the in-process read path for CLI commands.
type ReadRuntime struct {
	Reader Reader
}

// NewReadRuntime opens the database and object store; with server set it
// talks to a remote strata server instead and opens nothing locally.
func NewReadRuntime(ctx context.Context, configPath, server, token string) (*ReadRuntime, func(), error) {
	if server != "" {
		client, err := NewRemote(server, token)
		if err != nil {
			return nil, nil, err
		}
		return &ReadRuntime{Reader: client}, func() {}, nil
	}
	return initializeReadRuntime(ctx, configPath)
}
