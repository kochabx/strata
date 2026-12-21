// Package mcp exposes Strata's read path as MCP tools, independent of any web
// framework: a standard http.Handler and a stdio entry point.
package mcp

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Reader is the unified hot/cold read path.
type Reader interface {
	Files(context.Context, query.FilesRequest) (query.FilesResult, error)
	Read(context.Context, query.ReadRequest) (strata.ReadResult, error)
	Search(context.Context, query.SearchRequest) (query.SearchResult, error)
	ListNodes(context.Context) ([]strata.NodeLease, error)
}

// Options are the tool guardrails.
type Options struct {
	OnlineOnly bool
	// Principal applies when the transport did not authenticate the caller
	// (stdio). HTTP callers carry their own principal.
	Principal *strata.Principal
	// Concurrency bounds simultaneous tool calls in this process; defaults to 4.
	Concurrency int
	Version     string
	// MaxResultBytes bounds returned text per call; defaults to 64 KiB.
	MaxResultBytes int
}

const (
	defaultConcurrency    = 4
	defaultMaxResultBytes = 64 << 10
	toolTimeout           = time.Minute
)

// ServeStdio runs the server over stdin/stdout until ctx ends or input closes.
func ServeStdio(ctx context.Context, server *mcpsdk.Server) error {
	return server.Run(ctx, &mcpsdk.StdioTransport{})
}

const searchUseCases = "Search Strata-managed logs to investigate incidents, look up a request ID or trace ID, find errors or timeouts, or retrieve surrounding log lines. "

const searchUsage = "Supply one body matcher. Use text for a case-sensitive substring or regex for per-line RE2, including (?i) for case-insensitive matching. " +
	"Use before_lines and after_lines for context. When cursor is non-null, pass it with the same search arguments. " +
	"Zero matching lines do not establish that a file is absent. Searchable masked fields can be matched with their full original value using text. Returned lines show the masked value."

// serverInstructions is returned by server/discover.
const serverInstructions = `Choose the tool by intent: list_sources discovers accessible sources and nodes, list_files finds files, read_file views a known file, and search_content finds matching lines.

- Respect source permissions. Use list_sources or strata://sources to discover accessible sources and nodes.
- Use dates from the request or filename to select the time window. For broad searches, cover the available live and archived logs.
- Coverage complete means no gaps have been found through the current page. Coverage partial means a gap was found on this or an earlier page. Follow any non-null cursor for more results. Report no matches only after all pages returned zero matches and the final coverage is complete. Cold archives may require operator thawing.
- Server policy may redact log contents.`

func New(reader Reader, opts Options) *mcpsdk.Server {
	opts.MaxResultBytes = cmp.Or(opts.MaxResultBytes, defaultMaxResultBytes)
	concurrency := max(cmp.Or(opts.Concurrency, defaultConcurrency), 1)
	t := &tools{reader: reader, opts: opts, slot: make(chan struct{}, concurrency)}
	server := mcpsdk.NewServer(
		&mcpsdk.Implementation{Name: "strata", Version: cmp.Or(opts.Version, "2")},
		&mcpsdk.ServerOptions{
			Instructions: serverInstructions,
		},
	)
	t.registerSourceTools(server)
	t.registerFileTools(server)
	searchTool := &mcpsdk.Tool{
		Name: "search_content",
		Description: searchUseCases +
			"Searches live files and archives according to the deployment (scope all, local or archived). " +
			"Pass since as a lookback or a timestamp with a timezone. Start with 24h if neither the request nor the filename indicates a time range. " +
			searchUsage,
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}
	schema, err := jsonschema.For[searchArgs](nil)
	if err != nil {
		panic(err)
	}
	setScopeSchema(schema, opts.OnlineOnly)
	setIntBounds(schema, "before_lines", 0, query.MaxContextLines)
	setIntBounds(schema, "after_lines", 0, query.MaxContextLines)
	setIntBounds(schema, "max_matches", 1, query.MaxMatchesLimit)
	schema.Properties["max_matches"].Description = fmt.Sprintf(
		"Matches returned per call across all files, 1 to %d, defaults to %d. Output size is limited to %d bytes. A non-null cursor continues the search.",
		query.MaxMatchesLimit, query.DefaultMaxMatches, opts.MaxResultBytes,
	)
	searchTool.InputSchema = schema
	if opts.OnlineOnly {
		schema.Required = slices.DeleteFunc(schema.Required, func(field string) bool { return field == "since" })
		schema.Properties["since"].Description = "Optional start of the search window, as a lookback such as 24h or an RFC 3339 timestamp."
		schema.Properties["scope"].Description = "local or all searches online files."
		searchTool.Description = searchUseCases +
			"Searches live files. Use optional since to narrow the search to a time window. " +
			searchUsage
	}
	mcpsdk.AddTool(server, searchTool, func(ctx context.Context, req *mcpsdk.CallToolRequest, args searchArgs) (*mcpsdk.CallToolResult, SearchContentResult, error) {
		var result SearchContentResult
		scope, filter, err := args.filter(!opts.OnlineOnly)
		if err != nil {
			return nil, result, sanitizeError(err)
		}
		principal := t.principal(ctx)
		if err := principal.CheckSource(filter.SourceName); err != nil {
			return nil, result, sanitizeError(err)
		}
		token, err := decodeToolCursor(args.Cursor)
		if err != nil {
			return nil, result, sanitizeError(err)
		}
		var page query.SearchResult
		err = t.run(ctx, func(ctx context.Context) error {
			page, err = reader.Search(strata.WithPrincipal(ctx, principal), query.SearchRequest{
				Scope: scope, Filter: filter, Text: args.Text, Regex: args.Regex,
				Before: args.BeforeLines, After: args.AfterLines,
				MaxMatches: args.MaxMatches, Cursor: token.Position,
			})
			return err
		})
		if err != nil {
			return nil, result, sanitizeError(err)
		}
		result, err = t.renderSearchPage(page, token.Partial)
		return nil, result, sanitizeError(err)
	})

	server.AddResource(&mcpsdk.Resource{
		URI:         sourcesURI,
		Name:        "sources",
		Description: "Sources this token may read, and the live agents serving them.",
		MIMEType:    "application/json",
	}, func(ctx context.Context, req *mcpsdk.ReadResourceRequest) (*mcpsdk.ReadResourceResult, error) {
		var overview SourcesOverview
		err := t.run(ctx, func(ctx context.Context) error {
			var err error
			overview, err = t.sources(ctx, t.principal(ctx))
			return err
		})
		if err != nil {
			return nil, sanitizeError(err)
		}
		data, err := json.Marshal(overview)
		if err != nil {
			return nil, sanitizeError(err)
		}
		contents := &mcpsdk.ResourceContents{URI: sourcesURI, MIMEType: "application/json", Text: string(data)}
		return &mcpsdk.ReadResourceResult{Contents: []*mcpsdk.ResourceContents{contents}}, nil
	})

	server.AddPrompt(&mcpsdk.Prompt{
		Name:        "investigate-logs",
		Description: "Search logs and retrieve matching lines and context with search_content.",
		Arguments: []*mcpsdk.PromptArgument{
			{Name: "symptom", Description: "What went wrong, e.g. an error message or request ID", Required: true},
			{Name: "source", Description: "Source name, if known"},
			{Name: "since", Description: "When it started, e.g. 2h or 2026-01-02T15:04:05Z"},
		},
	}, func(_ context.Context, req *mcpsdk.GetPromptRequest) (*mcpsdk.GetPromptResult, error) {
		args := req.Params.Arguments
		return &mcpsdk.GetPromptResult{
			Description: "Investigate logs with Strata",
			Messages: []*mcpsdk.PromptMessage{{
				Role:    "user",
				Content: &mcpsdk.TextContent{Text: investigatePrompt(args["symptom"], args["source"], args["since"])},
			}},
		}, nil
	})
	return server
}
