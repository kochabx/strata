// Package mcp exposes Strata's read path as MCP tools, independent of any web
// framework: a standard http.Handler and a stdio entry point.
package mcp

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"slices"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Reader is the unified hot/cold read path.
type Reader interface {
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
	// MaxResultBytes bounds returned text per call; defaults to 256 KiB.
	MaxResultBytes int
}

const (
	defaultConcurrency    = 4
	defaultMaxResultBytes = 256 << 10
	toolTimeout           = time.Minute
)

// ServeStdio runs the server over stdin/stdout until ctx ends or input closes.
func ServeStdio(ctx context.Context, server *mcpsdk.Server) error {
	return server.Run(ctx, &mcpsdk.StdioTransport{})
}

const searchUseCases = "Search Strata-managed logs to investigate incidents, look up a request ID or trace ID, find errors or timeouts, or retrieve surrounding log lines. "

const searchUsage = "Supply exactly one of text (case-sensitive substring) or regex (RE2, per line). " +
	"Use before_lines and after_lines for context. When has_more is true, pass cursor with the same search arguments."

// serverInstructions is returned by server/discover.
const serverInstructions = `Use search_content when the user needs evidence from Strata-managed logs.

- source is the exact configured log collection name. Use filename_contains for a service name that appears in its filenames. Use filename_pattern only for archive searches because it excludes live files.
- With an unrestricted credential, omit source to search across collections. With a restricted credential, specify an allowed source. If needed, read strata://sources when available or use the allowed names listed in a source permission error.
- Use text for a case-sensitive literal search, or regex with (?i) for case-insensitive searches and explicit boundaries for exact identifiers. For precise lookups, omit context lines. The result's window shows the time range used to select files. Widen an inferred window if needed.
- Follow has_more until the search is exhausted. Report no matches only if all pages have zero matches and final coverage is complete. Report any issues that limited coverage. Archives in cold storage require an operator to thaw them with strata storage thaw.
- Results may be redacted by server policy. Secrets such as passwords and tokens are masked before matching. Fields marked searchable by policy, such as phone numbers, can be found by searching the complete original value with text. Returned lines still show the masked form, e.g. 138****5678.`

func New(reader Reader, opts Options) *mcpsdk.Server {
	opts.MaxResultBytes = cmp.Or(opts.MaxResultBytes, defaultMaxResultBytes)
	concurrency := max(cmp.Or(opts.Concurrency, defaultConcurrency), 1)
	t := &tools{reader: reader, opts: opts, slot: make(chan struct{}, concurrency)}
	server := mcpsdk.NewServer(
		&mcpsdk.Implementation{Name: "strata", Version: cmp.Or(opts.Version, "2")},
		&mcpsdk.ServerOptions{
			Instructions:              serverInstructions,
			SupportedProtocolVersions: []string{"2026-07-28"},
		},
	)
	searchTool := &mcpsdk.Tool{
		Name: "search_content",
		Description: searchUseCases +
			"Searches live files and archives according to the deployment (scope all, local or archived). " +
			"Pass since as a lookback or a timestamp with a timezone. Use 24h when the user gives no time range. " +
			searchUsage,
		Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true},
	}
	if opts.OnlineOnly {
		// Keep the archival schema's required time bound and expose it as
		// optional on the online-only server.
		schema, err := jsonschema.For[searchArgs](nil)
		if err != nil {
			panic(err)
		}
		schema.Required = slices.DeleteFunc(schema.Required, func(field string) bool { return field == "since" })
		schema.Properties["since"].Description = "Optional start of the search window, as a lookback such as 24h or an RFC 3339 timestamp."
		schema.Properties["scope"].Description = "local or all searches online files."
		searchTool.InputSchema = schema
		searchTool.Description = searchUseCases +
			"Searches live files. Use optional since to narrow the search to a time window. " +
			searchUsage
	}
	mcpsdk.AddTool(server, searchTool, func(ctx context.Context, req *mcpsdk.CallToolRequest, args searchArgs) (*mcpsdk.CallToolResult, SearchContentResult, error) {
		var result SearchContentResult
		scope, filter, err := args.filter(!opts.OnlineOnly)
		if err != nil {
			return nil, result, err
		}
		if err := t.principal(req.Extra).CheckSource(filter.SourceName); err != nil {
			return nil, result, err
		}
		token, err := decodeToolCursor(args.Cursor)
		if err != nil {
			return nil, result, err
		}
		var page query.SearchResult
		err = t.run(ctx, func(ctx context.Context) error {
			page, err = reader.Search(ctx, query.SearchRequest{
				Scope: scope, Filter: filter, Text: args.Text, Regex: args.Regex,
				Before: args.BeforeLines, After: args.AfterLines,
				MaxMatches: args.MaxMatches, Cursor: token.Position,
			})
			return err
		})
		if err != nil {
			return nil, result, err
		}
		result, err = t.renderSearchPage(page, token.Partial)
		return nil, result, err
	})

	server.AddResource(&mcpsdk.Resource{
		URI:         sourcesURI,
		Name:        "sources",
		Description: "Sources this token may read, and the live agents serving them.",
		MIMEType:    "application/json",
	}, func(ctx context.Context, req *mcpsdk.ReadResourceRequest) (*mcpsdk.ReadResourceResult, error) {
		overview, err := t.sources(ctx, t.principal(req.Extra))
		if err != nil {
			return nil, err
		}
		data, err := json.Marshal(overview)
		if err != nil {
			return nil, err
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
