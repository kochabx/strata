// Package mcp exposes Strata's read path as MCP tools, independent of any web
// framework: a standard http.Handler and a stdio entry point.
package mcp

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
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
	Aggregate(context.Context, query.AggregateRequest) (query.AggregateResult, error)
	ListNodes(context.Context) ([]strata.NodeLease, error)
}

// Options are the tool guardrails.
type Options struct {
	Metrics    *Metrics
	OnlineOnly bool
	// Principal applies when the transport did not authenticate the caller
	// (stdio). HTTP callers carry their own principal.
	Principal *strata.Principal
	// Concurrency bounds simultaneous tool calls in this process; defaults to 4.
	Concurrency int
	Version     string
	// MaxResultBytes bounds returned text per call; defaults to 128 KiB.
	MaxResultBytes int
	// ToolTimeout bounds a single tool call; defaults to 1m.
	ToolTimeout time.Duration
}

const (
	defaultConcurrency    = 4
	defaultMaxResultBytes = 128 << 10
	defaultToolTimeout    = time.Minute
)

// ServeStdio runs the server over stdin/stdout until ctx ends or input closes.
func ServeStdio(ctx context.Context, server *mcpsdk.Server) error {
	return server.Run(ctx, &mcpsdk.StdioTransport{})
}

// buildServerInstructions returns the server/discover instructions tailored to the mode.
func buildServerInstructions(onlineOnly bool) string {
	fileScope := "live and archived text files"
	windowRule := "- Pick time windows (since/until) from the request or filenames; cover both live and archived files for broad searches.\n"
	coverageRule := "- Follow any non-null cursor with identical arguments (for aggregate_content, sum total_matched across pages). coverage=\"complete\" means no gaps through the current page; coverage=\"partial\" means a gap occurred (check issues). Report no matches only when cursor is null, matches are empty, and coverage is complete. Cold archives may require operator thawing.\n"
	if onlineOnly {
		fileScope = "live text files"
		windowRule = "- Pick time windows (since/until) from the request or filenames when narrowing a search.\n"
		coverageRule = "- Follow any non-null cursor with identical arguments (for aggregate_content, sum total_matched across pages). coverage=\"complete\" means no gaps through the current page; coverage=\"partial\" means a gap occurred (check issues). Report no matches only when cursor is null, matches are empty, and coverage is complete.\n"
	}
	return fmt.Sprintf(`Strata provides read-only access to %s (logs, configs, reports, etc.) across sources and nodes.

Tool selection:
- list_sources (or strata://sources): discover allowed sources and live nodes first when source names are unknown.
- list_files: locate files by name, path fragment, source, or time window.
- inspect_schema: sample a file's trailing lines to discover JSON field names and candidate timestamp fields before calling aggregate_content.
- aggregate_content: compute distributions, Top-N rankings, error counts, and time-bucketed trends server-side. ALWAYS use aggregate_content instead of paging raw lines when the user asks for counts, breakdowns, or statistics.
- search_content: inspect matching lines across files. Use output_mode="files_only" on broad searches to gauge file spread and match volume first; pass fields=[...] on JSON logs to drop irrelevant fields and reduce payload size.
- read_file: read a known file by range (from/count) or end (tail). Responses are byte-budgeted; follow next_from to continue reading forward, and note tail returns the newest lines that fit the budget.

Rules:
- Respect source permissions; restricted credentials must pass an allowed source.
- Narrow broad searches with source or filename_contains when the service or path is known; if unsure, call list_files first to discover directory or filename prefixes instead of running an unfiltered search across all sources.
%s- Zero matches do not mean a file is absent—use list_files to verify.
- Avoid long serial pagination loops: check stats.stop_reason; if a detail search exceeds ~5 pages, narrow the time window (since/until), filter by machine_id/filename_contains, or switch to aggregate_content.
%s- Server policy may redact file contents; searchable redacted fields match their original value with text, while returned lines stay redacted.`, fileScope, windowRule, coverageRule)
}

func New(reader Reader, opts Options) *mcpsdk.Server {
	opts.MaxResultBytes = cmp.Or(opts.MaxResultBytes, defaultMaxResultBytes)
	concurrency := max(cmp.Or(opts.Concurrency, defaultConcurrency), 1)
	t := &tools{reader: reader, opts: opts, slot: make(chan struct{}, concurrency)}
	server := mcpsdk.NewServer(
		&mcpsdk.Implementation{Name: "strata", Version: cmp.Or(opts.Version, "2")},
		&mcpsdk.ServerOptions{
			Instructions: buildServerInstructions(opts.OnlineOnly),
		},
	)
	if opts.Metrics != nil {
		server.AddReceivingMiddleware(opts.Metrics.middleware)
	}
	t.registerSourceTools(server)
	t.registerFileTools(server)
	t.registerInspectTool(server)
	t.registerAggregateTool(server, opts.OnlineOnly)
	searchDesc := "Search live and archived files by substring (text) or RE2 regex. Start with since=24h if no range is implied; use output_mode=\"files_only\" on broad queries and fields=[...] on JSON logs. Follow non-null cursor."
	if opts.OnlineOnly {
		searchDesc = "Search live files by substring (text) or RE2 regex. Optional since narrows the time window; use output_mode=\"files_only\" on broad queries and fields=[...] on JSON logs. Follow non-null cursor."
	}
	searchTool := &mcpsdk.Tool{
		Name:        toolSearchContent,
		Description: searchDesc,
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
	sinceDesc := ""
	if opts.OnlineOnly {
		sinceDesc = "Optional start of the search window: lookback (e.g. 24h, 7d) or RFC 3339 timestamp with timezone"
	}
	configureFilterSchema(schema, opts.OnlineOnly, true, sinceDesc)
	if prop, ok := schema.Properties["output_mode"]; ok {
		prop.Enum = []any{outputContent, outputFilesOnly}
	}
	setIntBounds(schema, "before_lines", 0, query.MaxContextLines)
	setIntBounds(schema, "after_lines", 0, query.MaxContextLines)
	setIntBounds(schema, "max_matches", 1, query.MaxMatchesLimit)
	schema.Properties["max_matches"].Description = fmt.Sprintf(
		"Matches returned per call across all files, 1 to %d (default %d). Output is capped at %d bytes; follow a non-null cursor to continue.",
		query.MaxMatchesLimit, query.DefaultMaxMatches, opts.MaxResultBytes,
	)
	searchTool.InputSchema = schema
	mcpsdk.AddTool(server, searchTool, func(ctx context.Context, req *mcpsdk.CallToolRequest, args searchArgs) (*mcpsdk.CallToolResult, SearchContentResult, error) {
		var result SearchContentResult
		switch args.OutputMode {
		case "", outputContent, outputFilesOnly:
		default:
			return nil, result, fmt.Errorf("%w: output_mode must be content or files_only", strata.ErrInvalidInput)
		}
		filesOnly := args.OutputMode == outputFilesOnly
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
		before, after, maxBytes := args.BeforeLines, args.AfterLines, t.opts.MaxResultBytes
		if filesOnly {
			before, after, maxBytes = 0, 0, 0
		}
		var page query.SearchResult
		err = t.run(ctx, func(ctx context.Context) error {
			page, err = reader.Search(strata.WithPrincipal(ctx, principal), query.SearchRequest{
				Scope: scope, Filter: filter, Text: args.Text, Regex: args.Regex, Fields: args.Fields,
				Before: before, After: after,
				MaxMatches: args.MaxMatches, Cursor: token.Position,
				MaxBytes: maxBytes, SummaryOnly: filesOnly, CompactPage: true, OnProgress: progressReporter(ctx, req),
			})
			return err
		})
		if err != nil {
			return nil, result, sanitizeError(err)
		}
		if filesOnly {
			result, err = t.renderFilesOnlyPage(page, token.Partial)
		} else {
			result, err = t.renderSearchPage(page, token.Partial)
		}
		if err == nil && opts.Metrics != nil {
			reason := page.StopReason
			switch {
			case result.Cursor == nil:
				reason = query.PageStopComplete
			case *result.Cursor != (toolCursor{Position: page.NextCursor, Partial: result.Coverage == coveragePartial}).encode():
				reason = query.PageStopBytes
			}
			opts.Metrics.recordSearchStop(reason)
		}
		return nil, result, sanitizeError(err)
	})

	server.AddResource(&mcpsdk.Resource{
		URI:         sourcesURI,
		Name:        "sources",
		Description: "Sources this credential can read and the live nodes serving them.",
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
		Description: "Search files and inspect matching lines and context with search_content and read_file.",
		Arguments: []*mcpsdk.PromptArgument{
			{Name: "symptom", Description: "What to look for, e.g. an error message, keyword, or request ID", Required: true},
			{Name: "source", Description: "Source name, if known"},
			{Name: "since", Description: "Start of time window, e.g. 2h or 2026-01-02T15:04:05Z"},
		},
	}, func(_ context.Context, req *mcpsdk.GetPromptRequest) (*mcpsdk.GetPromptResult, error) {
		args := req.Params.Arguments
		return &mcpsdk.GetPromptResult{
			Description: "Investigate files with Strata",
			Messages: []*mcpsdk.PromptMessage{{
				Role:    "user",
				Content: &mcpsdk.TextContent{Text: investigatePrompt(args["symptom"], args["source"], args["since"], opts.OnlineOnly)},
			}},
		}, nil
	})
	return server
}
