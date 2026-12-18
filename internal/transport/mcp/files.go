package mcp

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"unicode/utf8"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type listFilesArgs struct {
	fileFilters
	Since  string `json:"since,omitzero" jsonschema:"Optional start as a lookback or timestamp with timezone"`
	Limit  int    `json:"limit,omitzero" jsonschema:"Page size, defaults to 50"`
	Cursor string `json:"cursor,omitzero" jsonschema:"cursor from the previous page. Keep the filters the same. The cursor keeps the original time window"`
}

type readFileArgs struct {
	Source    string          `json:"source,omitzero" jsonschema:"Exact source from list_files. Required for restricted credentials"`
	Name      string          `json:"name,omitzero" jsonschema:"Exact source-relative path from list_files"`
	Location  strata.Location `json:"location,omitzero" jsonschema:"local or archived. Omit to prefer live files"`
	MachineID string          `json:"machine_id,omitzero" jsonschema:"Machine ID from list_files to distinguish identical paths"`
	ArchiveID int64           `json:"archive_id,omitzero" jsonschema:"Archive id from list_files, for reading a specific archived version"`
	From      int64           `json:"from,omitzero" jsonschema:"First line, 1-based. Omit to start at the beginning"`
	Count     int             `json:"count,omitzero" jsonschema:"Number of lines to read, defaults to 50"`
	Tail      int             `json:"tail,omitzero" jsonschema:"Read the last N lines. Use by itself instead of from and count"`
}

type listFilesResult struct {
	Files    []strata.FileInfo `json:"files"`
	Cursor   *string           `json:"cursor"`
	Coverage string            `json:"coverage"`
	Issues   []SearchIssue     `json:"issues"`
}

type readFileResult struct {
	strata.ReadResult
	NextFrom int64 `json:"next_from,omitzero"`
}

func (t *tools) registerFileTools(server *mcpsdk.Server) {
	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "list_files",
		Description: "Use first to find logs by filename, path, source or time. Lists available live and archived files, including empty files. Follow cursor for more. Use coverage to identify gaps and issues for their details.",
		Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcpsdk.CallToolRequest, args listFilesArgs) (*mcpsdk.CallToolResult, listFilesResult, error) {
		var result listFilesResult
		scope, filter, err := (filterArgs{
			fileFilters: args.fileFilters, Since: args.Since,
		}).filter(false)
		if err != nil {
			return nil, result, err
		}
		principal := t.principal(req.Extra)
		if err := principal.CheckSource(filter.SourceName); err != nil {
			return nil, result, err
		}
		token, err := decodeToolCursor(args.Cursor)
		if err != nil {
			return nil, result, err
		}
		limit := args.Limit
		if limit == 0 {
			limit = 50
		}
		err = t.run(ctx, func(ctx context.Context) error {
			ctx = strata.WithPrincipal(ctx, principal)
			for {
				page, err := t.reader.Files(ctx, query.FilesRequest{Scope: scope, Filter: filter, Limit: limit, Cursor: token.Position})
				if err != nil {
					return err
				}
				result = listFilesResult{Files: page.Files, Issues: fileListIssues(page.Warnings)}
				if token.Partial {
					result.Issues = append(result.Issues, SearchIssue{Code: "previous_page_incomplete", Message: "An earlier page had incomplete coverage"})
				}
				result.Coverage = coverageOf(result.Issues)
				if page.NextCursor != "" {
					result.Cursor = new((toolCursor{Position: page.NextCursor, Partial: len(result.Issues) > 0}).encode())
				}
				fits, err := t.fitsFileResult(result)
				if err != nil || fits {
					return err
				}
				if limit <= 1 || len(page.Files) <= 1 {
					return fmt.Errorf("%w: file metadata exceeds the MCP response size limit", strata.ErrInvalidInput)
				}
				limit = max(1, len(page.Files)/2)
			}
		})
		return nil, result, err
	})

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "read_file",
		Description: "Read the head, tail or numbered lines of a known live or archived log with server redaction. Use list_files first if the exact path, machine or archive ID is unknown. Continue with from set to next_from when next_from is present. Use search_content to find lines by keyword.",
		Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcpsdk.CallToolRequest, args readFileArgs) (*mcpsdk.CallToolResult, readFileResult, error) {
		var result readFileResult
		principal := t.principal(req.Extra)
		if err := principal.CheckSource(args.Source); err != nil {
			return nil, result, err
		}
		switch args.Location {
		case "", strata.LocationLocal, strata.LocationArchived:
		default:
			return nil, result, fmt.Errorf("%w: location must be local or archived", strata.ErrInvalidInput)
		}
		if args.ArchiveID < 0 || (args.ArchiveID > 0 && args.Location == strata.LocationLocal) {
			return nil, result, fmt.Errorf("%w: archive_id must be positive and selects an archived file", strata.ErrInvalidInput)
		}
		if args.Tail > 0 && (args.From != 0 || args.Count != 0) {
			return nil, result, fmt.Errorf("%w: use tail or from/count", strata.ErrInvalidInput)
		}
		if args.Count > query.MaxReadLines || args.Tail > query.MaxReadLines {
			return nil, result, fmt.Errorf("%w: count and tail are limited to %d lines", strata.ErrInvalidInput, query.MaxReadLines)
		}
		if args.Count == 0 && args.Tail == 0 {
			args.Count = 50
		}
		count := args.Count
		if args.Tail == 0 && count > 0 && count < query.MaxReadLines {
			count++
		}
		err := t.run(ctx, func(ctx context.Context) error {
			var err error
			result.ReadResult, err = t.reader.Read(strata.WithPrincipal(ctx, principal), query.ReadRequest{
				ArchiveID: args.ArchiveID, Location: args.Location, MachineID: args.MachineID,
				Source: args.Source, Name: args.Name, From: args.From, Count: count, Tail: args.Tail,
			})
			return err
		})
		if err == nil {
			err = principal.CheckSource(result.File.Source)
		}
		if err == nil {
			result, err = t.fitReadResult(result, args)
		}
		if err != nil {
			return nil, readFileResult{}, err
		}
		return nil, result, nil
	})
}

func (t *tools) fitsFileResult(result any) (bool, error) {
	data, err := json.Marshal(result)
	return len(data) <= t.opts.MaxResultBytes, err
}

func (t *tools) fitReadResult(result readFileResult, args readFileArgs) (readFileResult, error) {
	lines := result.Lines
	available := len(lines)
	if args.Tail == 0 {
		available = min(available, args.Count)
	}
	build := func(n int) readFileResult {
		page := result
		page.Lines = lines[:n]
		more := n < len(lines) || (args.Tail == 0 && args.Count == query.MaxReadLines && n == args.Count)
		if more && n > 0 {
			page.NextFrom = lines[n-1].Number + 1
		}
		return page
	}
	for n := available; ; n = max(1, n/2) {
		page := build(n)
		fits, err := t.fitsFileResult(page)
		if err != nil || fits {
			return page, err
		}
		if n <= 1 {
			break
		}
	}
	if available > 0 {
		page := build(1)
		line := lines[0]
		line.Truncated = true
		for len(line.Text) > 0 {
			end := len(line.Text) / 2
			for end > 0 && !utf8.RuneStart(line.Text[end]) {
				end--
			}
			line.Text = line.Text[:end]
			page.Lines = []strata.TextLine{line}
			fits, err := t.fitsFileResult(page)
			if err != nil || fits {
				return page, err
			}
		}
	}
	return readFileResult{}, fmt.Errorf("%w: file metadata exceeds the MCP response size limit", strata.ErrInvalidInput)
}
