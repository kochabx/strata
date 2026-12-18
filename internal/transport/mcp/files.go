package mcp

import (
	"context"
	"encoding/json/v2"
	"fmt"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type listFilesArgs struct {
	Source           string `json:"source,omitzero" jsonschema:"Exact source name. Omit to search all sources with an unrestricted credential"`
	Name             string `json:"name,omitzero" jsonschema:"Exact source-relative path"`
	FilenameContains string `json:"filename_contains,omitzero" jsonschema:"File basename or path substring"`
	Scope            string `json:"scope,omitzero" jsonschema:"all (default), local or archived, subject to deployment mode"`
	MachineID        string `json:"machine_id,omitzero" jsonschema:"Exact producing machine ID"`
	Since            string `json:"since,omitzero" jsonschema:"Optional start as a lookback or timestamp with timezone"`
	Until            string `json:"until,omitzero" jsonschema:"Optional end as a lookback or timestamp with timezone"`
	Limit            int    `json:"limit,omitzero" jsonschema:"Page size, defaults to 50"`
	Cursor           string `json:"cursor,omitzero" jsonschema:"next_cursor from the previous page. Keep the filters the same; use absolute timestamps for a fixed window"`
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

func (t *tools) registerFileTools(server *mcpsdk.Server) {
	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "list_files",
		Description: "Use first to find logs by filename, path, source or time. Lists available live and archived files, including empty files. Follow next_cursor for more and report warnings that limit coverage.",
		Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcpsdk.CallToolRequest, args listFilesArgs) (*mcpsdk.CallToolResult, query.FilesResult, error) {
		var result query.FilesResult
		scope, filter, err := (filterArgs{
			Source: args.Source, Name: args.Name, FilenameContains: args.FilenameContains,
			Scope: args.Scope, MachineID: args.MachineID, Since: args.Since, Until: args.Until,
		}).filter(false)
		if err != nil {
			return nil, result, err
		}
		if err := t.principal(req.Extra).CheckSource(filter.SourceName); err != nil {
			return nil, result, err
		}
		limit := args.Limit
		if limit == 0 {
			limit = 50
		}
		err = t.run(ctx, func(ctx context.Context) error {
			result, err = t.reader.Files(ctx, query.FilesRequest{Scope: scope, Filter: filter, Limit: limit, Cursor: args.Cursor})
			return err
		})
		if err == nil {
			err = t.checkFileResultSize(result, "limit")
		}
		return nil, result, err
	})

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "read_file",
		Description: "Read the head, tail or numbered lines of a known live or archived log with server redaction. Use list_files first if the exact path, machine or archive ID is unknown. Use search_content to find lines by keyword.",
		Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcpsdk.CallToolRequest, args readFileArgs) (*mcpsdk.CallToolResult, strata.ReadResult, error) {
		var result strata.ReadResult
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
		if args.Count > 1000 || args.Tail > 1000 {
			return nil, result, fmt.Errorf("%w: count and tail are limited to 1000 lines", strata.ErrInvalidInput)
		}
		if args.Count == 0 && args.Tail == 0 {
			args.Count = 50
		}
		err := t.run(ctx, func(ctx context.Context) error {
			var err error
			result, err = t.reader.Read(ctx, query.ReadRequest{
				ArchiveID: args.ArchiveID, Location: args.Location, MachineID: args.MachineID,
				Source: args.Source, Name: args.Name, From: args.From, Count: args.Count, Tail: args.Tail,
			})
			return err
		})
		if err == nil {
			err = principal.CheckSource(result.File.Source)
		}
		if err == nil {
			err = t.checkFileResultSize(result, "count or tail")
		}
		if err != nil {
			return nil, strata.ReadResult{}, err
		}
		return nil, result, nil
	})
}

func (t *tools) checkFileResultSize(result any, parameter string) error {
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	if len(data) > t.opts.MaxResultBytes {
		return fmt.Errorf("%w: result exceeds %d bytes; reduce %s", strata.ErrInvalidInput, t.opts.MaxResultBytes, parameter)
	}
	return nil
}
