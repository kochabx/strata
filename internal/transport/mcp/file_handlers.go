package mcp

import (
	"context"
	"fmt"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func (t *tools) handleListFiles(ctx context.Context, _ *mcpsdk.CallToolRequest, args listFilesArgs) (*mcpsdk.CallToolResult, listFilesResult, error) {
	var result listFilesResult
	scope, filter, err := args.filterArgs.filter(false)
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
	limit := args.Limit
	if limit == 0 {
		limit = defaultListLimit
	}
	err = t.run(ctx, func(ctx context.Context) error {
		ctx = strata.WithPrincipal(ctx, principal)
		page, err := t.reader.Files(ctx, query.FilesRequest{
			Scope: scope, Filter: filter, Limit: limit, Cursor: token.Position, PrefixCursors: true,
		})
		if err != nil {
			return err
		}
		listed := listedFilesFrom(page.Files)
		issues := appendPriorGap(fileListIssues(page.Warnings), token.Partial)
		coverage := coverageOf(issues)
		build := func(count int) (listFilesResult, error) {
			candidate := listFilesResult{Files: listed[:count], Issues: issues, Coverage: coverage}
			position := page.CursorAfter(count)
			if position == "" && count < len(listed) {
				return candidate, fmt.Errorf("%w: file listing has no continuation for a partial page", strata.ErrInvalidInput)
			}
			candidate.Cursor = pageCursor(position, coverage)
			return candidate, nil
		}
		var fits bool
		result, fits, err = fitPage(t, len(listed), build)
		if err == nil && !fits {
			return fmt.Errorf("%w: file metadata exceeds the MCP response size limit", strata.ErrInvalidInput)
		}
		return err
	})
	return nil, result, sanitizeError(err)
}

func (t *tools) handleReadFile(ctx context.Context, _ *mcpsdk.CallToolRequest, args readFileArgs) (*mcpsdk.CallToolResult, readFileResult, error) {
	var result readFileResult
	principal := t.principal(ctx)
	if args.ArchiveID == 0 || args.Source != "" {
		if err := principal.CheckSource(args.Source); err != nil {
			return nil, result, sanitizeError(err)
		}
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
		args.Count = defaultReadCount
	}
	count := args.Count
	if args.Tail == 0 && count > 0 && count < query.MaxReadLines {
		count++
	}
	var readRes strata.ReadResult
	err := t.run(ctx, func(ctx context.Context) error {
		var err error
		readRes, err = t.reader.Read(strata.WithPrincipal(ctx, principal), query.ReadRequest{
			ArchiveID: args.ArchiveID, Location: args.Location, MachineID: args.MachineID,
			Source: args.Source, Name: args.Name, From: args.From, Count: count, Tail: args.Tail,
		})
		return err
	})
	if err == nil && principal.CheckSource(readRes.File.Source) != nil {
		err = fmt.Errorf("%w: archive %d", strata.ErrNotFound, args.ArchiveID)
	}
	if err == nil {
		lines := readRes.Lines
		if lines == nil {
			lines = []strata.TextLine{}
		}
		result, err = t.fitReadResult(readFileResult{
			File:  listedFileFrom(readRes.File),
			Lines: lines,
		}, args)
	}
	if err != nil {
		return nil, readFileResult{}, sanitizeError(err)
	}
	return nil, result, nil
}
