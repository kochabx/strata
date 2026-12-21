package mcp

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type listSourcesArgs struct{}

type listFilesArgs struct {
	fileFilters
	Group           string `json:"group,omitzero" jsonschema:"Exact archive display group"`
	FilenamePattern string `json:"filename_pattern,omitzero" jsonschema:"POSIX regex matched against archive source-relative paths (searches archives only when set)"`
	Fingerprint     string `json:"fingerprint,omitzero" jsonschema:"Exact file fingerprint"`
	Since           string `json:"since,omitzero" jsonschema:"Optional start of time window: lookback (e.g. 24h, 7d) or RFC 3339 timestamp with timezone"`
	Limit           int    `json:"limit,omitzero" jsonschema:"Page size, 1 to 1000 (default 50)"`
	Cursor          string `json:"cursor,omitzero" jsonschema:"Non-null cursor from the previous page. Keep all other filters identical; preserves the original time window"`
}

type readFileArgs struct {
	Source    string          `json:"source,omitzero" jsonschema:"Exact source name from list_files. Required for restricted credentials"`
	Name      string          `json:"name,omitzero" jsonschema:"Exact source-relative path from list_files"`
	Location  strata.Location `json:"location,omitzero" jsonschema:"local or archived. Omit to prefer live files and fall back to archives"`
	MachineID string          `json:"machine_id,omitzero" jsonschema:"Machine ID from list_files when multiple nodes serve the same source"`
	ArchiveID int64           `json:"archive_id,omitzero" jsonschema:"Archive ID from list_files to read a specific archived version"`
	From      int64           `json:"from,omitzero" jsonschema:"First line to read, 1-based. Omit to start at line 1"`
	Count     int             `json:"count,omitzero" jsonschema:"Number of lines to read, 1 to 1000 (default 50). May return fewer lines if the byte budget is reached; use next_from to continue"`
	Tail      int             `json:"tail,omitzero" jsonschema:"Read the last N lines, 1 to 1000. Use alone without from/count. Returns the newest lines that fit the response byte budget, without line numbers"`
}

// ListedFile is the lean file metadata returned by list_files.
type ListedFile struct {
	Location     strata.Location `json:"location"`
	MachineID    string          `json:"machine_id"`
	Source       string          `json:"source"`
	Name         string          `json:"name"`
	DisplayGroup string          `json:"group,omitzero"`
	Size         int64           `json:"size"`
	ModifyTime   string          `json:"modify_time,omitzero"`
	ArchiveID    int64           `json:"archive_id,omitzero"`
}

func listedFilesFrom(files []strata.FileInfo) []ListedFile {
	out := make([]ListedFile, len(files))
	for i, f := range files {
		lf := ListedFile{
			Location:     f.Location,
			MachineID:    f.MachineID,
			Source:       f.Source,
			Name:         f.Name,
			DisplayGroup: f.DisplayGroup,
			Size:         f.Size,
			ArchiveID:    f.ID,
		}
		if !f.ModifyTime.IsZero() {
			lf.ModifyTime = f.ModifyTime.UTC().Format(time.RFC3339)
		}
		out[i] = lf
	}
	return out
}

type listFilesResult struct {
	Files    []ListedFile  `json:"files"`
	Cursor   *string       `json:"cursor"`
	Coverage string        `json:"coverage"`
	Issues   []SearchIssue `json:"issues"`
}

type readFileResult struct {
	strata.ReadResult
	NextFrom int64 `json:"next_from,omitzero"`
}

func setScopeSchema(schema *jsonschema.Schema, onlineOnly bool) {
	if prop, ok := schema.Properties["scope"]; ok {
		if onlineOnly {
			prop.Enum = []any{"all", "local"}
			prop.Description = "local or all searches online files."
		} else {
			prop.Enum = []any{"all", "local", "archived"}
		}
	}
}

func setIntBounds(schema *jsonschema.Schema, field string, minVal, maxVal float64) {
	if prop, ok := schema.Properties[field]; ok {
		prop.Minimum = new(minVal)
		prop.Maximum = new(maxVal)
	}
}

func (t *tools) registerSourceTools(server *mcpsdk.Server) {
	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "list_sources",
		Description: "Discover file sources this credential can read and the live nodes currently serving them.",
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}, func(ctx context.Context, _ *mcpsdk.CallToolRequest, _ listSourcesArgs) (*mcpsdk.CallToolResult, SourcesOverview, error) {
		var overview SourcesOverview
		err := t.run(ctx, func(ctx context.Context) error {
			var err error
			overview, err = t.sources(ctx, t.principal(ctx))
			return err
		})
		return nil, overview, sanitizeError(err)
	})
}

func (t *tools) registerFileTools(server *mcpsdk.Server) {
	listSchema, err := jsonschema.For[listFilesArgs](nil)
	if err != nil {
		panic(err)
	}
	setScopeSchema(listSchema, t.opts.OnlineOnly)
	setIntBounds(listSchema, "limit", 1, float64(query.MaxFilesPageLimit))

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "list_files",
		Description: "Find live and archived files (including empty files) by filename, path, source, or time window. Follow a non-null cursor with identical arguments for more pages. Check coverage and issues for any gaps.",
		InputSchema: listSchema,
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}, func(ctx context.Context, _ *mcpsdk.CallToolRequest, args listFilesArgs) (*mcpsdk.CallToolResult, listFilesResult, error) {
		var result listFilesResult
		scope, filter, err := (filterArgs{
			fileFilters:     args.fileFilters,
			Group:           args.Group,
			FilenamePattern: args.FilenamePattern,
			Fingerprint:     args.Fingerprint,
			Since:           args.Since,
		}).filter(false)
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
			limit = 50
		}
		err = t.run(ctx, func(ctx context.Context) error {
			ctx = strata.WithPrincipal(ctx, principal)
			for {
				page, err := t.reader.Files(ctx, query.FilesRequest{Scope: scope, Filter: filter, Limit: limit, Cursor: token.Position})
				if err != nil {
					return err
				}
				listed := listedFilesFrom(page.Files)
				issues := fileListIssues(page.Warnings)
				if token.Partial {
					issues = append(issues, SearchIssue{Code: "previous_page_incomplete", Message: "An earlier page had incomplete coverage"})
				}
				candidate := listFilesResult{Files: listed, Issues: issues, Coverage: coverageOf(issues)}
				if page.NextCursor != "" {
					candidate.Cursor = new((toolCursor{Position: page.NextCursor, Partial: len(issues) > 0}).encode())
				}
				fits, err := t.fitsFileResult(candidate)
				if err != nil || fits {
					result = candidate
					return err
				}
				if limit <= 1 || len(listed) <= 1 {
					return fmt.Errorf("%w: file metadata exceeds the MCP response size limit", strata.ErrInvalidInput)
				}
				limit = max(1, len(listed)/2)
			}
		})
		return nil, result, sanitizeError(err)
	})

	readSchema, err := jsonschema.For[readFileArgs](nil)
	if err != nil {
		panic(err)
	}
	if prop, ok := readSchema.Properties["location"]; ok {
		if t.opts.OnlineOnly {
			prop.Enum = []any{string(strata.LocationLocal)}
		} else {
			prop.Enum = []any{string(strata.LocationLocal), string(strata.LocationArchived)}
		}
	}
	setIntBounds(readSchema, "from", 1, 1<<50)
	setIntBounds(readSchema, "count", 1, float64(query.MaxReadLines))
	setIntBounds(readSchema, "tail", 1, float64(query.MaxReadLines))

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "read_file",
		Description: "Read lines from a known live or archived file (with server redaction) using from/count or tail. Call list_files first if the exact path, machine_id, or archive_id is unknown. Output is byte-budgeted: follow next_from as from to continue forward; tail returns the newest lines that fit without line numbers. Use search_content to find lines by keyword.",
		InputSchema: readSchema,
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}, func(ctx context.Context, _ *mcpsdk.CallToolRequest, args readFileArgs) (*mcpsdk.CallToolResult, readFileResult, error) {
		var result readFileResult
		principal := t.principal(ctx)
		if err := principal.CheckSource(args.Source); err != nil {
			return nil, result, sanitizeError(err)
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
		if err == nil && principal.CheckSource(result.File.Source) != nil {
			err = fmt.Errorf("%w: archive %d", strata.ErrNotFound, args.ArchiveID)
		}
		if err == nil {
			result, err = t.fitReadResult(result, args)
		}
		if err != nil {
			return nil, readFileResult{}, sanitizeError(err)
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
	if args.Tail > 0 && len(lines) > 0 {
		lines = slices.Clone(lines)
		for i := range lines {
			lines[i].Number = 0
		}
	}
	available := len(lines)
	if args.Tail == 0 {
		available = min(available, args.Count)
	}
	build := func(n int) readFileResult {
		page := result
		if args.Tail > 0 {
			page.Lines = lines[len(lines)-n:]
		} else {
			page.Lines = lines[:n]
		}
		more := n < len(lines) || (args.Tail == 0 && args.Count == query.MaxReadLines && n == args.Count)
		if args.Tail == 0 && more && n > 0 && lines[n-1].Number > 0 {
			page.NextFrom = lines[n-1].Number + 1
		}
		return page
	}
	if fits, err := t.fitsFileResult(build(available)); err != nil {
		return readFileResult{}, err
	} else if fits {
		return build(available), nil
	}
	if available > 1 {
		low, high, best := 1, available-1, 0
		for low <= high {
			mid := low + (high-low)/2
			fits, err := t.fitsFileResult(build(mid))
			if err != nil {
				return readFileResult{}, err
			}
			if fits {
				best = mid
				low = mid + 1
			} else {
				high = mid - 1
			}
		}
		if best > 0 {
			return build(best), nil
		}
	}
	if available > 0 {
		page := build(1)
		line := lines[0]
		if args.Tail > 0 {
			line = lines[len(lines)-1]
		}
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
