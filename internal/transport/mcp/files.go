package mcp

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type listSourcesArgs struct{}

type listFilesArgs struct {
	filterArgs
	Limit int `json:"limit,omitzero" jsonschema:"Page size"`
}

type readFileArgs struct {
	Source    string          `json:"source,omitzero" jsonschema:"Exact source name from list_files. Required for restricted credentials"`
	Name      string          `json:"name,omitzero" jsonschema:"Exact source-relative path from list_files"`
	Location  strata.Location `json:"location,omitzero" jsonschema:"local or archived. Omit to prefer live files and fall back to archives"`
	MachineID string          `json:"machine_id,omitzero" jsonschema:"Machine ID from list_files when multiple nodes serve the same source"`
	ArchiveID int64           `json:"archive_id,omitzero" jsonschema:"Archive ID from list_files to read a specific archived version"`
	From      int64           `json:"from,omitzero" jsonschema:"First line to read, 1-based. Omit to start at line 1"`
	Count     int             `json:"count,omitzero" jsonschema:"Number of lines to read"`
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

func listedFileFrom(f strata.FileInfo) ListedFile {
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
	return lf
}

func listedFilesFrom(files []strata.FileInfo) []ListedFile {
	out := make([]ListedFile, len(files))
	for i, f := range files {
		out[i] = listedFileFrom(f)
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
	File     ListedFile        `json:"file"`
	Lines    []strata.TextLine `json:"lines"`
	NextFrom int64             `json:"next_from,omitzero"`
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
		Name:        toolListSources,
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
	listSchema.Required = slices.DeleteFunc(listSchema.Required, func(field string) bool { return field == "since" })
	listSchema.Properties["since"].Description = "Optional start of time window: lookback (e.g. 24h, 7d) or RFC 3339 timestamp with timezone"
	setScopeSchema(listSchema, t.opts.OnlineOnly)
	setIntBounds(listSchema, "limit", 1, float64(query.MaxFilesPageLimit))
	listSchema.Properties["limit"].Description = fmt.Sprintf("Page size, 1 to %d (default %d)", query.MaxFilesPageLimit, defaultListLimit)

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        toolListFiles,
		Description: "Find live and archived files (including empty files) by filename, path, source, or time window. Follow a non-null cursor with identical arguments for more pages. Check coverage and issues for any gaps.",
		InputSchema: listSchema,
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}, t.handleListFiles)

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
	readSchema.Properties["count"].Description = fmt.Sprintf("Number of lines to read, 1 to %d (default %d). May return fewer lines if the byte budget is reached; use next_from to continue", query.MaxReadLines, defaultReadCount)
	setIntBounds(readSchema, "tail", 1, float64(query.MaxReadLines))

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        toolReadFile,
		Description: "Read lines from a known live or archived file (with server redaction) using from/count or tail. Call list_files first if the exact path, machine_id, or archive_id is unknown. Output is byte-budgeted: follow next_from as from to continue forward; tail returns the newest lines that fit without line numbers. Use search_content to find lines by keyword.",
		InputSchema: readSchema,
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}, t.handleReadFile)
}
