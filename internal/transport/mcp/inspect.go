package mcp

import (
	"cmp"
	"context"
	"fmt"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	defaultInspectSampleLines = 20
	maxInspectSampleLines     = 50
)

type inspectSchemaArgs struct {
	Source      string          `json:"source,omitzero" jsonschema:"Exact source name from list_files. Required for restricted credentials"`
	Name        string          `json:"name,omitzero" jsonschema:"Exact source-relative path from list_files"`
	Location    strata.Location `json:"location,omitzero" jsonschema:"local or archived. Omit to prefer live files and fall back to archives"`
	MachineID   string          `json:"machine_id,omitzero" jsonschema:"Machine ID from list_files when multiple nodes serve the same source"`
	ArchiveID   int64           `json:"archive_id,omitzero" jsonschema:"Archive ID from list_files to inspect a specific archived version"`
	SampleLines int             `json:"sample_lines,omitzero" jsonschema:"Number of trailing lines to sample, 1 to 50 (default 20)"`
}

// InspectSchemaResult is the inspect_schema tool output.
type InspectSchemaResult struct {
	File   ListedFile            `json:"file"`
	Schema content.SchemaSummary `json:"schema"`
}

func (t *tools) registerInspectTool(server *mcpsdk.Server) {
	schema, err := jsonschema.For[inspectSchemaArgs](nil)
	if err != nil {
		panic(err)
	}
	if prop, ok := schema.Properties["location"]; ok {
		if t.opts.OnlineOnly {
			prop.Enum = []any{string(strata.LocationLocal)}
		} else {
			prop.Enum = []any{string(strata.LocationLocal), string(strata.LocationArchived)}
		}
	}
	setIntBounds(schema, "sample_lines", 1, maxInspectSampleLines)

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name: toolInspectSchema,
		Description: "Sample trailing lines of a live or archived file to discover its format, JSON field names, and candidate timestamp fields (for aggregate_content group_by/time_field). " +
			"Call list_files first if the exact path, machine_id, or archive_id is unknown.",
		InputSchema: schema,
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}, t.handleInspectSchema)
}

func (t *tools) handleInspectSchema(ctx context.Context, _ *mcpsdk.CallToolRequest, args inspectSchemaArgs) (*mcpsdk.CallToolResult, InspectSchemaResult, error) {
	var result InspectSchemaResult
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
	sampleLines := cmp.Or(args.SampleLines, defaultInspectSampleLines)
	if sampleLines < 1 || sampleLines > maxInspectSampleLines {
		return nil, result, fmt.Errorf("%w: sample_lines must be between 1 and %d", strata.ErrInvalidInput, maxInspectSampleLines)
	}

	var readRes strata.ReadResult
	err := t.run(ctx, func(ctx context.Context) error {
		var err error
		readRes, err = t.reader.Read(strata.WithPrincipal(ctx, principal), query.ReadRequest{
			ArchiveID: args.ArchiveID,
			Location:  args.Location,
			MachineID: args.MachineID,
			Source:    args.Source,
			Name:      args.Name,
			Tail:      sampleLines,
		})
		return err
	})
	if err == nil && principal.CheckSource(readRes.File.Source) != nil {
		err = fmt.Errorf("%w: archive %d", strata.ErrNotFound, args.ArchiveID)
	}
	if err != nil {
		return nil, result, sanitizeError(err)
	}

	lines := make([]string, len(readRes.Lines))
	for i, line := range readRes.Lines {
		lines[i] = line.Text
	}
	result = InspectSchemaResult{
		File:   listedFileFrom(readRes.File),
		Schema: content.InspectSample(lines),
	}
	return nil, result, nil
}
