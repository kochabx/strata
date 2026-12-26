package mcp

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/input"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	toolListSources      = "list_sources"
	toolListFiles        = "list_files"
	toolReadFile         = "read_file"
	toolInspectSchema    = "inspect_schema"
	toolSearchContent    = "search_content"
	toolAggregateContent = "aggregate_content"

	outputContent   = "content"
	outputFilesOnly = "files_only"

	defaultListLimit = 200
	defaultReadCount = 200
)

type tools struct {
	reader Reader
	opts   Options
	slot   chan struct{}
}

// run applies the deadline and the process-wide concurrency bound.
func (t *tools) run(ctx context.Context, fn func(context.Context) error) error {
	timeout := cmp.Or(t.opts.ToolTimeout, defaultToolTimeout)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case t.slot <- struct{}{}:
		defer func() { <-t.slot }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return fn(ctx)
}

const progressInterval = 500 * time.Millisecond

func progressReporter(ctx context.Context, req *mcpsdk.CallToolRequest) func(scannedFiles, matches int) {
	if req == nil || req.Session == nil || req.Params == nil {
		return nil
	}
	token := req.Params.GetProgressToken()
	if token == nil {
		return nil
	}
	var mu sync.Mutex
	var last time.Time
	return func(scannedFiles, matches int) {
		mu.Lock()
		now := time.Now()
		if !last.IsZero() && now.Sub(last) < progressInterval {
			mu.Unlock()
			return
		}
		last = now
		mu.Unlock()
		_ = req.Session.NotifyProgress(ctx, &mcpsdk.ProgressNotificationParams{
			ProgressToken: token,
			Progress:      float64(scannedFiles),
			Message:       fmt.Sprintf("scanned %d files, %d matches", scannedFiles, matches),
		})
	}
}

func sanitizeError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, strata.ErrInvalidInput),
		errors.Is(err, strata.ErrNotFound),
		errors.Is(err, strata.ErrForbidden),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, context.Canceled):
		return err
	default:
		log.Warn("MCP tool internal error", "error", err)
		return errors.New("internal error; check server logs")
	}
}

type fileFilters struct {
	Scope            string `json:"scope,omitzero" jsonschema:"all (default), live (online files on nodes), or archived (object storage)"`
	MachineID        string `json:"machine_id,omitzero" jsonschema:"Exact machine ID of the node"`
	Source           string `json:"source,omitzero" jsonschema:"Exact configured source name. Omit to search all sources with an unrestricted credential"`
	Name             string `json:"name,omitzero" jsonschema:"Exact source-relative file path"`
	FilenameContains string `json:"filename_contains,omitzero" jsonschema:"Substring matched against the source-relative file path (filename, directory, or path fragment)"`
	Until            string `json:"until,omitzero" jsonschema:"Optional end of time window, same format as since (e.g. 2h means two hours ago). Omit to search up to now"`
}

type filterArgs struct {
	fileFilters
	Group           string `json:"group,omitzero" jsonschema:"Exact archive display group"`
	FilenamePattern string `json:"filename_pattern,omitzero" jsonschema:"POSIX regex matched against archive source-relative paths (e.g. app-2026-12-0[1-3]); searches archives only when set"`
	Fingerprint     string `json:"fingerprint,omitzero" jsonschema:"Exact archive file fingerprint; searches archives only when set"`
	Since           string `json:"since" jsonschema:"Required. Start of time window: lookback (e.g. 30m, 24h, 7d) or RFC 3339 timestamp with timezone. Match dates from the request or filename, or start with 24h and widen as needed"`
	Cursor          string `json:"cursor,omitzero" jsonschema:"Non-null cursor from the previous page. Keep all other arguments identical"`
}

// filter applies the same rules as the CLI filter flags.
func (a filterArgs) filter(requireSince bool) (strata.Scope, strata.Filter, error) {
	scope, err := strata.ParseScope(a.Scope)
	if err != nil {
		return scope, strata.Filter{}, err
	}
	if requireSince && strings.TrimSpace(a.Since) == "" {
		return scope, strata.Filter{}, fmt.Errorf(`%w: since is required: pass a lookback such as "6h" or "7d", or a time such as "2026-12-03T20:00:00+08:00"`, strata.ErrInvalidInput)
	}
	window, err := input.RelativeTimeRange(a.Since, a.Until, time.Now())
	if err != nil {
		return scope, strata.Filter{}, err
	}
	filter := strata.Filter{
		MachineID: a.MachineID, SourceName: a.Source, DisplayGroup: a.Group, Name: a.Name,
		Fingerprint: a.Fingerprint, Contains: a.FilenameContains, Pattern: a.FilenamePattern,
		TimeRange: window,
	}
	return scope, filter, filter.Validate()
}

type searchArgs struct {
	filterArgs
	Text        string   `json:"text,omitzero" jsonschema:"Case-sensitive literal substring. Supply either text or regex"`
	Regex       string   `json:"regex,omitzero" jsonschema:"Go (RE2) regular expression matched per line. Supply either regex or text"`
	Fields      []string `json:"fields,omitzero" jsonschema:"Optional JSON field paths (e.g. [\"url\", \"errno\", \"method\"]) to project from matching JSON lines instead of returning full raw text"`
	OutputMode  string   `json:"output_mode,omitzero" jsonschema:"content (default) returns matching lines; files_only returns per-file match counts and line ranges without line text"`
	BeforeLines int      `json:"before_lines,omitzero" jsonschema:"Context lines before each match, 0 to 5"`
	AfterLines  int      `json:"after_lines,omitzero" jsonschema:"Context lines after each match, 0 to 5"`
	MaxMatches  int      `json:"max_matches,omitzero"`
}

// toolCursor wraps the router cursor, which carries the frozen window and
// the query binding, with whether an earlier page had incomplete coverage.
type toolCursor struct {
	Position string `json:"c,omitzero"`
	Partial  bool   `json:"g,omitzero"`
}

func (c toolCursor) encode() string {
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
}

func pageCursor(position, coverage string) *string {
	if position == "" {
		return nil
	}
	return new((toolCursor{Position: position, Partial: coverage == coveragePartial}).encode())
}

func decodeToolCursor(value string) (toolCursor, error) {
	var c toolCursor
	if value == "" {
		return c, nil
	}
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || json.Unmarshal(data, &c) != nil || c.Position == "" {
		return toolCursor{}, fmt.Errorf("%w: invalid cursor; restart the search without it", strata.ErrInvalidInput)
	}
	return c, nil
}
