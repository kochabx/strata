package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/input"
	"github.com/kochabx/strata/internal/strata"
)

type tools struct {
	reader Reader
	opts   Options
	slot   chan struct{}
}

// run applies the deadline and the process-wide concurrency bound.
func (t *tools) run(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, toolTimeout)
	defer cancel()
	select {
	case t.slot <- struct{}{}:
		defer func() { <-t.slot }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return fn(ctx)
}

func sanitizeError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, strata.ErrInvalidInput),
		errors.Is(err, strata.ErrNotFound),
		errors.Is(err, strata.ErrForbidden),
		errors.Is(err, strata.ErrFileSnapshotExpired),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, context.Canceled):
		return err
	default:
		log.Warn("MCP tool internal error", "error", err)
		return errors.New("internal error; check server logs")
	}
}

type fileFilters struct {
	Scope            string `json:"scope,omitzero" jsonschema:"all (default), local (live files on agents) or archived (object storage)"`
	MachineID        string `json:"machine_id,omitzero" jsonschema:"Exact machine ID of the producing agent"`
	Source           string `json:"source,omitzero" jsonschema:"Exact configured log source name, such as files. Omit to search all sources with an unrestricted credential"`
	Name             string `json:"name,omitzero" jsonschema:"Exact source-relative filename"`
	FilenameContains string `json:"filename_contains,omitzero" jsonschema:"Substring of the source-relative filename. Use for a log basename, path fragment, or service directory in live and archived files"`
	Until            string `json:"until,omitzero" jsonschema:"Optional end of the time window, in the same forms as since (2h means two hours ago); files created before it are searched. Omit to search up to now"`
}

type filterArgs struct {
	fileFilters
	Group           string `json:"group,omitzero" jsonschema:"Exact archive display group"`
	FilenamePattern string `json:"filename_pattern,omitzero" jsonschema:"POSIX regular expression matched against the source-relative filename of archives, e.g. app-2026-12-0[1-3]; only archives are searched when it is set"`
	Fingerprint     string `json:"fingerprint,omitzero" jsonschema:"Exact file fingerprint"`
	Since           string `json:"since" jsonschema:"Required. Start of the time window: a lookback from now such as 30m, 24h or 7d, or a timestamp with a zone offset. Cover dates in the request or filename. Otherwise start with 24h and widen as needed. Files last written at or after it are searched"`
	Cursor          string `json:"cursor,omitzero" jsonschema:"Non-null cursor from the previous page. Keep the same search arguments"`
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
	Text  string `json:"text,omitzero" jsonschema:"Case-sensitive literal substring. Supply either text or regex"`
	Regex string `json:"regex,omitzero" jsonschema:"Go (RE2) regular expression matched against each line. Supply either regex or text"`
	filterArgs
	BeforeLines int `json:"before_lines,omitzero" jsonschema:"Context lines before each match, 0 to 5"`
	AfterLines  int `json:"after_lines,omitzero" jsonschema:"Context lines after each match, 0 to 5"`
	MaxMatches  int `json:"max_matches,omitzero"`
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
