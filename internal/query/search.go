package query

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// SearchRequest searches file contents line by line.
type SearchRequest struct {
	Scope      strata.Scope
	Filter     strata.Filter
	Text       string
	Regex      string
	Before     int
	After      int
	MaxMatches int // matches returned per call across files, 1 to MaxMatchesLimit, default DefaultMaxMatches
	Cursor     string
	Raw        bool // skip redaction; transports allow it only for trusted callers
}

type SearchResult struct {
	// Window is the time window searched; a cursor keeps the first page's.
	Window     SearchWindow         `json:"window"`
	Files      []SearchedFile       `json:"files"`
	NextCursor string               `json:"next_cursor,omitzero"`
	Warnings   []strata.NodeWarning `json:"warnings,omitzero"`
}

// SearchWindow is a searched time window in Unix seconds; End 0 means now.
type SearchWindow struct {
	Start int64 `json:"start_unix"`
	End   int64 `json:"end_unix,omitzero"`
}

type SearchedFile struct {
	strata.FileInfo
	Matches     []strata.Match `json:"matches"`
	MoreMatches bool           `json:"more_matches,omitzero"`
	Error       string         `json:"error,omitzero"`
	// Resume restarts the search at this file's slice of the page; pass it
	// to ResumeAfter to continue after a match that was returned.
	Resume string `json:"-"`
}

// ResumeAfter returns a cursor that rescans resume's file slice and skips
// matches at or before line, so a caller can return part of a page.
func ResumeAfter(resume string, line int64) (string, error) {
	c, err := decodeCursor(resume)
	if err != nil || c.File == "" {
		return "", fmt.Errorf("%w: invalid resume cursor", strata.ErrInvalidInput)
	}
	c.Skip = max(c.Skip, line)
	return c.encode(), nil
}

// Match limits per call, shared by the CLI, HTTP and MCP: callers pass 0 for
// the default, so it is defined only here.
const (
	DefaultMaxMatches = 1000
	MaxMatchesLimit   = 1000
)

// MaxContextLines bounds the context lines before and after each match.
const MaxContextLines = 5

// pageFiles bounds the files queued in one search page.
const pageFiles = 10

// Search scans live files first, then archives. Each call returns at most
// MaxMatches matches and scans at most pageFiles files, one bounded slice per
// file; NextCursor resumes exactly where the page stopped, inside a file when
// needed.
func (r *Router) Search(ctx context.Context, req SearchRequest) (SearchResult, error) {
	if err := strata.PrincipalFrom(ctx).CheckSource(req.Filter.SourceName); err != nil {
		return SearchResult{}, err
	}
	scope, scopeErr := r.scope(req.Scope)
	if scopeErr != nil {
		return SearchResult{}, scopeErr
	}
	req.Scope = scope
	query, err := content.Matcher{Text: req.Text, Regex: req.Regex}.Compile()
	if err != nil {
		return SearchResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	if r.cfg.Mode != strata.ModeOnline && !req.Filter.HasCriteria() {
		return SearchResult{}, fmt.Errorf("%w: at least one file filter is required", strata.ErrInvalidInput)
	}
	if err := req.Filter.Validate(); err != nil {
		return SearchResult{}, err
	}

	c, err := decodeCursor(req.Cursor)
	if err != nil {
		return SearchResult{}, err
	}
	hash := searchHash(req)
	if req.Cursor != "" {
		if c.Query != hash {
			return SearchResult{}, fmt.Errorf("%w: cursor belongs to a different search; pass the same arguments or restart", strata.ErrInvalidInput)
		}
		// A lookback such as 1h is re-evaluated on every request; the
		// first page's window keeps the file set stable across pages.
		req.Filter.TimeRange = strata.TimeRange{Start: c.Start, End: c.End}
	}
	// Without a start or a filename pattern, a search would read every
	// archive of the matched files, however old.
	if req.Scope.Includes(strata.LocationArchived) && req.Filter.TimeRange.Start == 0 && req.Filter.Pattern == "" {
		return SearchResult{}, fmt.Errorf("%w: searching archives needs a time window start (start/range) or a filename pattern; use scope local for live files only", strata.ErrInvalidInput)
	}
	if req.Before < 0 || req.Before > MaxContextLines || req.After < 0 || req.After > MaxContextLines {
		return SearchResult{}, fmt.Errorf("%w: before_lines and after_lines must be between 0 and %d", strata.ErrInvalidInput, MaxContextLines)
	}
	req.MaxMatches = cmp.Or(req.MaxMatches, DefaultMaxMatches)
	if req.MaxMatches < 1 || req.MaxMatches > MaxMatchesLimit {
		return SearchResult{}, fmt.Errorf("%w: max_matches must be between 1 and %d", strata.ErrInvalidInput, MaxMatchesLimit)
	}
	if c.Phase != "" && !req.Scope.Includes(c.Phase) {
		return SearchResult{}, fmt.Errorf("%w: cursor belongs to a different scope", strata.ErrInvalidInput)
	}
	if c.Phase == "" {
		c.Phase = r.startPhase(req.Scope, req.Filter)
	}
	window := SearchWindow{Start: req.Filter.TimeRange.Start, End: req.Filter.TimeRange.End}
	result := SearchResult{Window: window, Files: []SearchedFile{}}
	next, err := r.searchPage(ctx, req, query, c, &result)
	if err != nil {
		return result, err
	}
	stamp := func(value cursor) string {
		value.Start, value.End, value.Query = req.Filter.TimeRange.Start, req.Filter.TimeRange.End, hash
		return value.encode()
	}
	if next != nil {
		result.NextCursor = stamp(*next)
	}
	for i := range result.Files {
		if resume := result.Files[i].Resume; resume != "" {
			at, _ := decodeCursor(resume)
			result.Files[i].Resume = stamp(at)
		}
	}
	return result, nil
}

// searchHash binds a cursor to the files and lines it searches. The time
// window is carried in the cursor itself; context and limits may change.
func searchHash(req SearchRequest) string {
	filter := req.Filter
	filter.TimeRange = strata.TimeRange{}
	data, _ := json.Marshal(struct {
		Scope  strata.Scope
		Filter strata.Filter
		Text   string
		Regex  string
		Raw    bool
	}{req.Scope, filter, req.Text, req.Regex, req.Raw})
	sum := sha256.Sum256(data)
	return base64.RawURLEncoding.EncodeToString(sum[:12])
}
