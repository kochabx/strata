package mcp

import (
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

// SearchLine is one line of a match or its context.
type SearchLine struct {
	Text      string `json:"text,omitzero"`
	Truncated bool   `json:"truncated,omitzero"`
}

func searchContext(lines []strata.TextLine) []SearchLine {
	var result []SearchLine
	for _, line := range lines {
		result = append(result, SearchLine{Text: line.Text, Truncated: line.Truncated})
	}
	return result
}

// SearchMatch is one matching line with its line number, projected fields, and context.
type SearchMatch struct {
	Line int64 `json:"line,omitzero"`
	SearchLine
	Fields map[string]any `json:"fields,omitzero"`
	Before []SearchLine   `json:"before,omitzero"`
	After  []SearchLine   `json:"after,omitzero"`
}

// SearchedFile groups matching lines (or summary counts) under their source file.
type SearchedFile struct {
	Source     string          `json:"source"`
	MachineID  string          `json:"machine_id"`
	Name       string          `json:"name"`
	Location   strata.Location `json:"location"`
	ArchiveID  int64           `json:"archive_id,omitzero"`
	MatchCount int             `json:"match_count,omitzero"`
	FirstLine  int64           `json:"first_line,omitzero"`
	LastLine   int64           `json:"last_line,omitzero"`
	Matches    []SearchMatch   `json:"matches,omitzero"`
}

// SearchIssue reports a gap in coverage: an unreachable node, an incomplete
// file list or an unreadable file.
type SearchIssue struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Source    string `json:"source,omitzero"`
	MachineID string `json:"machine_id,omitzero"`
	File      string `json:"file,omitzero"`
}

// SearchWindow is the time window a search covered, so an agent can tell
// how far back it looked and widen since when nothing was found.
type SearchWindow struct {
	Since string `json:"since"`
	Until string `json:"until,omitzero"`
}

// SearchContentResult is the search_content tool output.
type SearchContentResult struct {
	Window   SearchWindow     `json:"window"`
	Stats    strata.QueryStats `json:"stats"`
	Files    []SearchedFile   `json:"files"`
	Cursor   *string          `json:"cursor"`
	Coverage string           `json:"coverage"`
	Issues   []SearchIssue    `json:"issues"`
}

// Coverage describes known gaps through the current page.
const (
	coveragePartial  = "partial"
	coverageComplete = "complete"
)

func coverageOf(issues []SearchIssue) string {
	if len(issues) > 0 {
		return coveragePartial
	}
	return coverageComplete
}

// searchWindow formats the router's Unix-second window as UTC RFC 3339.
func searchWindow(r query.SearchWindow) SearchWindow {
	format := func(at int64) string { return time.Unix(at, 0).UTC().Format(time.RFC3339) }
	w := SearchWindow{}
	if r.Start != 0 {
		w.Since = format(r.Start)
	}
	if r.End != 0 {
		w.Until = format(r.End)
	}
	return w
}

// renderSearchPage returns as many matches as fit the output budget. When
// some do not fit, the cursor rescans from the last returned match's file and
// skips the lines already returned, so no server keeps page state.
func (t *tools) renderSearchPage(page query.SearchResult, priorGap bool) (SearchContentResult, error) {
	full, refs := formatSearchPage(page, priorGap)
	full.Window = searchWindow(page.Window)
	full.Stats = page.Stats
	full.Coverage = coverageOf(full.Issues)

	build := func(count int) (SearchContentResult, error) {
		result := full
		if count == len(refs) {
			result.Cursor = pageCursor(page.NextCursor, result.Coverage)
			return result, nil
		}
		if count == 0 {
			return result, fmt.Errorf("search output budget cannot fit one complete result")
		}
		lastRef := refs[count-1]
		files := make([]SearchedFile, lastRef.fileIdx+1)
		copy(files, full.Files[:lastRef.fileIdx+1])
		lastFile := &files[lastRef.fileIdx]
		if lastRef.matchIdx+1 < len(lastFile.Matches) {
			lastFile.Matches = lastFile.Matches[:lastRef.matchIdx+1]
		}
		result.Files = files
		next, err := query.ResumeAfter(lastRef.resume, lastRef.line)
		if err != nil {
			return result, err
		}
		result.Cursor = pageCursor(next, result.Coverage)
		return result, nil
	}

	result, fits, err := fitPage(t, len(refs), build)
	if err != nil || fits {
		return result, err
	}

	// Even the first match exceeded MaxResultBytes; drop its context and truncate
	// its line text so the caller still receives a bounded match.
	if len(refs) == 0 {
		return SearchContentResult{}, fmt.Errorf("%w: search output exceeds the result budget", strata.ErrInvalidInput)
	}
	candidate, err := build(1)
	if err != nil {
		return SearchContentResult{}, err
	}
	if len(candidate.Files) == 1 && len(candidate.Files[0].Matches) == 1 {
		match := candidate.Files[0].Matches[0]
		match.Before, match.After = nil, nil
		candidate.Files[0].Matches = []SearchMatch{match}
		if fits, err := t.fitsFileResult(candidate); err != nil || fits {
			return candidate, err
		}
		m := &candidate.Files[0].Matches[0]
		m.Truncated = true
		if len(m.Fields) > 0 && len(m.Text) == 0 {
			if data, err := json.Marshal(m.Fields); err == nil {
				m.Text = string(data)
			}
			m.Fields = nil
			if fits, err := t.fitsFileResult(candidate); err != nil || fits {
				return candidate, err
			}
		}
		for len(m.Text) > 0 {
			m.Text = halveText(m.Text)
			if fits, err := t.fitsFileResult(candidate); err != nil || fits {
				return candidate, err
			}
		}
	}
	return SearchContentResult{}, fmt.Errorf("%w: search output exceeds the result budget", strata.ErrInvalidInput)
}

type matchRef struct {
	fileIdx  int
	matchIdx int
	resume   string
	line     int64
}

// formatSearchPage groups matches by file; refs locate each match for resuming.
func formatSearchPage(page query.SearchResult, priorGap bool) (SearchContentResult, []matchRef) {
	var refs []matchRef
	result := SearchContentResult{
		Files:  []SearchedFile{},
		Issues: fileListIssues(page.Warnings),
	}

	for _, file := range page.Files {
		result.Issues = appendFileIssue(result.Issues, file)
		if len(file.Matches) == 0 {
			continue
		}
		sf := SearchedFile{
			Source:    file.Source,
			MachineID: file.MachineID,
			Name:      file.Name,
			Location:  file.Location,
			ArchiveID: file.ID,
			Matches:   make([]SearchMatch, 0, len(file.Matches)),
		}
		fileIdx := len(result.Files)
		for matchIdx, hit := range file.Matches {
			refs = append(refs, matchRef{fileIdx: fileIdx, matchIdx: matchIdx, resume: file.Resume, line: hit.Line})
			sf.Matches = append(sf.Matches, SearchMatch{
				Line:       hit.Line,
				SearchLine: SearchLine{Text: hit.Text, Truncated: hit.Truncated},
				Fields:     hit.Fields,
				Before:     searchContext(hit.Before),
				After:      searchContext(hit.After),
			})
		}
		result.Files = append(result.Files, sf)
	}
	result.Issues = appendPriorGap(result.Issues, priorGap)
	return result, refs
}

func appendPriorGap(issues []SearchIssue, priorGap bool) []SearchIssue {
	if !priorGap {
		return issues
	}
	return append(issues, SearchIssue{
		Code: "previous_page_incomplete", Message: "An earlier page had incomplete coverage",
	})
}

func appendFileIssue(issues []SearchIssue, file query.SearchedFile) []SearchIssue {
	if file.Error == "" {
		return issues
	}
	return append(issues, SearchIssue{
		Code: "file_unreadable", Source: file.Source, MachineID: file.MachineID,
		File: file.Name, Message: file.Error,
	})
}

func fileListIssues(warnings []strata.NodeWarning) []SearchIssue {
	issues := make([]SearchIssue, 0, len(warnings))
	for _, warning := range warnings {
		code := "node_unavailable"
		if warning.IncompleteFileList {
			code = "file_list_incomplete"
		}
		issues = append(issues, SearchIssue{
			Code:      code,
			MachineID: warning.MachineID,
			Message:   warning.Error,
		})
	}
	return issues
}

type fileSummaryRef struct {
	resume   string
	lastLine int64
}
