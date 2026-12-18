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
	Text      string `json:"text"`
	Truncated bool   `json:"truncated,omitzero"`
}

func searchContext(lines []strata.TextLine) []SearchLine {
	var result []SearchLine
	for _, line := range lines {
		result = append(result, SearchLine{Text: line.Text, Truncated: line.Truncated})
	}
	return result
}

// SearchMatch is one matching line with its context and origin.
type SearchMatch struct {
	SearchLine
	Before    []SearchLine    `json:"before,omitzero"`
	After     []SearchLine    `json:"after,omitzero"`
	Source    string          `json:"source"`
	MachineID string          `json:"machine_id"`
	File      string          `json:"file"`
	Location  strata.Location `json:"location"`
	ArchiveID int64           `json:"archive_id,omitzero"`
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
	Window   SearchWindow  `json:"window"`
	Matches  []SearchMatch `json:"matches"`
	Cursor   *string       `json:"cursor"`
	HasMore  bool          `json:"has_more"`
	Coverage string        `json:"coverage"`
	Issues   []SearchIssue `json:"issues"`
}

// Coverage values: only a final page with complete coverage proves that the
// query has no matches.
const (
	coveragePending  = "pending"  // more pages remain
	coveragePartial  = "partial"  // a gap was found on this or an earlier page
	coverageComplete = "complete" // every page scanned without a known gap
)

func coverageOf(issues []SearchIssue, hasMore bool) string {
	switch {
	case len(issues) > 0:
		return coveragePartial
	case hasMore:
		return coveragePending
	default:
		return coverageComplete
	}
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
	build := func(count int) (SearchContentResult, error) {
		result := full
		result.Matches = full.Matches[:count]
		next := page.NextCursor
		if count < len(refs) {
			if count == 0 {
				return result, fmt.Errorf("search output budget cannot fit one complete result")
			}
			var err error
			if next, err = query.ResumeAfter(refs[count-1].resume, refs[count-1].line); err != nil {
				return result, err
			}
		}
		result.HasMore = next != ""
		result.Coverage = coverageOf(result.Issues, result.HasMore)
		result.Cursor = nil
		if result.HasMore {
			cursor := toolCursor{Position: next, Partial: result.Coverage == coveragePartial}
			result.Cursor = new(cursor.encode())
		}
		return result, nil
	}
	result, err := build(len(refs))
	if err != nil {
		return result, err
	}
	encoded, err := json.Marshal(result)
	if err != nil || len(encoded) <= t.opts.MaxResultBytes {
		return result, err
	}

	// Count the fixed fields and each match once. Candidate sizes then differ
	// only by the included match bytes and the URL-safe cursor's length.
	base := full
	base.Matches = []SearchMatch{}
	base.HasMore = true
	base.Coverage = coverageOf(base.Issues, true)
	base.Cursor = new("")
	encoded, err = json.Marshal(base)
	if err != nil {
		return SearchContentResult{}, err
	}
	budget := t.opts.MaxResultBytes - len(encoded)
	prefix := make([]int, len(refs))
	for i, match := range full.Matches[:max(len(refs)-1, 0)] {
		item, err := json.Marshal(match)
		if err != nil {
			return SearchContentResult{}, err
		}
		prefix[i+1] = prefix[i] + len(item)
		if i > 0 {
			prefix[i+1]++
		}
	}
	// Search each run of matches from the same file independently. A cursor
	// can shrink at a file boundary when the next file has a shorter key.
	best := 0
	for start := 0; start < len(refs)-1; {
		end := start + 1
		for end < len(refs)-1 && refs[end].resume == refs[start].resume {
			end++
		}
		low, high := start+1, end
		for low <= high {
			count := low + (high-low)/2
			candidate, err := build(count)
			if err != nil {
				return SearchContentResult{}, err
			}
			if prefix[count]+len(*candidate.Cursor) <= budget {
				best = count
				low = count + 1
			} else {
				high = count - 1
			}
		}
		start = end
	}
	if best == 0 {
		return SearchContentResult{}, fmt.Errorf("search output exceeds the result budget")
	}
	return build(best)
}

type matchRef struct {
	resume string
	line   int64
}

// formatSearchPage flattens a router page; refs locate each match for resuming.
func formatSearchPage(page query.SearchResult, priorGap bool) (SearchContentResult, []matchRef) {
	var refs []matchRef
	result := SearchContentResult{
		Matches: []SearchMatch{},
		Issues:  []SearchIssue{},
		HasMore: page.NextCursor != "",
	}

	for _, warning := range page.Warnings {
		code := "node_unavailable"
		if warning.IncompleteFileList {
			code = "file_list_incomplete"
		}
		result.Issues = append(result.Issues, SearchIssue{
			Code:      code,
			MachineID: warning.MachineID,
			Message:   warning.Error,
		})
	}
	for _, file := range page.Files {
		if file.Error != "" {
			result.Issues = append(result.Issues, SearchIssue{
				Code:      "file_unreadable",
				Source:    file.Source,
				MachineID: file.MachineID,
				File:      file.Name,
				Message:   file.Error,
			})
		}
		for _, hit := range file.Matches {
			refs = append(refs, matchRef{resume: file.Resume, line: hit.Line})
			result.Matches = append(result.Matches, SearchMatch{
				Text: hit.Text, Truncated: hit.Truncated,
				Before:    searchContext(hit.Before),
				After:     searchContext(hit.After),
				Source:    file.Source,
				MachineID: file.MachineID,
				File:      file.Name,
				Location:  file.Location,
				ArchiveID: file.ID,
			})
		}
	}
	if priorGap {
		result.Issues = append(result.Issues, SearchIssue{
			Code:    "previous_page_incomplete",
			Message: "An earlier page had incomplete coverage",
		})
	}
	result.Coverage = coverageOf(result.Issues, result.HasMore)
	return result, refs
}
