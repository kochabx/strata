package mcp

import (
	"fmt"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

type fileIdentityKey struct {
	location  strata.Location
	machineID string
	source    string
	name      string
	archiveID int64
}

// renderFilesOnlyPage aggregates matches per file into match_count, first_line,
// and last_line without returning line text, bounded by MaxResultBytes.
func (t *tools) renderFilesOnlyPage(page query.SearchResult, priorGap bool) (SearchContentResult, error) {
	result := SearchContentResult{
		Window: searchWindow(page.Window),
		Stats:  page.Stats,
		Files:  []SearchedFile{},
		Issues: fileListIssues(page.Warnings),
	}
	var refs []fileSummaryRef
	indexByFile := make(map[fileIdentityKey]int)
	for _, file := range page.Files {
		result.Issues = appendFileIssue(result.Issues, file)
		if file.Summary == nil || file.Summary.Count == 0 {
			continue
		}
		firstLine := file.Summary.FirstLine
		lastLine := file.Summary.LastLine
		key := fileIdentityKey{
			location:  file.Location,
			machineID: file.MachineID,
			source:    file.Source,
			name:      file.Name,
			archiveID: file.ID,
		}
		if idx, ok := indexByFile[key]; ok {
			sf := &result.Files[idx]
			sf.MatchCount += file.Summary.Count
			if firstLine > 0 && (sf.FirstLine == 0 || firstLine < sf.FirstLine) {
				sf.FirstLine = firstLine
			}
			if lastLine > sf.LastLine {
				sf.LastLine = lastLine
			}
			refs[idx] = fileSummaryRef{resume: file.Resume, lastLine: lastLine}
			continue
		}
		indexByFile[key] = len(result.Files)
		result.Files = append(result.Files, SearchedFile{
			Source:     file.Source,
			MachineID:  file.MachineID,
			Name:       file.Name,
			Location:   file.Location,
			ArchiveID:  file.ID,
			MatchCount: file.Summary.Count,
			FirstLine:  firstLine,
			LastLine:   lastLine,
		})
		refs = append(refs, fileSummaryRef{resume: file.Resume, lastLine: lastLine})
	}
	result.Issues = appendPriorGap(result.Issues, priorGap)
	result.Coverage = coverageOf(result.Issues)

	allFiles := result.Files
	build := func(count int) (SearchContentResult, error) {
		out := result
		out.Files = allFiles[:count]
		if count == len(allFiles) {
			out.Cursor = pageCursor(page.NextCursor, out.Coverage)
			return out, nil
		}
		if count == 0 {
			return out, fmt.Errorf("%w: search output exceeds the result budget", strata.ErrInvalidInput)
		}
		lastRef := refs[count-1]
		next, err := query.ResumeAfter(lastRef.resume, lastRef.lastLine)
		if err != nil {
			return out, err
		}
		out.Cursor = pageCursor(next, out.Coverage)
		return out, nil
	}

	candidate, fits, err := fitPage(t, len(allFiles), build)
	if err != nil || fits {
		return candidate, err
	}
	return SearchContentResult{}, fmt.Errorf("%w: search output exceeds the result budget", strata.ErrInvalidInput)
}
