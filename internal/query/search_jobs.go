package query

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"github.com/kochabx/strata/internal/strata"
)

// scanJob is one file of a search page. at is the cursor that starts this
// file's slice: its Pos is where the slice began.
type scanJob struct {
	file    strata.FileInfo
	at      cursor
	run     func(context.Context, int, cursor) (strata.ScanResult, error)
	scan    strata.ScanResult
	err     error
	counted bool
}

// scanJob records actual reads, including speculative work discarded by the page.
func (r *Router) scanJob(ctx context.Context, job *scanJob, limit int, at cursor) (strata.ScanResult, error) {
	scan, err := job.run(ctx, limit, at)
	if scan.Scanned > 0 {
		r.scannedBytes.Add(scan.Scanned)
		if !job.counted {
			r.scannedFiles.Add(1)
			job.counted = true
		}
	}
	return scan, err
}

// runPage scans jobs and appends their results in file order. It stops at
// the first file left unfinished, or where the page's matches run out, and
// returns the cursor that resumes there, or nil when every file finished.
func (r *Router) runPage(ctx context.Context, jobs []*scanJob, page *pageBudget, result *SearchResult) (*cursor, error) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	done := make([]chan struct{}, len(jobs))
	next := 0
	maxMatches := page.matches
	for i, job := range jobs {
		if (!page.summaryOnly && page.matches <= 0) || (i > 0 && page.exhausted()) {
			return &job.at, nil
		}
		parallel := page.parallelism(r.cfg.SearchConcurrency)
		if i == 0 && (job.at.Pos.Offset > 0 || job.at.Skip > 0 || (!page.summaryOnly && page.matches <= 10)) {
			parallel = 1
		}
		for next < len(jobs) && next < i+parallel {
			pending := jobs[next]
			ready := make(chan struct{})
			done[next] = ready
			limit := min(maxMatches, page.matches)
			wg.Go(func() {
				defer close(ready)
				pending.scan, pending.err = r.scanJob(ctx, pending, limit, pending.at)
			})
			next++
		}
		select {
		case <-done[i]:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		at, scan, scanErr := job.at, job.scan, job.err
		page.scannedFiles++
		page.scannedBytes += scan.Scanned
		if at.FileIdentity == "" && len(at.ResumedFiles) > 0 &&
			slices.Contains(at.ResumedFiles, localRotationKey(at.File, scan.FileIdentity)) {
			continue
		}
		for {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			at.FileIdentity = cmp.Or(at.FileIdentity, scan.FileIdentity)
			if !page.summaryOnly && scanErr == nil && scan.Summary != nil && scan.Summary.Count > page.matches {
				// A prefetched slice used the budget available when it started.
				// Repeat it with the exact remaining limit to locate the next match.
				scan, scanErr = r.scanJob(ctx, job, page.matches, at)
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
			}
			file := searched(job.file, scan, scanErr)
			if !page.summaryOnly && len(file.Matches) > page.matches {
				file.Matches, file.MoreMatches = file.Matches[:page.matches], true
				page.append(result, file, at)
				at.Skip = max(at.Skip, file.Matches[len(file.Matches)-1].Line)
				return &at, nil
			}
			page.append(result, file, at)
			if scanErr != nil || scan.Next == nil {
				break
			}
			resume := at
			resume.Pos = *scan.Next
			if !page.compact || page.exhausted() || resume.Pos == at.Pos {
				if !page.exhausted() {
					result.StopReason = PageStopChunk
				}
				return &resume, nil
			}
			at = resume
			scan, scanErr = r.scanJob(ctx, job, page.matches, at)
			page.scannedBytes += scan.Scanned
		}
		if page.exhausted() && i+1 < len(jobs) {
			return &jobs[i+1].at, nil
		}
	}
	return nil, nil
}
