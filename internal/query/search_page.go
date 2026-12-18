package query

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// searchPage scans live files, then archives, and returns where to resume.
func (r *Router) searchPage(ctx context.Context, req SearchRequest, query *content.Query, c cursor, result *SearchResult) (*cursor, error) {
	page := &pageBudget{files: pageFiles, matches: req.MaxMatches}
	if c.Phase == strata.LocationLocal {
		next, err := r.searchLocal(ctx, req, c, page, result)
		if err != nil || next != nil || !req.Scope.Includes(strata.LocationArchived) {
			return next, err
		}
		c = cursor{Phase: strata.LocationArchived}
		if page.files == 0 || page.matches == 0 {
			return &c, nil
		}
	}
	if !req.Scope.Includes(strata.LocationArchived) {
		return nil, nil
	}
	return r.searchArchived(ctx, req, query, c, page, result)
}

// pageBudget is what is left of one search page: files to queue and
// matches to return.
type pageBudget struct {
	files   int
	matches int
}

// skipped drops matches a partly returned page already delivered.
func skipped(scan strata.ScanResult, err error, skip int64) (strata.ScanResult, error) {
	if skip > 0 {
		scan.Hits = slices.DeleteFunc(scan.Hits, func(m strata.Match) bool { return m.Line <= skip })
	}
	return scan, err
}

// searchLocal scans up to limit live files after c. It returns how many it
// scanned and the cursor to stop at, or nil when no live files are left. The
// file list is read again on every page, within the cursor's frozen window.
func (r *Router) searchLocal(ctx context.Context, req SearchRequest, c cursor, page *pageBudget, result *SearchResult) (*cursor, error) {
	if r.deps.Nodes == nil {
		return nil, fmt.Errorf("%w: local files are not available in this mode", strata.ErrInvalidInput)
	}
	if nodes, ok := r.deps.Nodes.(interface {
		WithNodeSnapshot(context.Context) context.Context
	}); ok {
		ctx = nodes.WithNodeSnapshot(ctx)
	}
	listing, err := r.localFiles(ctx, req.Filter, req.Scope, c.After, c.Snapshot, 0)
	if err != nil {
		return nil, err
	}
	result.Warnings = listing.Warnings
	rest := listing.Files[skipLocal(listing.Files, c):]
	if c.FileSnapshot != "" && !slices.ContainsFunc(rest, func(f strata.FileInfo) bool {
		return localKey(f) == c.File && listing.SnapshotOf(f) == c.FileSnapshot
	}) {
		return nil, strata.ErrFileSnapshotExpired
	}
	var jobs []*scanJob
	next := 0
	var copies map[strata.ArchiveIdentity]bool
	for ; next < len(rest) && len(jobs) < page.files; next++ {
		if next%64 == 0 {
			copies = r.archivedCopies(ctx, req.Scope, req.Filter, rest[next:min(next+64, len(rest))], &result.Warnings)
		}
		f := rest[next]
		key := localKey(f)
		if copies[archiveIdentity(f)] {
			c.After, c.Snapshot = key, listing.SnapshotOf(f)
			continue
		}
		at := cursor{Phase: strata.LocationLocal, After: c.After, Snapshot: c.Snapshot, File: key, FileSnapshot: listing.SnapshotOf(f)}
		if key == c.File {
			at.Pos, at.Skip = c.Pos, c.Skip
		}
		jobs = append(jobs, &scanJob{
			file: f,
			at:   at,
			run: func(ctx context.Context, limit int) (strata.ScanResult, error) {
				scan, err := r.deps.Nodes.Scan(ctx, f.MachineID, r.localScan(scanLimit(req, limit, at.Skip), f, at.Pos))
				return skipped(scan, err, at.Skip)
			},
		})
		c.After, c.Snapshot = key, listing.SnapshotOf(f)
	}
	page.files -= len(jobs)
	resume, err := r.runPage(ctx, jobs, page, result)
	if err != nil || resume != nil {
		return resume, err
	}
	if next < len(rest) {
		return &cursor{Phase: strata.LocationLocal, After: c.After, Snapshot: c.Snapshot}, nil
	}
	return nil, nil
}

// searchArchived scans up to limit archives from c and returns the cursor to
// continue from, or "" when none are left.
func (r *Router) searchArchived(
	ctx context.Context,
	req SearchRequest,
	query *content.Query,
	c cursor,
	budget *pageBudget,
	result *SearchResult,
) (*cursor, error) {
	page, err := r.archives().Query(ctx, req.Filter, strata.PageRequest{Limit: budget.files, Cursor: c.Archive})
	if err != nil {
		return nil, err
	}
	jobs := make([]*scanJob, len(page.Files))
	after := c.Archive
	for i, f := range page.Files {
		info := FileInfoOf(f)
		key := strconv.FormatInt(f.ID, 10)
		at := cursor{Phase: strata.LocationArchived, Archive: after, File: key}
		if key == c.File {
			at.Pos, at.Skip = c.Pos, c.Skip
		}
		jobs[i] = &scanJob{
			file: info,
			at:   at,
			run: func(ctx context.Context, limit int) (strata.ScanResult, error) {
				scan, err := r.scanArchived(ctx, info, at.Pos, scanLimit(req, limit, at.Skip), query)
				return skipped(scan, err, at.Skip)
			},
		}
		after = strata.EncodeCursor(f)
	}
	budget.files -= len(jobs)
	resume, err := r.runPage(ctx, jobs, budget, result)
	if err != nil || resume != nil || page.NextCursor == "" {
		return resume, err
	}
	return &cursor{Phase: strata.LocationArchived, Archive: page.NextCursor}, nil
}

// scanJob is one file of a search page. at is the cursor that starts this
// file's slice: its Pos is where the slice began.
type scanJob struct {
	file strata.FileInfo
	at   cursor
	run  func(context.Context, int) (strata.ScanResult, error)
	scan strata.ScanResult
	err  error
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
		if page.matches == 0 {
			return &job.at, nil
		}
		parallel := min(r.cfg.SearchConcurrency, page.matches)
		if i == 0 {
			parallel = 1
		}
		for next < len(jobs) && next < i+parallel {
			pending := jobs[next]
			ready := make(chan struct{})
			done[next] = ready
			// Keep one extra hit to distinguish an unfinished file from
			// one that fits the remaining page exactly.
			limit := min(maxMatches, page.matches+1)
			wg.Go(func() {
				defer close(ready)
				pending.scan, pending.err = pending.run(ctx, limit)
			})
			next++
		}
		select {
		case <-done[i]:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if job.err != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		file := searched(job.file, job.scan, job.err)
		file.Resume = job.at.encode()
		if len(file.Matches) > page.matches {
			// Rescan this slice next time, skipping the lines returned here.
			file.Matches, file.MoreMatches = file.Matches[:page.matches], true
			page.matches = 0
			result.Files = append(result.Files, file)
			at := job.at
			at.Skip = max(at.Skip, file.Matches[len(file.Matches)-1].Line)
			return &at, nil
		}
		page.matches -= len(file.Matches)
		result.Files = append(result.Files, file)
		if job.err == nil && job.scan.Next != nil {
			at := job.at
			at.Pos = *job.scan.Next
			return &at, nil
		}
	}
	return nil, nil
}

// A partially returned slice must replay its original match limit before
// filtering previously emitted lines. Fresh slices use the remaining budget.
func scanLimit(req SearchRequest, limit int, skip int64) SearchRequest {
	if skip == 0 {
		req.MaxMatches = limit
	}
	return req
}

func searched(f strata.FileInfo, scan strata.ScanResult, err error) SearchedFile {
	file := SearchedFile{FileInfo: f, Matches: scan.Hits, MoreMatches: scan.More}
	if file.Matches == nil {
		file.Matches = []strata.Match{}
	}
	if err != nil {
		file.Error = describe(err)
	}
	return file
}

func describe(err error) string {
	if errors.Is(err, strata.ErrObjectArchived) {
		return "archive is in cold storage; thaw it with strata storage thaw before searching"
	}
	return err.Error()
}

func (r *Router) localScan(req SearchRequest, f strata.FileInfo, start strata.ScanPosition) strata.LocalScanRequest {
	return strata.LocalScanRequest{
		Source:     f.Source,
		Name:       f.Name,
		Text:       req.Text,
		Regex:      req.Regex,
		Before:     req.Before,
		After:      req.After,
		MaxMatches: req.MaxMatches,
		MaxBytes:   r.cfg.ScanChunkBytes,
		TimeoutMS:  r.cfg.ScanChunkTimeout.Milliseconds(),
		Start:      start,
		Redact:     r.redactor(req.Raw).Rules(),
	}
}

// openArchived opens a committed object for random access; seekable and
// plain objects go through the frame cache, stream zstd bypasses it.
func (r *Router) scanArchived(
	ctx context.Context,
	f strata.FileInfo,
	start strata.ScanPosition,
	req SearchRequest,
	query *content.Query,
) (strata.ScanResult, error) {
	reader, err := r.openArchived(ctx, f)
	if err != nil {
		return strata.ScanResult{}, err
	}
	return reader.ScanFrom(ctx, start, content.ScanOptions{
		Query:      query,
		Source:     f.Source,
		Redactor:   r.redactor(req.Raw),
		Before:     req.Before,
		After:      req.After,
		MaxMatches: req.MaxMatches,
		MaxBytes:   r.cfg.ScanChunkBytes,
		Deadline:   time.Now().Add(r.cfg.ScanChunkTimeout),
	})
}
