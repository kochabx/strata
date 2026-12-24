package query

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

const (
	archiveQueryBatch  = 64
	softDeadlineMargin = 5 * time.Second
)

// searchPage scans live files, then archives, and returns where to resume.
func (r *Router) searchPage(ctx context.Context, req SearchRequest, query *content.Query, c cursor, result *SearchResult, stamp func(cursor) string) (*cursor, error) {
	var softDeadline time.Time
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) > softDeadlineMargin {
		softDeadline = dl.Add(-softDeadlineMargin)
	}
	page := &pageBudget{
		matches:      req.MaxMatches,
		compact:      req.CompactPage,
		stamp:        stamp,
		bytesLeft:    req.MaxBytes,
		byteBudgeted: req.MaxBytes > 0,
		softDeadline: softDeadline,
		onProgress:   req.OnProgress,
	}
	defer func() {
		switch {
		case result.StopReason != "":
		case page.matches <= 0:
			result.StopReason = PageStopMatches
		case page.byteBudgeted && page.bytesLeft <= 0:
			result.StopReason = PageStopBytes
		case page.expired():
			result.StopReason = PageStopDeadline
		default:
			result.StopReason = PageStopComplete
		}
	}()
	if c.Phase == strata.LocationLocal {
		next, err := r.searchLocal(ctx, req, c, page, result)
		if err != nil || next != nil || !req.Scope.Includes(strata.LocationArchived) {
			return next, err
		}
		c = cursor{Phase: strata.LocationArchived}
		if page.exhausted() {
			return &c, nil
		}
	}
	if !req.Scope.Includes(strata.LocationArchived) {
		return nil, nil
	}
	return r.searchArchived(ctx, req, query, c, page, result)
}

// skipped drops matches a partly returned page already delivered.
func skipped(scan strata.ScanResult, err error, skip int64) (strata.ScanResult, error) {
	if skip > 0 {
		scan.Hits = slices.DeleteFunc(scan.Hits, func(m strata.Match) bool { return m.Line <= skip })
	}
	return scan, err
}

// searchLocal scans stable candidate batches in machine, source and file order.
func (r *Router) searchLocal(ctx context.Context, req SearchRequest, c cursor, page *pageBudget, result *SearchResult) (*cursor, error) {
	if r.deps.Nodes == nil {
		return nil, errLocalUnavailable
	}
	ctx = r.withNodeSnapshot(ctx)
	for {
		listing, more, err := r.localCandidates(ctx, req.Filter, req.Scope, c, &result.Warnings)
		if err != nil {
			return nil, err
		}
		files := listing.Files
		if c.FileSnapshot != "" && !slices.ContainsFunc(files, func(f strata.FileInfo) bool {
			return localKey(f) == c.File && listing.SnapshotOf(f) == c.FileSnapshot
		}) {
			return nil, strata.ErrFileSnapshotExpired
		}
		jobs, after := r.localScanJobs(ctx, req, c, files, listing, &result.Warnings)
		if len(jobs) > 0 {
			resume, err := r.runPage(ctx, jobs, page, result)
			if err != nil || resume != nil {
				return resume, err
			}
		}
		if !more {
			return nil, nil
		}
		c = after
		if page.exhausted() {
			return &c, nil
		}
	}
}

func (r *Router) localScanJobs(ctx context.Context, req SearchRequest, c cursor, files []strata.FileInfo, listing strata.NodeFileListing, warnings *[]strata.NodeWarning) ([]*scanJob, cursor) {
	copies := r.archivedCopies(ctx, req.Scope, req.Filter, files, warnings)
	var jobs []*scanJob
	for _, f := range files {
		key, snapshot := localKey(f), listing.SnapshotOf(f)
		at := cursor{Phase: strata.LocationLocal, After: c.After, Snapshot: c.Snapshot, File: key, FileSnapshot: snapshot}
		if key == c.File {
			at.Pos, at.Skip = c.Pos, c.Skip
		}
		c.After, c.Snapshot = key, snapshot
		if copies[archiveIdentity(f)] || (f.Size == 0 && key != c.File) {
			continue
		}
		jobs = append(jobs, &scanJob{
			file: f,
			at:   at,
			run: func(ctx context.Context, limit int, at cursor) (strata.ScanResult, error) {
				scan, err := r.deps.Nodes.Scan(ctx, f.MachineID, r.localScan(scanLimit(req, limit, at.Skip), f, at.Pos, at.Skip))
				return skipped(scan, err, at.Skip)
			},
		})
	}
	return jobs, cursor{Phase: strata.LocationLocal, After: c.After, Snapshot: c.Snapshot}
}

// searchArchived scans archives from c in batches until none are left or
// budget is exhausted.
func (r *Router) searchArchived(
	ctx context.Context,
	req SearchRequest,
	query *content.Query,
	c cursor,
	budget *pageBudget,
	result *SearchResult,
) (*cursor, error) {
	for {
		page, err := r.archives().Query(ctx, req.Filter, strata.PageRequest{Limit: archiveQueryBatch, Cursor: c.Archive})
		if err != nil {
			return nil, err
		}
		jobs := make([]*scanJob, 0, len(page.Files))
		after := c.Archive
		for _, f := range page.Files {
			info := FileInfoOf(f)
			key := strconv.FormatInt(f.ID, 10)
			if info.Size == 0 && info.ObjectSize == 0 && key != c.File {
				after = strata.EncodeCursor(f)
				continue
			}
			at := cursor{Phase: strata.LocationArchived, Archive: after, File: key}
			if key == c.File {
				at.Pos, at.Skip = c.Pos, c.Skip
			}
			jobs = append(jobs, &scanJob{
				file: info,
				at:   at,
				run: func(ctx context.Context, limit int, at cursor) (strata.ScanResult, error) {
					scan, err := r.scanArchived(ctx, info, at.Pos, scanLimit(req, limit, at.Skip), query, at.Skip)
					return skipped(scan, err, at.Skip)
				},
			})
			after = strata.EncodeCursor(f)
		}
		if len(jobs) > 0 {
			resume, err := r.runPage(ctx, jobs, budget, result)
			if err != nil || resume != nil {
				return resume, err
			}
		}
		if page.NextCursor == "" {
			return nil, nil
		}
		c = cursor{Phase: strata.LocationArchived, Archive: page.NextCursor}
		if budget.exhausted() {
			return &c, nil
		}
	}
}

// A partially returned slice must replay its original match limit before
// filtering previously emitted lines. Fresh slices use the remaining budget.
func scanLimit(req SearchRequest, limit int, skip int64) SearchRequest {
	if skip == 0 || req.SummaryOnly {
		req.MaxMatches = limit
	}
	return req
}

func searched(f strata.FileInfo, scan strata.ScanResult, err error) SearchedFile {
	file := SearchedFile{FileInfo: f, Matches: scan.Hits, Summary: scan.Summary, MoreMatches: scan.More}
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

func (r *Router) localScan(req SearchRequest, f strata.FileInfo, start strata.ScanPosition, skip int64) strata.LocalScanRequest {
	return strata.LocalScanRequest{
		Source:          f.Source,
		SummaryOnly:     req.SummaryOnly,
		SkipThroughLine: summarySkip(req, skip),
		Name:            f.Name,
		Text:            req.Text,
		Regex:           req.Regex,
		Before:          req.Before,
		After:           req.After,
		MaxMatches:      req.MaxMatches,
		MaxBytes:        r.cfg.ScanChunkBytes,
		TimeoutMS:       r.cfg.ScanChunkTimeout.Milliseconds(),
		Start:           start,
		Redact:          r.redactor(req.Raw).Rules(),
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
	skip int64,
) (strata.ScanResult, error) {
	reader, err := r.openArchived(ctx, f)
	if err != nil {
		return strata.ScanResult{}, err
	}
	return reader.ScanFrom(ctx, start, content.ScanOptions{
		Query:           query,
		SummaryOnly:     req.SummaryOnly,
		SkipThroughLine: summarySkip(req, skip),
		Source:          f.Source,
		Redactor:        r.redactor(req.Raw),
		Before:          req.Before,
		After:           req.After,
		MaxMatches:      req.MaxMatches,
		MaxBytes:        r.cfg.ScanChunkBytes,
		Deadline:        time.Now().Add(r.cfg.ScanChunkTimeout),
	})
}

func summarySkip(req SearchRequest, skip int64) int64 {
	if req.SummaryOnly {
		return skip
	}
	return 0
}
