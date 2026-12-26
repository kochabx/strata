package query

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

const (
	archiveQueryBatch  = 64
	softDeadlineMargin = 5 * time.Second
	minChunkTimeout    = 100 * time.Millisecond
)

func softDeadlineOf(ctx context.Context) time.Time {
	if dl, ok := ctx.Deadline(); ok {
		margin := min(softDeadlineMargin, time.Until(dl)/5)
		return dl.Add(-max(0, margin))
	}
	return time.Time{}
}

func (r *Router) chunkTimeout(softDeadline time.Time) time.Duration {
	timeout := r.cfg.ScanChunkTimeout
	if !softDeadline.IsZero() {
		remaining := time.Until(softDeadline)
		floor := min(minChunkTimeout, timeout)
		timeout = min(timeout, max(remaining, floor))
	}
	return max(timeout, time.Millisecond)
}

// searchPage scans live files, then archives, and returns where to resume.
func (r *Router) searchPage(ctx context.Context, req SearchRequest, query *content.Query, c cursor, result *SearchResult, stamp func(cursor) string) (*cursor, error) {
	softDeadline := softDeadlineOf(ctx)
	page := &pageBudget{
		matches:      req.MaxMatches,
		compact:      req.CompactPage,
		summaryOnly:  req.SummaryOnly,
		stamp:        stamp,
		bytesLeft:    req.MaxBytes,
		byteBudgeted: req.MaxBytes > 0,
		softDeadline: softDeadline,
		onProgress:   req.OnProgress,
	}
	defer func() {
		switch {
		case result.StopReason != "":
		case !page.summaryOnly && page.matches <= 0:
			result.StopReason = PageStopMatches
		case page.byteBudgeted && page.bytesLeft <= 0:
			result.StopReason = PageStopBytes
		case page.expired():
			result.StopReason = PageStopDeadline
		default:
			result.StopReason = PageStopComplete
		}
		result.Stats = strata.QueryStats{
			ScannedFiles:    page.scannedFiles,
			MatchedFiles:    page.matchedFiles,
			ScannedBytes:    page.scannedBytes,
			ReturnedMatches: page.totalMatches,
			StopReason:      string(result.StopReason),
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

// searchLocal enumerates live paths in machine, source and file order.
func (r *Router) searchLocal(ctx context.Context, req SearchRequest, c cursor, page *pageBudget, result *SearchResult) (*cursor, error) {
	if r.deps.Nodes == nil {
		return nil, errLocalUnavailable
	}
	ctx = r.withNodeSnapshot(ctx)
	if c.File != "" && (c.FileIdentity != "" || c.Pos != (strata.ScanPosition{}) || c.Skip > 0) {
		next, err := r.resumeLocalFile(ctx, req, c, page, result)
		if next != nil || err != nil {
			return next, err
		}
		history := appendResumedFile(c.ResumedFiles, localRotationKey(c.File, c.FileIdentity))
		c = cursor{Phase: strata.LocationLocal, After: c.File, ResumedFiles: history}
	}
	for {
		listing, more, err := r.localCandidates(ctx, req.Filter, req.Scope, c.After, &result.Warnings)
		if err != nil {
			return nil, err
		}
		if len(listing.Files) > 0 && page.exhausted() {
			return &cursor{Phase: strata.LocationLocal, After: c.After, ResumedFiles: c.ResumedFiles}, nil
		}
		jobs, after := r.localScanJobs(ctx, req, c, listing.Files, &result.Warnings, page.softDeadline)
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

// Resolve the path separately so directory churn and the candidate batch limit
// cannot displace the unfinished file. The scan verifies the opened identity.
func (r *Router) resumeLocalFile(ctx context.Context, req SearchRequest, c cursor, page *pageBudget, result *SearchResult) (*cursor, error) {
	machine, relative, machineOK := strata.CutFileCursor(c.File)
	source, name, fileOK := strata.CutFileCursor(relative)
	if !machineOK || !fileOK || machine == "" || source == "" || name == "" || c.FileIdentity == "" ||
		(req.Filter.MachineID != "" && req.Filter.MachineID != machine) ||
		(req.Filter.SourceName != "" && req.Filter.SourceName != source) ||
		(req.Filter.Name != "" && req.Filter.Name != name) || !strings.Contains(name, req.Filter.Contains) {
		return nil, fmt.Errorf("%w: invalid local search cursor", strata.ErrInvalidInput)
	}
	if err := strata.PrincipalFrom(ctx).CheckSource(source); err != nil {
		return nil, err
	}
	// Continuation pages carry identity fields only; Scan does not re-stat size or mtime.
	file := strata.FileInfo{Location: strata.LocationLocal, MachineID: machine, Source: source, Name: name}
	return r.runPage(ctx, []*scanJob{r.localScanJob(req, file, c, page.softDeadline)}, page, result)
}

const maxResumedFiles = 16

func appendResumedFile(history []string, key string) []string {
	if key == "" || slices.Contains(history, key) {
		return history
	}
	if len(history) >= maxResumedFiles {
		history = history[len(history)-maxResumedFiles+1:]
	}
	return append(slices.Clone(history), key)
}

// Use the opened inode identity without the size-dependent prefix checkpoint.
// Include the directory so aliases in other sources or directories stay visible.
func localRotationKey(fileKey, identity string) string {
	inode, _, ok := strings.Cut(identity, "/")
	if !ok || inode == "" {
		return ""
	}
	machine, relative, _ := strata.CutFileCursor(fileKey)
	source, name, _ := strata.CutFileCursor(relative)
	directory := strata.LocalFileCursor(machine, strata.LocalFileCursor(source, path.Dir(name)))
	return strconv.FormatUint(xxhash.Sum64String(strata.LocalFileCursor(directory, inode)), 36)
}

func (r *Router) localScanJobs(ctx context.Context, req SearchRequest, c cursor, files []strata.FileInfo, warnings *[]strata.NodeWarning, softDeadline time.Time) ([]*scanJob, cursor) {
	copies := r.archivedCopies(ctx, req.Scope, req.Filter, files, warnings)
	var jobs []*scanJob
	after := c.After
	for _, f := range files {
		key := localKey(f)
		at := cursor{Phase: strata.LocationLocal, After: after, File: key, ResumedFiles: c.ResumedFiles}
		after = key
		if copies[archiveIdentity(f)] || f.Size == 0 {
			continue
		}
		jobs = append(jobs, r.localScanJob(req, f, at, softDeadline))
	}
	return jobs, cursor{Phase: strata.LocationLocal, After: after, ResumedFiles: c.ResumedFiles}
}

func (r *Router) localScanJob(req SearchRequest, f strata.FileInfo, at cursor, softDeadline time.Time) *scanJob {
	return &scanJob{
		file: f,
		at:   at,
		run: func(ctx context.Context, limit int, at cursor) (strata.ScanResult, error) {
			request := r.localScan(scanLimit(req, limit, at.Skip), f, at.Pos, at.Skip, softDeadline)
			request.FileIdentity = at.FileIdentity
			scan, err := r.deps.Nodes.Scan(ctx, f.MachineID, request)
			if err == nil && at.FileIdentity != "" && scan.FileIdentity != at.FileIdentity {
				return strata.ScanResult{}, strata.ErrOnlineFileChanged
			}
			return skipped(scan, err, at.Skip)
		},
	}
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
					scan, err := r.scanArchived(ctx, info, at.Pos, scanLimit(req, limit, at.Skip), query, at.Skip, budget.softDeadline)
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

func (r *Router) localScan(req SearchRequest, f strata.FileInfo, start strata.ScanPosition, skip int64, softDeadline time.Time) strata.LocalScanRequest {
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
		TimeoutMS:       max(int64(1), r.chunkTimeout(softDeadline).Milliseconds()),
		Start:           start,
		Redact:          r.redactor(req.Raw).Rules(),
		Fields:          req.Fields,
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
	softDeadline time.Time,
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
		Deadline:        time.Now().Add(r.chunkTimeout(softDeadline)),
		Fields:          req.Fields,
	})
}

func summarySkip(req SearchRequest, skip int64) int64 {
	if req.SummaryOnly {
		return skip
	}
	return 0
}
