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
	archiveQueryBatch  = 128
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
		result.Stats = strata.QueryStats{
			ScannedFiles:    page.scannedFiles,
			MatchedFiles:    page.matchedFiles,
			ScannedBytes:    page.scannedBytes,
			ReturnedMatches: page.totalMatches,
			StopReason:      string(result.StopReason),
		}
	}()
	if c.Phase == strata.LocationLive {
		next, err := r.searchLive(ctx, req, c, page, result)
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

// searchLive enumerates live paths in machine, source and file order.
func (r *Router) searchLive(ctx context.Context, req SearchRequest, c cursor, page *pageBudget, result *SearchResult) (*cursor, error) {
	if r.deps.Nodes == nil {
		return nil, errLiveUnavailable
	}
	ctx = r.withNodeSnapshot(ctx)
	if c.File != "" && (c.FileIdentity != "" || c.Pos != (strata.ScanPosition{}) || c.Skip > 0) {
		next, err := r.resumeLiveFile(ctx, req, c, page, result)
		if next != nil || err != nil {
			return next, err
		}
		history := appendResumedFile(c.ResumedFiles, liveRotationKey(c.File, c.FileIdentity))
		c = cursor{Phase: strata.LocationLive, After: c.File, ResumedFiles: history}
	}
	if c.File == "" && c.After == "" && req.CompactPage {
		if batch, ok := r.deps.Nodes.(BatchSearcher); ok {
			return r.searchLiveBatch(ctx, batch, req, c, page, result)
		}
	}
	for {
		listing, more, err := r.liveCandidates(ctx, req.Filter, req.Scope, c.After, &result.Warnings)
		if err != nil {
			return nil, err
		}
		if len(listing.Files) > 0 && page.exhausted() {
			return &cursor{Phase: strata.LocationLive, After: c.After, ResumedFiles: c.ResumedFiles}, nil
		}
		jobs, after := r.liveScanJobs(ctx, req, c, listing.Files, &result.Warnings, page.softDeadline)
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
func (r *Router) resumeLiveFile(ctx context.Context, req SearchRequest, c cursor, page *pageBudget, result *SearchResult) (*cursor, error) {
	machine, relative, machineOK := strata.CutFileCursor(c.File)
	source, name, fileOK := strata.CutFileCursor(relative)
	if !machineOK || !fileOK || machine == "" || source == "" || name == "" || c.FileIdentity == "" ||
		(req.Filter.MachineID != "" && req.Filter.MachineID != machine) ||
		(req.Filter.SourceName != "" && req.Filter.SourceName != source) ||
		(req.Filter.Name != "" && req.Filter.Name != name) || !strings.Contains(name, req.Filter.Contains) {
		return nil, fmt.Errorf("%w: invalid live search cursor", strata.ErrInvalidInput)
	}
	if err := strata.PrincipalFrom(ctx).CheckSource(source); err != nil {
		return nil, err
	}
	// Continuation pages carry identity fields only; Scan does not re-stat size or mtime.
	file := strata.FileInfo{Location: strata.LocationLive, MachineID: machine, Source: source, Name: name}
	return r.runPage(ctx, []*scanJob{r.liveScanJob(req, file, c, page.softDeadline)}, page, result)
}

func (r *Router) searchLiveBatch(ctx context.Context, batch BatchSearcher, req SearchRequest, c cursor, page *pageBudget, result *SearchResult) (*cursor, error) {
	nodeRes, err := batch.Search(ctx, req.Filter.MachineID, strata.NodeSearchRequest{
		Source:              req.Filter.SourceName,
		Name:                req.Filter.Name,
		Contains:            req.Filter.Contains,
		TimeRange:           req.Filter.TimeRange,
		Text:                req.Text,
		Regex:               req.Regex,
		Before:              req.Before,
		After:               req.After,
		MaxMatches:          page.matches,
		MaxBytes:            r.cfg.ScanChunkBytes,
		TimeoutMS:           max(int64(1), r.chunkTimeout(page.softDeadline).Milliseconds()),
		Redact:              r.redactor(req.Raw).Rules(),
		Fields:              req.Fields,
		Cursor:              c.SearchNodeCursor,
		IncludeFingerprints: req.Scope.Includes(strata.LocationArchived) && r.ArchivesEnabled(),
		ResumeMachine:       c.AggregateMachine,
	})
	if err != nil {
		return nil, err
	}
	for _, warning := range nodeRes.Warnings {
		if !slices.Contains(result.Warnings, warning) {
			result.Warnings = append(result.Warnings, warning)
		}
	}
	page.scannedFiles += nodeRes.ScannedFiles
	page.scannedBytes += nodeRes.ScannedBytes
	r.scannedBytes.Add(nodeRes.ScannedBytes)
	if nodeRes.ScannedFiles > 0 {
		r.scannedFiles.Add(int64(nodeRes.ScannedFiles))
	}

	var matchedInfos []strata.FileInfo
	for _, item := range nodeRes.Files {
		if item.Error == "" && item.File.Fingerprint != "" {
			matchedInfos = append(matchedInfos, item.File)
		}
	}
	copies := r.archivedCopies(ctx, req.Scope, req.Filter, matchedInfos, &result.Warnings)
	for _, item := range nodeRes.Files {
		if item.Error == "" && copies[archiveIdentity(item.File)] {
			continue
		}
		file := SearchedFile{
			FileInfo:    item.File,
			Matches:     item.Hits,
			MoreMatches: item.More,
			Error:       item.Error,
		}
		if file.Matches == nil {
			file.Matches = []strata.Match{}
		}
		if len(file.Matches) > page.matches {
			file.Matches, file.MoreMatches = file.Matches[:page.matches], true
		}
		at := cursor{Phase: strata.LocationLive, File: liveKey(item.File), FileIdentity: item.FileIdentity}
		page.append(result, file, at)
		if file.MoreMatches && len(file.Matches) > 0 && page.matches <= 0 {
			next := cursor{
				Phase:        strata.LocationLive,
				File:         liveKey(item.File),
				FileIdentity: item.FileIdentity,
				Skip:         file.Matches[len(file.Matches)-1].Line,
			}
			return &next, nil
		}
		if page.exhausted() {
			break
		}
	}
	if nodeRes.Next != "" || nodeRes.NextMachine != "" {
		next := cursor{
			Phase:            strata.LocationLive,
			AggregateMachine: nodeRes.NextMachine,
			SearchNodeCursor: nodeRes.Next,
		}
		if nodeRes.TimedOut {
			result.StopReason = PageStopDeadline
		}
		return &next, nil
	}
	return nil, nil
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
func liveRotationKey(fileKey, identity string) string {
	inode, _, ok := strings.Cut(identity, "/")
	if !ok || inode == "" {
		return ""
	}
	machine, relative, _ := strata.CutFileCursor(fileKey)
	source, name, _ := strata.CutFileCursor(relative)
	directory := strata.LiveFileCursor(machine, strata.LiveFileCursor(source, path.Dir(name)))
	return strconv.FormatUint(xxhash.Sum64String(strata.LiveFileCursor(directory, inode)), 36)
}

func (r *Router) liveScanJobs(ctx context.Context, req SearchRequest, c cursor, files []strata.FileInfo, warnings *[]strata.NodeWarning, softDeadline time.Time) ([]*scanJob, cursor) {
	copies := r.archivedCopies(ctx, req.Scope, req.Filter, files, warnings)
	var jobs []*scanJob
	after := c.After
	for _, f := range files {
		key := liveKey(f)
		at := cursor{Phase: strata.LocationLive, After: after, File: key, ResumedFiles: c.ResumedFiles}
		after = key
		if copies[archiveIdentity(f)] || f.Size == 0 {
			continue
		}
		jobs = append(jobs, r.liveScanJob(req, f, at, softDeadline))
	}
	return jobs, cursor{Phase: strata.LocationLive, After: after, ResumedFiles: c.ResumedFiles}
}

func (r *Router) liveScanJob(req SearchRequest, f strata.FileInfo, at cursor, softDeadline time.Time) *scanJob {
	return &scanJob{
		file: f,
		at:   at,
		run: func(ctx context.Context, limit int, at cursor) (strata.ScanResult, error) {
			request := r.liveScan(scanLimit(req, limit, at.Skip), f, at.Pos, softDeadline)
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
	var bloomProbes []strata.BloomProbe
	if query != nil {
		bloomProbes = content.BloomByteProbes(query.Literal())
	}
	prefetchCtx, cancelPrefetch := context.WithCancel(ctx)
	defer cancelPrefetch()
	type prefetchedPage struct {
		page strata.Page
		err  error
	}
	var prefetchCh chan prefetchedPage
	startPrefetch := func(cursor string) chan prefetchedPage {
		if cursor == "" {
			return nil
		}
		ch := make(chan prefetchedPage, 1)
		go func() {
			p, e := r.archives().Query(prefetchCtx, req.Filter, strata.PageRequest{Limit: archiveQueryBatch, Cursor: cursor, BloomProbes: bloomProbes})
			ch <- prefetchedPage{page: p, err: e}
		}()
		return ch
	}
	for {
		var page strata.Page
		var err error
		if prefetchCh != nil {
			pf := <-prefetchCh
			page, err = pf.page, pf.err
			prefetchCh = nil
		} else {
			page, err = r.archives().Query(ctx, req.Filter, strata.PageRequest{Limit: archiveQueryBatch, Cursor: c.Archive, BloomProbes: bloomProbes})
		}
		if err != nil {
			return nil, err
		}
		if page.NextCursor != "" && !budget.expired() {
			prefetchCh = startPrefetch(page.NextCursor)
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
			// Level 1 Bloom pruning: skip archives guaranteed not to contain the literal (0 S3 requests).
			if key != c.File && query != nil && !content.BloomMayContainLiteral(info.Bloom, query.Literal()) {
				r.bloomSkippedFiles.Add(1)
				budget.scannedFiles++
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
					scan, err := r.scanArchived(ctx, info, at.Pos, scanLimit(req, limit, at.Skip), query, budget.softDeadline)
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

func (r *Router) liveScan(req SearchRequest, f strata.FileInfo, start strata.ScanPosition, softDeadline time.Time) strata.NodeScanRequest {
	return strata.NodeScanRequest{
		Source:     f.Source,
		Name:       f.Name,
		Text:       req.Text,
		Regex:      req.Regex,
		Before:     req.Before,
		After:      req.After,
		MaxMatches: req.MaxMatches,
		MaxBytes:   r.cfg.ScanChunkBytes,
		TimeoutMS:  max(int64(1), r.chunkTimeout(softDeadline).Milliseconds()),
		Start:      start,
		Redact:     r.redactor(req.Raw).Rules(),
		Fields:     req.Fields,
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
	softDeadline time.Time,
) (strata.ScanResult, error) {
	opts := content.ScanOptions{
		Query:         query,
		Source:        f.Source,
		Redactor:      r.redactor(req.Raw),
		Before:        req.Before,
		After:         req.After,
		MaxMatches:    req.MaxMatches,
		MaxBytes:      r.cfg.ScanChunkBytes,
		Deadline:      time.Now().Add(r.chunkTimeout(softDeadline)),
		Fields:        req.Fields,
		SkippedFrames: &r.bloomSkippedFrames,
	}
	// Prefer direct single-GET streaming for full sequential scans unless a
	// compressed multi-frame archive can benefit from Level 2 per-frame Bloom pruning.
	useFrameBloom := f.Compressed && query != nil && len(query.Literal()) >= 4 && req.Before == 0 && req.After == 0
	if start.Offset == 0 && !useFrameBloom && (r.cache == nil || f.ObjectSize > cacheBlockBytes) {
		if opener, ok := r.deps.Objects.(ObjectStreamOpener); ok {
			rc, err := opener.Open(ctx, f.ObjectKey)
			if err != nil {
				return strata.ScanResult{}, err
			}
			return content.ScanStream(ctx, rc, f.Compressed, opts)
		}
	}
	reader, err := r.openArchived(ctx, f)
	if err != nil {
		return strata.ScanResult{}, err
	}
	return reader.ScanFrom(ctx, start, opts)
}
