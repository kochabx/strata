package query

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// AggregateRequest configures a distributed Map-Reduce aggregation over
// matching live and archived files.
type AggregateRequest struct {
	Scope      strata.Scope
	Filter     strata.Filter
	Text       string
	Regex      string
	Spec       strata.AggregateSpec
	Cursor     string
	Raw        bool
	OnProgress func(scannedFiles, matches int)
}

// AggregateResult holds Top-N grouped counts, execution stats, and warnings.
type AggregateResult struct {
	Window          SearchWindow             `json:"window"`
	Keys            []string                 `json:"keys"`
	Buckets         []strata.AggregateBucket `json:"buckets"`
	TotalMatched    int64                    `json:"total_matched"`
	OtherCount      int64                    `json:"other_count"`
	GroupsTruncated bool                     `json:"groups_truncated"`
	Stats           strata.QueryStats        `json:"stats"`
	NextCursor      string                   `json:"next_cursor,omitzero"`
	Warnings        []strata.NodeWarning     `json:"warnings,omitzero"`
}

// Aggregate executes a Map-Reduce aggregation: 1 RPC per agent for live files,
// concurrent archive scans for committed objects (deduped by fingerprint), and
// a global Top-N Reduce on the router.
func (r *Router) Aggregate(ctx context.Context, req AggregateRequest) (AggregateResult, error) {
	if err := strata.PrincipalFrom(ctx).CheckSource(req.Filter.SourceName); err != nil {
		return AggregateResult{}, err
	}
	scope, scopeErr := r.scope(req.Scope)
	if scopeErr != nil {
		return AggregateResult{}, scopeErr
	}
	req.Scope = scope

	var q *content.Query
	if req.Text != "" || req.Regex != "" {
		var err error
		q, err = content.Matcher{Text: req.Text, Regex: req.Regex}.Compile()
		if err != nil {
			return AggregateResult{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
		}
	}
	if r.cfg.Mode != strata.ModeOnline && !req.Filter.HasCriteria() {
		return AggregateResult{}, fmt.Errorf("%w: at least one file filter is required", strata.ErrInvalidInput)
	}
	if err := req.Filter.Validate(); err != nil {
		return AggregateResult{}, err
	}
	if strings.TrimSpace(req.Spec.TimeBucket) != "" && strings.TrimSpace(req.Spec.TimeField) == "" && req.Filter.SourceName != "" {
		if tc := r.cfg.SourceTime[req.Filter.SourceName]; tc.Field != "" {
			req.Spec.TimeField = tc.Field
		}
	}
	var extractor *content.Extractor
	var aggKeys []string
	if strings.TrimSpace(req.Spec.TimeBucket) != "" && strings.TrimSpace(req.Spec.TimeField) == "" && len(r.cfg.SourceTime) == 0 {
		directNodes, isDirect := r.deps.Nodes.(*DirectNodes)
		hasDirectSourceTime := false
		if isDirect {
			if stp, ok := directNodes.reader.store.(sourceTimeProvider); ok && len(stp.SourceTimes()) > 0 {
				hasDirectSourceTime = true
			}
		}
		if r.deps.Nodes == nil || (isDirect && !hasDirectSourceTime) || req.Scope.Includes(strata.LocationArchived) {
			return AggregateResult{}, fmt.Errorf("%w: time_bucket requires time_field (specify time_field or configure time.field on the source)", strata.ErrInvalidInput)
		}
		var err error
		aggKeys, err = content.AggregateKeys(req.Spec)
		if err != nil {
			return AggregateResult{}, err
		}
	} else {
		var err error
		extractor, err = content.CompileExtractorWithSources(req.Spec, r.cfg.SourceTime)
		if err != nil {
			return AggregateResult{}, err
		}
		aggKeys = extractor.Keys()
	}
	req.Spec.MaxGroups = cmp.Or(req.Spec.MaxGroups, strata.DefaultMaxGroups)
	if req.Spec.MaxGroups < 1 || req.Spec.MaxGroups > strata.MaxGroupsLimit {
		return AggregateResult{}, fmt.Errorf("%w: max_groups must be between 1 and %d", strata.ErrInvalidInput, strata.MaxGroupsLimit)
	}
	req.Spec.TopN = cmp.Or(req.Spec.TopN, strata.DefaultTopN)
	if req.Spec.TopN < 1 || req.Spec.TopN > strata.MaxTopNLimit {
		return AggregateResult{}, fmt.Errorf("%w: top_n must be between 1 and %d", strata.ErrInvalidInput, strata.MaxTopNLimit)
	}

	c, err := decodeCursor(req.Cursor)
	if err != nil {
		return AggregateResult{}, err
	}
	hash := aggregateHash(req)
	if req.Cursor != "" {
		if c.Query != hash {
			return AggregateResult{}, fmt.Errorf("%w: cursor belongs to a different aggregation; pass the same arguments or restart", strata.ErrInvalidInput)
		}
		req.Filter.TimeRange = strata.TimeRange{Start: c.Start, End: c.End}
	}
	if req.Scope.Includes(strata.LocationArchived) && req.Filter.TimeRange.Start == 0 && req.Filter.Pattern == "" {
		return AggregateResult{}, fmt.Errorf("%w: aggregating archives needs a time window start (start/range) or a filename pattern; use scope live for live files only", strata.ErrInvalidInput)
	}
	if c.Phase != "" && !req.Scope.Includes(c.Phase) {
		return AggregateResult{}, fmt.Errorf("%w: cursor belongs to a different scope", strata.ErrInvalidInput)
	}
	if c.Phase == "" {
		c.Phase = r.startPhase(req.Scope, req.Filter)
	}

	softDeadline := softDeadlineOf(ctx)

	agg := content.NewAggregator(aggKeys, req.Spec.MaxGroups, req.Spec.IncludeSample)
	var stats strata.QueryStats
	var warnings []strata.NodeWarning
	var seenFingerprints map[strata.ArchiveIdentity]struct{}
	stopReason := PageStopComplete

	var nextCursor *cursor
	if c.Phase == strata.LocationLive {
		if r.deps.Nodes == nil {
			return AggregateResult{}, errLiveUnavailable
		}
		nodeCtx := r.withNodeSnapshot(ctx)
		var agentCursor string
		if c.File != "" || c.After != "" || len(c.ResumedFiles) > 0 {
			at := cursor{Phase: strata.LocationLive, File: c.File, After: c.After, Pos: c.Pos,
				FileIdentity: c.FileIdentity, ResumedFiles: c.ResumedFiles}
			agentCursor = at.encode()
		}
		nodeRes, err := r.deps.Nodes.Aggregate(nodeCtx, req.Filter.MachineID, strata.NodeAggregateRequest{
			Source:              req.Filter.SourceName,
			Name:                req.Filter.Name,
			Contains:            req.Filter.Contains,
			TimeRange:           req.Filter.TimeRange,
			Text:                req.Text,
			Regex:               req.Regex,
			Redact:              r.redactor(req.Raw).Rules(),
			Spec:                req.Spec,
			IncludeFingerprints: req.Scope.Includes(strata.LocationArchived) && r.ArchivesEnabled(),
			MaxBytes:            r.cfg.ScanChunkBytes,
			TimeoutMS:           max(int64(1), r.chunkTimeout(softDeadline).Milliseconds()),
			After:               agentCursor,
			ResumeMachine:       c.AggregateMachine,
		})
		if err != nil {
			return AggregateResult{}, err
		}
		warnings = append(warnings, nodeRes.Warnings...)
		stats.ScannedFiles += nodeRes.ScannedFiles
		stats.MatchedFiles += nodeRes.MatchedFiles
		stats.ScannedBytes += nodeRes.ScannedBytes
		r.scannedBytes.Add(nodeRes.ScannedBytes)
		if nodeRes.ScannedFiles > 0 {
			r.scannedFiles.Add(int64(nodeRes.ScannedFiles))
		}
		seenFingerprints = make(map[strata.ArchiveIdentity]struct{}, len(nodeRes.Fingerprints))
		for _, fp := range nodeRes.Fingerprints {
			seenFingerprints[fp] = struct{}{}
		}
		agg.Merge(nodeRes.Aggregate)
		if req.OnProgress != nil {
			req.OnProgress(stats.ScannedFiles, int(agg.TotalMatched()))
		}
		switch {
		case nodeRes.Next != "" || nodeRes.NextMachine != "":
			at, err := decodeCursor(nodeRes.Next)
			if err != nil {
				return AggregateResult{}, fmt.Errorf("invalid aggregation continuation from agent %q: %w", nodeRes.NextMachine, err)
			}
			at.Phase, at.AggregateMachine = strata.LocationLive, nodeRes.NextMachine
			nextCursor = &at
			stopReason = PageStopChunk
			if nodeRes.Next != "" || nodeRes.TimedOut {
				stopReason = PageStopDeadline
			}
		case req.Scope.Includes(strata.LocationArchived):
			if req.Cursor != "" {
				seenFingerprints = nil
			}
			c = cursor{Phase: strata.LocationArchived, AggregateDedup: true}
		default:
			c = cursor{}
		}
	}

	if c.Phase == strata.LocationArchived && req.Scope.Includes(strata.LocationArchived) {
		var err error
		if c.AggregateDedup && seenFingerprints == nil && !aggregateDeadlineReached(softDeadline) {
			seenFingerprints, err = r.aggregateLiveCopies(r.withNodeSnapshot(ctx), req, &warnings)
			if err != nil {
				return AggregateResult{}, err
			}
		}
		nextCursor, stopReason, err = r.aggregateArchived(ctx, req, q, extractor, c, softDeadline, seenFingerprints, agg, &stats, &warnings)
		if err != nil {
			return AggregateResult{}, err
		}
	}

	snap := agg.Snapshot(req.Spec.TopN)
	stats.ReturnedMatches = int(snap.TotalMatched)
	stats.StopReason = string(stopReason)

	out := AggregateResult{
		Window:          SearchWindow{Start: req.Filter.TimeRange.Start, End: req.Filter.TimeRange.End},
		Keys:            snap.Keys,
		Buckets:         snap.Buckets,
		TotalMatched:    snap.TotalMatched,
		OtherCount:      snap.OtherCount,
		GroupsTruncated: snap.GroupsTruncated,
		Stats:           stats,
		Warnings:        warnings,
	}
	if out.Buckets == nil {
		out.Buckets = []strata.AggregateBucket{}
	}
	if nextCursor != nil {
		nextCursor.Start, nextCursor.End, nextCursor.Query = req.Filter.TimeRange.Start, req.Filter.TimeRange.End, hash
		out.NextCursor = nextCursor.encode()
	}
	return out, nil
}

func (r *Router) aggregateArchived(
	ctx context.Context,
	req AggregateRequest,
	query *content.Query,
	extractor *content.Extractor,
	c cursor,
	softDeadline time.Time,
	seenFingerprints map[strata.ArchiveIdentity]struct{},
	agg *content.Aggregator,
	stats *strata.QueryStats,
	warnings *[]strata.NodeWarning,
) (*cursor, PageStopReason, error) {
	redactor := r.redactor(req.Raw)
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
		if !softDeadline.IsZero() && !time.Now().Before(softDeadline) {
			return &c, PageStopDeadline, nil
		}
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
			return nil, "", err
		}
		if page.NextCursor != "" && (softDeadline.IsZero() || time.Now().Before(softDeadline)) {
			prefetchCh = startPrefetch(page.NextCursor)
		}
		var targets []*strata.File
		after := c.Archive
		positions := make(map[int64]string, len(page.Files))
		resuming := c.File != ""
		for _, f := range page.Files {
			key := strconv.FormatInt(f.ID, 10)
			if resuming && key != c.File {
				continue
			}
			resuming = false
			positions[f.ID] = after
			after = strata.EncodeCursor(f)
			if f.Metadata.Size == 0 && f.Object.Size == 0 {
				continue
			}
			// Level 1 Bloom pruning: skip archives guaranteed not to contain the literal (0 S3 requests).
			if key != c.File && query != nil && !content.BloomMayContainLiteral(f.Object.Bloom, query.Literal()) {
				r.bloomSkippedFiles.Add(1)
				stats.ScannedFiles++
				continue
			}
			id := strata.ArchiveIdentity{
				MachineID:   f.MachineID,
				SourceName:  f.SourceName,
				Name:        f.Name,
				Fingerprint: f.Fingerprint,
			}
			if _, dup := seenFingerprints[id]; dup && key != c.File {
				continue
			}
			targets = append(targets, f)
		}
		if resuming {
			return nil, "", fmt.Errorf("%w: archive being aggregated is unavailable", strata.ErrNotFound)
		}
		type archiveOut struct {
			done bool
			scan strata.ScanResult
			err  error
		}
		results := make([]archiveOut, len(targets))
		if len(targets) > 0 {
			workers := min(r.cfg.SearchConcurrency, len(targets))
			var idx atomic.Int64
			var wg sync.WaitGroup
			for range workers {
				wg.Go(func() {
					for {
						if ctx.Err() != nil || (!softDeadline.IsZero() && !time.Now().Before(softDeadline)) {
							return
						}
						i := int(idx.Add(1) - 1)
						if i >= len(targets) {
							return
						}
						f := targets[i]
						info := FileInfoOf(f)
						deadline := time.Now().Add(r.cfg.ScanChunkTimeout)
						if !softDeadline.IsZero() && softDeadline.Before(deadline) {
							deadline = softDeadline
						}
						fileCtx, cancel := context.WithDeadline(ctx, deadline)
						var pos strata.ScanPosition
						if strconv.FormatInt(f.ID, 10) == c.File {
							pos = c.Pos
						}
						scanOpts := content.ScanOptions{
							Query:         query,
							Source:        f.SourceName,
							Redactor:      redactor,
							MaxBytes:      r.cfg.ScanChunkBytes,
							Deadline:      deadline,
							Aggregate:     extractor,
							AggregateMeta: content.ExtractMeta{Source: f.SourceName, Machine: f.MachineID, File: f.Name},
							MaxGroups:     req.Spec.MaxGroups,
							IncludeSample: req.Spec.IncludeSample,
						}
						var scan strata.ScanResult
						var scanErr error
						if pos.Offset == 0 && (r.cache == nil || info.ObjectSize > cacheBlockBytes) {
							if opener, ok := r.deps.Objects.(ObjectStreamOpener); ok {
								rc, openErr := opener.Open(fileCtx, info.ObjectKey)
								if openErr != nil {
									cancel()
									results[i] = archiveOut{done: true, err: openErr}
									continue
								}
								scan, scanErr = content.ScanAggregateStream(fileCtx, rc, info.Compressed, scanOpts)
								cancel()
								results[i] = archiveOut{done: true, scan: scan, err: scanErr}
								continue
							}
						}
						reader, openErr := r.openArchived(fileCtx, info)
						if openErr != nil {
							cancel()
							results[i] = archiveOut{done: true, err: openErr}
							continue
						}
						scan, scanErr = reader.ScanAggregateFrom(fileCtx, pos, scanOpts)
						cancel()
						results[i] = archiveOut{done: true, scan: scan, err: scanErr}
					}
				})
			}
			wg.Wait()
			if err := ctx.Err(); err != nil {
				return nil, "", err
			}
		}

		for i, res := range results {
			f := targets[i]
			key := strconv.FormatInt(f.ID, 10)
			at := cursor{Phase: strata.LocationArchived, AggregateDedup: c.AggregateDedup, Archive: positions[f.ID], File: key}
			if key == c.File {
				at.Pos = c.Pos
			}
			if !res.done || errors.Is(res.err, context.DeadlineExceeded) {
				return &at, PageStopDeadline, nil
			}
			if key == c.File && res.err != nil {
				return nil, "", fmt.Errorf("resume aggregation for archive %d: %w", f.ID, res.err)
			}
			if res.err != nil && !errors.Is(res.err, content.ErrBinary) {
				*warnings = append(*warnings, strata.NodeWarning{
					MachineID: f.MachineID,
					Error:     fmt.Sprintf("%s: %s", f.Name, describe(res.err)),
				})
				continue
			}
			stats.ScannedFiles++
			stats.ScannedBytes += res.scan.Scanned
			r.scannedBytes.Add(res.scan.Scanned)
			r.scannedFiles.Add(1)
			if res.scan.Aggregate != nil && res.scan.Aggregate.TotalMatched > 0 {
				stats.MatchedFiles++
				agg.Merge(*res.scan.Aggregate)
			}
			if res.scan.Next != nil {
				at.Pos = *res.scan.Next
				return &at, PageStopDeadline, nil
			}
		}
		if req.OnProgress != nil {
			req.OnProgress(stats.ScannedFiles, int(agg.TotalMatched()))
		}
		if page.NextCursor == "" {
			return nil, PageStopComplete, nil
		}
		c = cursor{Phase: strata.LocationArchived, Archive: page.NextCursor, AggregateDedup: c.AggregateDedup}
	}
}

// Rebuild the live fingerprint set when a stateless cursor crosses pages.
func (r *Router) aggregateLiveCopies(ctx context.Context, req AggregateRequest, warnings *[]strata.NodeWarning) (map[strata.ArchiveIdentity]struct{}, error) {
	copies := make(map[strata.ArchiveIdentity]struct{})
	for after := ""; ; {
		list, more, err := r.liveCandidates(ctx, req.Filter, req.Scope, after, warnings)
		if err != nil {
			return nil, err
		}
		for _, f := range list.Files {
			if f.Fingerprint != "" {
				copies[archiveIdentity(f)] = struct{}{}
			}
			after = liveKey(f)
		}
		if !more || len(list.Files) == 0 {
			return copies, nil
		}
	}
}

func aggregateDeadlineReached(deadline time.Time) bool {
	return !deadline.IsZero() && !time.Now().Before(deadline)
}

func aggregateHash(req AggregateRequest) string {
	filter := req.Filter
	filter.TimeRange = strata.TimeRange{}
	data, _ := json.Marshal(struct {
		Scope  strata.Scope
		Filter strata.Filter
		Text   string
		Regex  string
		Spec   strata.AggregateSpec
		Raw    bool
	}{req.Scope, filter, req.Text, req.Regex, req.Spec, req.Raw})
	sum := sha256.Sum256(data)
	return base64.RawURLEncoding.EncodeToString(sum[:12])
}
