package query

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"

	"github.com/kochabx/strata/internal/strata"
)

const MaxFilesPageLimit = 1000

// FilesRequest lists local and archived files.
type FilesRequest struct {
	PrefixCursors bool // allow the transport to trim this page without another query
	Scope         strata.Scope
	Filter        strata.Filter
	Limit         int
	Cursor        string
}

// FilesResult is one page of files; Warnings name nodes that did not answer.
type FilesResult struct {
	Files        []strata.FileInfo    `json:"files"`
	NextCursor   string               `json:"next_cursor,omitzero"`
	Warnings     []strata.NodeWarning `json:"warnings,omitzero"`
	prefix       []cursor
	encodePrefix func(cursor) string
}

// CursorAfter returns the cursor after a nonempty prefix of the listed files.
func (r FilesResult) CursorAfter(count int) string {
	if count == len(r.Files) {
		return r.NextCursor
	}
	if count <= 0 || count > len(r.prefix) {
		return ""
	}
	return r.encodePrefix(r.prefix[count-1])
}

// Files lists live files first, then archives, with one resumable cursor.
func (r *Router) Files(ctx context.Context, req FilesRequest) (FilesResult, error) {
	if err := strata.PrincipalFrom(ctx).CheckSource(req.Filter.SourceName); err != nil {
		return FilesResult{}, err
	}
	scope, scopeErr := r.scope(req.Scope)
	if scopeErr != nil {
		return FilesResult{}, scopeErr
	}
	req.Scope = scope
	if err := req.Filter.Validate(); err != nil {
		return FilesResult{}, err
	}
	limit := req.Limit
	if limit == 0 {
		limit = strata.DefaultFileLimit
	}
	if limit < 1 || limit > MaxFilesPageLimit {
		return FilesResult{}, fmt.Errorf("%w: limit must be between 1 and %d", strata.ErrInvalidInput, MaxFilesPageLimit)
	}
	c, err := decodeCursor(req.Cursor)
	if err != nil {
		return FilesResult{}, err
	}
	if c.Phase != "" && !req.Scope.Includes(c.Phase) {
		return FilesResult{}, fmt.Errorf("%w: cursor belongs to a different scope", strata.ErrInvalidInput)
	}
	binding := filesBinding(req)
	if c.Query != "" {
		if c.Query != binding {
			return FilesResult{}, fmt.Errorf("%w: cursor belongs to a different file listing", strata.ErrInvalidInput)
		}
		req.Filter.TimeRange = strata.TimeRange{Start: c.Start, End: c.End}
	}
	encodePage := func(next cursor) string {
		next.Query = binding
		next.Start, next.End = req.Filter.TimeRange.Start, req.Filter.TimeRange.End
		return next.encode()
	}
	if c.Phase == "" {
		c.Phase = r.startPhase(req.Scope, req.Filter)
	}
	result := FilesResult{Files: []strata.FileInfo{}}
	if req.PrefixCursors {
		result.encodePrefix = encodePage
	}
	if c.Phase == strata.LocationLocal {
		if r.deps.Nodes == nil {
			return result, errLocalUnavailable
		}
		ctx = r.withNodeSnapshot(ctx)
		for {
			listing, more, err := r.localCandidates(ctx, req.Filter, req.Scope, c, &result.Warnings)
			if err != nil {
				return result, err
			}
			batch := listing.Files
			copies := r.archivedCopies(ctx, req.Scope, req.Filter, batch, &result.Warnings)
			for _, f := range batch {
				if copies[archiveIdentity(f)] {
					c.After, c.Snapshot = localKey(f), listing.SnapshotOf(f)
					continue
				}
				if len(result.Files) == limit {
					result.NextCursor = encodePage(cursor{Phase: strata.LocationLocal, After: c.After, Snapshot: c.Snapshot})
					return result, nil
				}
				c.After, c.Snapshot = localKey(f), listing.SnapshotOf(f)
				result.Files = append(result.Files, f)
				if req.PrefixCursors {
					result.prefix = append(result.prefix, cursor{Phase: strata.LocationLocal, After: c.After, Snapshot: c.Snapshot})
				}
			}
			if !more {
				break
			}
		}
		if !req.Scope.Includes(strata.LocationArchived) {
			return result, nil
		}
		c = cursor{Phase: strata.LocationArchived}
	}
	if !req.Scope.Includes(strata.LocationArchived) {
		return result, nil
	}
	remaining := limit - len(result.Files)
	if remaining == 0 {
		result.NextCursor = encodePage(c)
		return result, nil
	}
	page, err := r.archives().Query(ctx, req.Filter, strata.PageRequest{Limit: remaining, Cursor: c.Archive})
	if err != nil {
		return result, err
	}
	for _, f := range page.Files {
		result.Files = append(result.Files, FileInfoOf(f))
		if req.PrefixCursors {
			result.prefix = append(result.prefix, cursor{Phase: strata.LocationArchived, Archive: strata.EncodeCursor(f)})
		}
	}
	if page.NextCursor != "" {
		result.NextCursor = encodePage(cursor{Phase: strata.LocationArchived, Archive: page.NextCursor})
	}
	return result, nil
}

func archiveIdentity(f strata.FileInfo) strata.ArchiveIdentity {
	return strata.ArchiveIdentity{MachineID: f.MachineID, SourceName: f.Source, Name: f.Name, Fingerprint: f.Fingerprint}
}

func (r *Router) archivedCopies(ctx context.Context, scope strata.Scope, filter strata.Filter, files []strata.FileInfo, warnings *[]strata.NodeWarning) map[strata.ArchiveIdentity]bool {
	repo, ok := r.deps.Archives.(CopyMatcher)
	if !ok || !scope.Includes(strata.LocationArchived) {
		return nil
	}
	var identities []strata.ArchiveIdentity
	for _, file := range files {
		if file.Fingerprint != "" {
			identities = append(identities, archiveIdentity(file))
		}
	}
	if len(identities) == 0 {
		return nil
	}
	copies, err := repo.MatchingCopies(ctx, filter, identities)
	if err != nil {
		*warnings = append(*warnings, strata.NodeWarning{Error: fmt.Sprintf("look up matching archives: %v", err)})
		return nil
	}
	return copies
}

// filesBinding excludes the time window because relative bounds are parsed on
// each request. The cursor carries the original bounds for the listing.
func filesBinding(req FilesRequest) string {
	filter := req.Filter
	filter.TimeRange = strata.TimeRange{}
	data, _ := json.Marshal(struct {
		Scope  strata.Scope
		Filter strata.Filter
	}{req.Scope, filter})
	sum := sha256.Sum256(data)
	return "files:" + base64.RawURLEncoding.EncodeToString(sum[:12])
}
