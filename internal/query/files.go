package query

import (
	"context"
	"fmt"
	"slices"

	"github.com/kochabx/strata/internal/strata"
)

const MaxFilesPageLimit = 1000

// FilesRequest lists local and archived files.
type FilesRequest struct {
	Scope  strata.Scope
	Filter strata.Filter
	Limit  int
	Cursor string
}

// FilesResult is one page of files; Warnings name nodes that did not answer.
type FilesResult struct {
	Files      []strata.FileInfo    `json:"files"`
	NextCursor string               `json:"next_cursor,omitzero"`
	Warnings   []strata.NodeWarning `json:"warnings,omitzero"`
}

// Files lists live files first, then archives, with one resumable cursor.
func (r *Router) Files(ctx context.Context, req FilesRequest) (FilesResult, error) {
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
	if c.Phase == "" {
		c.Phase = r.startPhase(req.Scope, req.Filter)
	}
	result := FilesResult{Files: []strata.FileInfo{}}
	if c.Phase == strata.LocationLocal {
		if r.deps.Nodes == nil {
			return result, fmt.Errorf("%w: local files are not available in this mode", strata.ErrInvalidInput)
		}
		files, warnings, err := r.localFiles(ctx, req.Filter)
		if err != nil {
			return result, err
		}
		result.Warnings = warnings
		for batch := range slices.Chunk(files[skipLocal(files, c):], max(limit*2, 64)) {
			sizes := r.latestSizes(ctx, req.Scope, batch, &result.Warnings)
			for _, f := range batch {
				if len(result.Files) == limit {
					result.NextCursor = cursor{Phase: strata.LocationLocal, After: c.After}.encode()
					return result, nil
				}
				c.After = localKey(f)
				size, ok := sizes[fileKey(f)]
				if !ok || size != f.Size {
					result.Files = append(result.Files, f)
				}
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
		result.NextCursor = c.encode()
		return result, nil
	}
	page, err := r.archives().Query(ctx, req.Filter, strata.PageRequest{Limit: remaining, Cursor: c.Archive})
	if err != nil {
		return result, err
	}
	for _, f := range page.Files {
		result.Files = append(result.Files, FileInfoOf(f))
	}
	if page.NextCursor != "" {
		result.NextCursor = cursor{Phase: strata.LocationArchived, Archive: page.NextCursor}.encode()
	}
	return result, nil
}

func fileKey(f strata.FileInfo) strata.FileKey {
	return strata.FileKey{MachineID: f.MachineID, Source: f.Source, Name: f.Name}
}

func (r *Router) latestSizes(ctx context.Context, scope strata.Scope, files []strata.FileInfo, warnings *[]strata.NodeWarning) map[strata.FileKey]int64 {
	if len(files) == 0 || !scope.Includes(strata.LocationArchived) || !r.ArchivesEnabled() {
		return nil
	}
	keys := make([]strata.FileKey, len(files))
	for i, f := range files {
		keys[i] = fileKey(f)
	}
	sizes, err := r.deps.Archives.LatestSizes(ctx, keys)
	if err != nil {
		*warnings = append(*warnings, strata.NodeWarning{Error: fmt.Sprintf("look up archive sizes: %v", err)})
		return nil
	}
	return sizes
}
