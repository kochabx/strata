package query

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// Config bounds online reads.
type Config struct {
	Mode             strata.Mode
	ScanChunkBytes   int64
	ScanChunkTimeout time.Duration
	CacheBytes        int64
	CacheTTL          time.Duration
	CacheDiskPath     string
	CacheDiskMaxBytes int64
	Redactor          *content.Redactor
	// SearchConcurrency bounds files scanned at once in one search page.
	SearchConcurrency int
	// SourceTime configures per-source default timestamp fields and layouts.
	SourceTime map[string]strata.TimeConfig
}

// Deps are the router's adapters; Objects, Nodes, Thaw and Jobs may be nil
// when a role does not have them.
type Deps struct {
	Archives ArchiveReader
	Objects  ObjectOpener
	Nodes    Nodes
	Thaw     ThawStatusReader
	Jobs     JobReader
}

// Router answers live and archived reads behind one model: live files on
// agents, and committed archives in object storage.
type Router struct {
	cfg                        Config
	deps                       Deps
	cache                      *FrameCache
	scannedFiles, scannedBytes           atomic.Int64
	bloomSkippedFiles, bloomSkippedFrames atomic.Int64
}

func NewRouter(cfg Config, deps Deps) *Router {
	switch cfg.Mode {
	case strata.ModeOnline:
		deps.Archives, deps.Objects, deps.Thaw, deps.Jobs = nil, nil, nil, nil
	case strata.ModeArchive:
		deps.Nodes = nil
	}
	cfg.ScanChunkBytes = cmp.Or(cfg.ScanChunkBytes, defaultScanBytes)
	cfg.ScanChunkTimeout = cmp.Or(cfg.ScanChunkTimeout, defaultScanTimeout)
	cfg.SearchConcurrency = max(cmp.Or(cfg.SearchConcurrency, defaultSearchConcurrency), 1)
	return &Router{cfg: cfg, deps: deps, cache: NewFrameCacheWithDisk(cfg.CacheBytes, cfg.CacheTTL, cfg.CacheDiskPath, cfg.CacheDiskMaxBytes)}
}

// Cache exposes the frame cache (nil when disabled).
func (r *Router) Cache() *FrameCache { return r.cache }

// ScanStats reports files and bytes read by content searches in this process.
func (r *Router) ScanStats() (files, bytes int64) {
	return r.scannedFiles.Load(), r.scannedBytes.Load()
}

// BloomStats reports archive files and compressed frames skipped by 4-gram Bloom pruning.
func (r *Router) BloomStats() (files, frames int64) {
	return r.bloomSkippedFiles.Load(), r.bloomSkippedFrames.Load()
}

func (r *Router) ArchiveRangeReads() int64 {
	if source, ok := r.deps.Objects.(interface{ RangeReads() int64 }); ok {
		return source.RangeReads()
	}
	return 0
}

// RedactRules returns the effective rules (for display and agent delivery).
func (r *Router) RedactRules() []strata.RedactRule { return r.cfg.Redactor.Rules() }

func (r *Router) redactor(raw bool) *content.Redactor {
	if raw {
		return nil
	}
	return r.cfg.Redactor
}

// liveApplies reports whether the filter can match live files, which have
// no archive group, fingerprint or path pattern.
func liveApplies(scope strata.Scope, f strata.Filter) bool {
	return scope.Includes(strata.LocationLive) && f.DisplayGroup == "" && f.Fingerprint == "" && f.Pattern == ""
}

func (r *Router) startPhase(scope strata.Scope, filter strata.Filter) strata.Location {
	if r.deps.Nodes != nil && liveApplies(scope, filter) {
		return strata.LocationLive
	}
	return strata.LocationArchived
}

// withNodeSnapshot reuses one discovery view when the adapter supports it.
func (r *Router) withNodeSnapshot(ctx context.Context) context.Context {
	if nodes, ok := r.deps.Nodes.(SnapshotContext); ok {
		return nodes.WithNodeSnapshot(ctx)
	}
	return ctx
}

// liveFiles lists live files sorted by (machine, source, name).
func (r *Router) liveFiles(ctx context.Context, filter strata.Filter, scope strata.Scope, after string, limit int) (strata.NodeFileListing, error) {
	req := strata.NodeFilesRequest{Source: filter.SourceName, Name: filter.Name, Contains: filter.Contains, TimeRange: filter.TimeRange, IncludeFingerprint: scope.Includes(strata.LocationArchived) && r.ArchivesEnabled()}
	req.AfterMachine, req.After, _ = strata.CutFileCursor(after)
	req.Limit = limit
	listing, err := r.deps.Nodes.Files(ctx, filter.MachineID, req)
	if err != nil {
		return listing, err
	}
	if window := filter.TimeRange; window.Start != 0 || window.End != 0 {
		listing.Files = slices.DeleteFunc(listing.Files, func(f strata.FileInfo) bool { return !window.Overlaps(f.BirthTime, f.ModifyTime.Unix()) })
	}
	slices.SortFunc(listing.Files, compareNodeFiles)
	return listing, nil
}

const liveCandidateBatch = 64

// liveCandidates reads a bounded batch, leaving one lookahead entry to
// distinguish a full final batch from one that needs another listing.
func (r *Router) liveCandidates(ctx context.Context, filter strata.Filter, scope strata.Scope, after string, warnings *[]strata.NodeWarning) (strata.NodeFileListing, bool, error) {
	req := strata.NodeFilesRequest{Source: filter.SourceName, Name: filter.Name, Contains: filter.Contains, TimeRange: filter.TimeRange, IncludeFingerprint: scope.Includes(strata.LocationArchived) && r.ArchivesEnabled()}
	req.AfterMachine, req.After, _ = strata.CutFileCursor(after)
	req.Limit = liveCandidateBatch + 1
	listing, err := r.deps.Nodes.Files(ctx, filter.MachineID, req)
	if err != nil {
		return listing, false, err
	}
	slices.SortFunc(listing.Files, compareNodeFiles)
	for _, warning := range listing.Warnings {
		if !slices.Contains(*warnings, warning) {
			*warnings = append(*warnings, warning)
		}
	}
	listing.Files = listing.Files[skipLive(listing.Files, after):]
	more := len(listing.Files) > liveCandidateBatch
	listing.Files = listing.Files[:min(len(listing.Files), liveCandidateBatch)]
	if window := filter.TimeRange; window.Start != 0 || window.End != 0 {
		listing.Files = slices.DeleteFunc(listing.Files, func(f strata.FileInfo) bool { return !window.Overlaps(f.BirthTime, f.ModifyTime.Unix()) })
	}
	return listing, more, nil
}

// skipLive returns the index of the first live file after the cursor.
func skipLive(files []strata.FileInfo, after string) int {
	if after == "" {
		return 0
	}
	i, _ := slices.BinarySearchFunc(files, after, compareLiveCursor)
	if i < len(files) && compareLiveCursor(files[i], after) == 0 {
		i++
	}
	return i
}

func (r *Router) archives() ArchiveReader {
	if r.deps.Archives == nil {
		return noArchives{}
	}
	return r.deps.Archives
}

type noArchives struct{}

func (noArchives) Query(context.Context, strata.Filter, strata.PageRequest) (strata.Page, error) {
	return strata.Page{}, nil
}

func (noArchives) FindByID(context.Context, int64) (*strata.File, error) {
	return nil, strata.ErrNotFound
}

// FileInfoOf describes a committed archive.
func FileInfoOf(f *strata.File) strata.FileInfo {
	info := strata.FileInfo{
		Location:     strata.LocationArchived,
		MachineID:    f.MachineID,
		Source:       f.SourceName,
		Name:         f.Name,
		DisplayGroup: f.DisplayGroup,
		Size:         f.Metadata.Size,
		BirthTime:    f.Metadata.BirthTime,
		ID:           f.ID,
		Fingerprint:  f.Fingerprint,
		ObjectKey:    f.Object.Key,
		ObjectSize:   f.Object.Size,
		Compressed:   f.Object.Compressed,
		Bloom:        f.Object.Bloom,
	}
	if f.Metadata.ModifyTime > 0 {
		info.ModifyTime = time.Unix(f.Metadata.ModifyTime, 0).UTC()
	}
	return info
}

func (r *Router) ArchivesEnabled() bool {
	return r.cfg.Mode != strata.ModeOnline && r.deps.Archives != nil
}
func (r *Router) OnlineEnabled() bool { return r.cfg.Mode != strata.ModeArchive }

var errArchivesDisabled = fmt.Errorf("%w: archives require mode: archive or hybrid", strata.ErrInvalidInput)
var errOnlineDisabled = fmt.Errorf("%w: live files require mode: online or hybrid", strata.ErrInvalidInput)
var errLiveUnavailable = fmt.Errorf("%w: live files are not available in this mode", strata.ErrInvalidInput)

func (r *Router) scope(scope strata.Scope) (strata.Scope, error) {
	switch r.cfg.Mode {
	case strata.ModeOnline:
		if scope == strata.ScopeArchived {
			return "", errArchivesDisabled
		}
		if scope == strata.ScopeAll || scope == "" {
			return strata.ScopeLive, nil
		}
	case strata.ModeArchive:
		if scope == strata.ScopeLive {
			return "", errOnlineDisabled
		}
		if scope == strata.ScopeAll || scope == "" {
			return strata.ScopeArchived, nil
		}
	}
	return strata.ParseScope(string(scope))
}
