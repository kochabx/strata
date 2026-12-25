package fs

import (
	"context"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"iter"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
	"golang.org/x/sys/unix"
)

// HotFiles serves read-only access to source trees through os.Root, which
// rejects ".." and symlinks that escape the source directory.
type HotFiles struct {
	sources      map[string]strata.SourceConfig
	sourceNames  []string
	limiter      *ByteLimiter
	indexes      map[string]*hotIndex
	leases       *hotLeases
	now          func() time.Time
	newDiskIndex func() (*hotDiskIndex, error)
	baseCtx      context.Context
	baseCancel   context.CancelFunc
}

// NewHotFiles serves the given sources; readBytesPerSecond 0 disables limiting.
func NewHotFiles(sources []strata.SourceConfig, readBytesPerSecond int64) *HotFiles {
	byName := make(map[string]strata.SourceConfig, len(sources))
	names := make([]string, 0, len(sources))
	indexes := make(map[string]*hotIndex, len(sources))
	baseCtx, baseCancel := context.WithCancel(context.Background())
	h := &HotFiles{
		sources:      byName,
		limiter:      NewByteLimiter(readBytesPerSecond),
		indexes:      indexes,
		now:          time.Now,
		newDiskIndex: newHotDiskIndex,
		baseCtx:      baseCtx,
		baseCancel:   baseCancel,
	}
	for _, source := range sources {
		byName[source.Name] = source
		names = append(names, source.Name)
		indexes[source.Name] = &hotIndex{now: h.now}
	}
	slices.Sort(names)
	h.sourceNames = names
	h.leases = newHotLeases(func() time.Time { return h.now() })
	return h
}

// Close cancels background snapshot builds and releases any retained disk-index
// timers and temporary file descriptors.
func (h *HotFiles) Close() error {
	if h == nil {
		return nil
	}
	if h.baseCancel != nil {
		h.baseCancel()
	}
	var errs []error
	for _, name := range h.sourceNames {
		if idx := h.indexes[name]; idx != nil {
			errs = append(errs, idx.close())
		}
	}
	errs = append(errs, h.leases.close())
	return errors.Join(errs...)
}

// Sources lists served source names in sorted order.
func (h *HotFiles) Sources() []string {
	return slices.Clone(h.sourceNames)
}

// SourceTime returns the configured time schema for source, if any.
func (h *HotFiles) SourceTime(source string) strata.TimeConfig {
	cfg, ok := h.sources[source]
	if !ok {
		return strata.TimeConfig{}
	}
	return cfg.Time
}

// SourceTimes returns the configured time schemas keyed by source name for all
// sources with a non-empty time field.
func (h *HotFiles) SourceTimes() map[string]strata.TimeConfig {
	var out map[string]strata.TimeConfig
	for name, cfg := range h.sources {
		if cfg.Time.Field == "" {
			continue
		}
		if out == nil {
			out = make(map[string]strata.TimeConfig)
		}
		out[name] = cfg.Time
	}
	return out
}

// openRoot returns the sandbox root and, for single-file sources, the file name.
func (h *HotFiles) openRoot(source string) (*os.Root, string, error) {
	config, ok := h.sources[source]
	if !ok {
		return nil, "", fmt.Errorf("%w: unknown local source %q", strata.ErrNotFound, source)
	}
	info, err := os.Stat(config.Path)
	if err != nil {
		return nil, "", err
	}
	if info.IsDir() {
		root, err := os.OpenRoot(config.Path)
		return root, "", err
	}
	root, err := os.OpenRoot(filepath.Dir(config.Path))
	return root, filepath.Base(config.Path), err
}

// List iterates regular files in sorted source order.
func (h *HotFiles) List(ctx context.Context, req strata.LocalFilesRequest) iter.Seq2[strata.FileInfo, error] {
	return func(yield func(strata.FileInfo, error) bool) {
		remaining := req.Limit
		for _, name := range h.sourceNames {
			if req.Source != "" && name != req.Source {
				continue
			}
			sourceReq := req
			if req.Limit > 0 {
				sourceReq.Limit = remaining
			}
			wrappedYield := yield
			if req.Limit > 0 {
				wrappedYield = func(f strata.FileInfo, err error) bool {
					if err == nil {
						remaining--
					}
					return yield(f, err)
				}
			}
			if req.Name == "" && req.Limit > 0 {
				if !h.indexedSource(ctx, name, sourceReq, wrappedYield) {
					return
				}
			} else if !h.listSource(ctx, name, sourceReq, wrappedYield) {
				return
			}
			if req.Limit > 0 && remaining <= 0 {
				return
			}
		}
	}
}

var errStop = errors.New("stop")

func (h *HotFiles) listSource(ctx context.Context, source string, req strata.LocalFilesRequest, yield func(strata.FileInfo, error) bool) bool {
	return h.listSourceWithWalk(ctx, source, req, yield, iofs.WalkDir)
}

func (h *HotFiles) listSourceWithWalk(ctx context.Context, source string, req strata.LocalFilesRequest, yield func(strata.FileInfo, error) bool, walk func(iofs.FS, string, iofs.WalkDirFunc) error) bool {
	root, single, err := h.openRoot(source)
	if err != nil {
		return yield(strata.FileInfo{}, err)
	}
	defer root.Close()
	var dir *os.File
	parent := ""
	defer func() {
		if dir != nil {
			_ = dir.Close()
		}
	}()
	emit := func(name string) bool {
		if (req.After != "" && strata.LocalFileCursor(source, name) <= req.After) || !strings.Contains(name, req.Contains) {
			return true
		}
		if err := ctx.Err(); err != nil {
			return yield(strata.FileInfo{}, err)
		}
		if next := path.Dir(name); next != parent || dir == nil {
			if dir != nil {
				_ = dir.Close()
			}
			dir, err = root.Open(filepath.FromSlash(next))
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return true
				}
				return yield(strata.FileInfo{}, err)
			}
			parent = next
		}
		var stat unix.Statx_t
		err := unix.Statx(int(dir.Fd()), path.Base(name), unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|unix.STATX_BTIME, &stat)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return true
			}
			return yield(strata.FileInfo{}, err)
		}
		if stat.Mode&unix.S_IFMT != unix.S_IFREG {
			return true
		}
		times := fileStatFromStatx(stat)
		if !req.TimeRange.Overlaps(times.BirthTime, times.ModifyTime) {
			return true
		}
		return yield(strata.FileInfo{
			Location: strata.LocationLocal, Source: source, Name: name, Size: times.Size,
			ModifyTime: time.Unix(stat.Mtime.Sec, int64(stat.Mtime.Nsec)), BirthTime: times.BirthTime,
		}, nil)
	}
	if req.Name != "" && (!iofs.ValidPath(req.Name) || req.Name == ".") {
		return true
	}
	if single != "" {
		if req.Name != "" && req.Name != single {
			return true
		}
		return emit(single)
	}
	if req.Name != "" {
		return emit(req.Name)
	}
	err = walk(root.FS(), ".", func(name string, entry iofs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if !yield(strata.FileInfo{}, err) {
				return errStop
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if !emit(name) {
			return errStop
		}
		return nil
	})
	if errors.Is(err, errStop) {
		return false
	}
	if err != nil {
		return yield(strata.FileInfo{}, err)
	}
	return true
}

// SnapshotFingerprint samples an open sandboxed file only if its listing
// metadata still describes the same snapshot. Uncertain files remain visible.
func (h *HotFiles) SnapshotFingerprint(ctx context.Context, f strata.FileInfo) string {
	file, err := h.Open(ctx, f.Source, f.Name)
	if err != nil {
		return ""
	}
	defer file.Close()
	var raw unix.Statx_t
	stat := func() (*FileStat, error) {
		err := unix.Statx(int(file.file.Fd()), "", unix.AT_EMPTY_PATH, unix.STATX_BASIC_STATS|unix.STATX_BTIME, &raw)
		return fileStatFromStatx(raw), err
	}
	before, err := stat()
	if err != nil || before.Size != f.Size || before.BirthTime != f.BirthTime || raw.Mtime.Sec != f.ModifyTime.Unix() || raw.Mtime.Nsec != uint32(f.ModifyTime.Nanosecond()) {
		return ""
	}
	initial := raw
	sourcePath := h.sources[f.Source].Path
	if info, statErr := os.Stat(sourcePath); statErr == nil && info.IsDir() {
		sourcePath = filepath.Join(sourcePath, filepath.FromSlash(f.Name))
	}
	sample := io.NewSectionReader(file, 0, f.Size)
	fingerprint, err := fingerprintReader(sample, sourcePath, before)
	if err != nil {
		return ""
	}
	after, err := stat()
	if err != nil || before.Size != after.Size || initial.Ctime != raw.Ctime || initial.Mtime != raw.Mtime {
		return ""
	}
	return fingerprint
}
