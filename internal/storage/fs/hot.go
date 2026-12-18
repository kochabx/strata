package fs

import (
	"context"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"io"
	iofs "io/fs"
	"iter"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// HotFile is an open local file with its size frozen at open time, so reads
// never chase concurrent appends past the snapshot boundary.
type HotFile struct {
	file *os.File
	size int64
	read io.ReaderAt
}

func (h *HotFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= h.size {
		return 0, io.EOF
	}
	if room := h.size - off; int64(len(p)) > room {
		n, err := h.read.ReadAt(p[:room], off)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return h.read.ReadAt(p, off)
}

// Size is the snapshot size taken at open.
func (h *HotFile) Size() int64  { return h.size }
func (h *HotFile) Close() error { return h.file.Close() }

// HotFiles serves read-only access to source trees through os.Root, which
// rejects ".." and symlinks that escape the source directory.
type HotFiles struct {
	sources map[string]strata.SourceConfig
	limiter *ByteLimiter
}

// NewHotFiles serves the given sources; readBytesPerSecond 0 disables limiting.
func NewHotFiles(sources []strata.SourceConfig, readBytesPerSecond int64) *HotFiles {
	byName := make(map[string]strata.SourceConfig, len(sources))
	for _, source := range sources {
		byName[source.Name] = source
	}
	return &HotFiles{sources: byName, limiter: NewByteLimiter(readBytesPerSecond)}
}

// Sources lists served source names.
func (h *HotFiles) Sources() []string {
	names := make([]string, 0, len(h.sources))
	for name := range h.sources {
		names = append(names, name)
	}
	return names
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

// List iterates regular files of one source (or all sources when empty).
func (h *HotFiles) List(ctx context.Context, req strata.LocalFilesRequest) iter.Seq2[strata.FileInfo, error] {
	return func(yield func(strata.FileInfo, error) bool) {
		for name := range h.sources {
			if req.Source != "" && name != req.Source {
				continue
			}
			if !h.listSource(ctx, name, req, yield) {
				return
			}
		}
	}
}

var errStop = errors.New("stop")

func (h *HotFiles) listSource(ctx context.Context, source string, req strata.LocalFilesRequest, yield func(strata.FileInfo, error) bool) bool {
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
		if !strings.Contains(name, req.Contains) {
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
				if errors.Is(err, os.ErrNotExist) && req.Name != "" {
					return true
				}
				return yield(strata.FileInfo{}, err)
			}
			parent = next
		}
		var stat unix.Statx_t
		err := unix.Statx(int(dir.Fd()), path.Base(name), unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|unix.STATX_BTIME, &stat)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && req.Name != "" {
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
	err = iofs.WalkDir(root.FS(), ".", func(name string, entry iofs.DirEntry, err error) error {
		if err != nil {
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

// Open opens source/name read-only inside the source sandbox.
func (h *HotFiles) Open(ctx context.Context, source, name string) (*HotFile, error) {
	if !iofs.ValidPath(name) || name == "." {
		return nil, fmt.Errorf("%w: invalid local file name %q", strata.ErrInvalidInput, name)
	}
	root, single, err := h.openRoot(source)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if single != "" && path.Clean(name) != single {
		return nil, fmt.Errorf("%w: %s/%s", strata.ErrNotFound, source, name)
	}
	file, err := root.Open(filepath.FromSlash(name))
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s/%s", strata.ErrNotFound, source, name)
	}
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		file.Close()
		return nil, fmt.Errorf("%w: %s/%s is not a regular file", strata.ErrInvalidInput, source, name)
	}
	return &HotFile{file: file, size: info.Size(), read: limitedReaderAt{ctx: ctx, r: file, limiter: h.limiter}}, nil
}

type limitedReaderAt struct {
	ctx     context.Context
	r       io.ReaderAt
	limiter *ByteLimiter
}

func (l limitedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if err := l.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := l.r.ReadAt(p, off)
	if l.limiter != nil && n > 0 {
		if werr := waitBytes(l.ctx, l.limiter, n); werr != nil {
			return n, werr
		}
	}
	return n, err
}

// waitBytes charges n bytes in burst-sized steps.
func waitBytes(ctx context.Context, limiter *ByteLimiter, n int) error {
	for n > 0 {
		step := min(n, limiter.Burst())
		if err := limiter.WaitN(ctx, step); err != nil {
			return err
		}
		n -= step
	}
	return nil
}
