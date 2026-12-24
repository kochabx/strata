package fs

import (
	"context"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"path"
	"path/filepath"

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
