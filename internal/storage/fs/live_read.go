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
	"strconv"
	"strings"
	"syscall"

	"github.com/cespare/xxhash/v2"
	"golang.org/x/sys/unix"

	"github.com/kochabx/strata/internal/strata"
)

// LiveFile is an open local file with its size frozen at open time, so reads
// never chase concurrent appends past the snapshot boundary.
type LiveFile struct {
	file     *os.File
	size     int64
	read     io.ReaderAt
	identity string
	source   string
	name     string
	leases   *liveLeases
	lease    *liveLeaseEntry
}

func (h *LiveFile) ReadAt(p []byte, off int64) (int, error) {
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
func (h *LiveFile) Size() int64 { return h.size }

func (h *LiveFile) Close() error {
	if h.lease != nil {
		entry := h.lease
		h.lease = nil
		h.file = nil
		return h.leases.releaseRef(entry)
	}
	if h.file != nil {
		f := h.file
		h.file = nil
		return f.Close()
	}
	return nil
}

// Retain keeps the open descriptor leased under fullIdentity for a short window
// so intra-file search continuation survives rename and unlink.
func (h *LiveFile) Retain(fullIdentity string) {
	if h.leases == nil || fullIdentity == "" {
		return
	}
	if h.lease != nil {
		h.leases.touch(h.lease)
		return
	}
	if entry := h.leases.retain(h.source, h.name, fullIdentity, h.file, h.identity); entry != nil {
		h.lease = entry
	}
}

// Release evicts any active lease for fullIdentity.
func (h *LiveFile) Release(fullIdentity string) {
	if h.leases == nil || fullIdentity == "" {
		return
	}
	h.leases.evict(liveLeaseKey{source: h.source, name: h.name, identity: fullIdentity})
}

// FileIdentity combines the opened inode with a checkpoint of its original
// prefix. Keep the checkpoint length fixed on continuation so appends are safe.
func (h *LiveFile) FileIdentity(previous string) (string, error) {
	const checkpointBytes = 4096
	size := min(h.size, checkpointBytes)
	if previous != "" {
		identity, checkpoint, ok := strings.Cut(previous, "/")
		length, _, valid := strings.Cut(checkpoint, ":")
		if !ok || !valid || identity != h.identity {
			return "", nil
		}
		original, err := strconv.ParseInt(length, 36, 64)
		if err != nil || original < 0 || original > size {
			return "", nil
		}
		size = original
	}
	var prefix [checkpointBytes]byte
	if size > 0 {
		if _, err := h.ReadAt(prefix[:size], 0); err != nil {
			return "", err
		}
	}
	return h.identity + "/" + strconv.FormatInt(size, 36) + ":" + strconv.FormatUint(xxhash.Sum64(prefix[:size]), 36), nil
}

// OpenLeased borrows an active FD lease for fullIdentity when available,
// falling back to opening source/name from the sandbox.
func (h *LiveFiles) OpenLeased(ctx context.Context, source, name, fullIdentity string) (*LiveFile, error) {
	if !iofs.ValidPath(name) || name == "." {
		return nil, fmt.Errorf("%w: invalid local file name %q", strata.ErrInvalidInput, name)
	}
	if _, ok := h.sources[source]; !ok {
		return nil, fmt.Errorf("%w: unknown live source %q", strata.ErrNotFound, source)
	}
	if fullIdentity != "" && h.leases != nil {
		if leased, ok := h.leases.borrow(ctx, source, name, fullIdentity, h.limiter); ok {
			return leased, nil
		}
	}
	return h.Open(ctx, source, name)
}

// Open opens source/name read-only inside the source sandbox.
func (h *LiveFiles) Open(ctx context.Context, source, name string) (*LiveFile, error) {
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
	stat := info.Sys().(*syscall.Stat_t)
	identity := strconv.FormatUint(stat.Dev, 36) + ":" + strconv.FormatUint(stat.Ino, 36)
	var birth unix.Statx_t
	if err := unix.Statx(int(file.Fd()), "", unix.AT_EMPTY_PATH, unix.STATX_BTIME, &birth); err == nil && birth.Mask&unix.STATX_BTIME != 0 {
		identity += ":" + strconv.FormatInt(birth.Btime.Sec, 36) + ":" + strconv.FormatUint(uint64(birth.Btime.Nsec), 36)
	}
	return &LiveFile{
		file:     file,
		size:     info.Size(),
		identity: strconv.FormatUint(xxhash.Sum64String(identity), 36),
		read:     limitedReaderAt{ctx: ctx, r: file, limiter: h.limiter},
		source:   source,
		name:     name,
		leases:   h.leases,
	}, nil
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
