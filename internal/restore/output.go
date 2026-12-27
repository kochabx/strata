package restore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"uuid"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

type restoreOutput struct {
	target, name string
	file         *os.File
	writer       *spaceWriter
	failed       bool
	skipped      bool
	hasData      bool
	last         byte
}

func newRestoreOutput(
	ctx context.Context,
	work *os.Root,
	target string,
	minFree int64,
	diskSpace DiskSpace,
	budget *tempBudget,
) (*restoreOutput, error) {
	name := uuid.NewV7().String()
	file, err := work.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	return &restoreOutput{
		target: target,
		name:   name,
		file:   file,
		writer: &spaceWriter{ctx: ctx, file: file, minFree: minFree, diskSpace: diskSpace, budget: budget, name: name},
	}, nil
}

func (o *restoreOutput) Write(p []byte) (int, error) {
	n, err := o.writer.Write(p)
	if n > 0 {
		o.hasData = true
		o.last = p[n-1]
	}
	return n, err
}

func (o *restoreOutput) copy(ctx context.Context, work *os.Root, job *restoreDownload, decompress, join bool) error {
	file, err := work.Open(job.path)
	if err != nil {
		return err
	}
	defer file.Close()
	var reader io.Reader = file
	if decompress && job.entry.Object.Compressed && !job.decompressed {
		decoder, err := content.BorrowDecoder(strata.ContextReader(ctx, file))
		if err != nil {
			return err
		}
		defer content.ReturnDecoder(decoder)
		reader = decoder
	}
	if decompress && join && o.hasData && o.last != '\n' {
		if _, err := o.Write([]byte{'\n'}); err != nil {
			return err
		}
	}
	_, err = io.Copy(o, strata.ContextReader(ctx, reader))
	return err
}

func (o *restoreOutput) commit(ctx context.Context, root *os.Root, workName, policy string, durable bool, syncedDirs map[string]struct{}) error {
	if o.failed {
		if o.file != nil {
			err := o.file.Close()
			o.file = nil
			return err
		}
		return nil
	}
	if o.file != nil {
		var syncErr error
		if durable {
			syncErr = o.file.Sync()
		}
		closeErr := o.file.Close()
		o.file = nil
		if err := errors.Join(syncErr, closeErr); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.MkdirAll(filepath.Dir(o.target), 0755); err != nil {
		return err
	}
	source := filepath.Join(workName, o.name)
	if policy == existingOverwrite {
		if err := root.Rename(source, o.target); err != nil {
			return err
		}
		if durable {
			return syncRestoreDirectories(root, o.target, workName, syncedDirs)
		}
		return nil
	}
	// Link gives an atomic no-replace commit, including concurrent restore calls.
	if err := root.Link(source, o.target); err != nil {
		if policy == existingSkip && errors.Is(err, os.ErrExist) {
			o.skipped = true
			return nil
		}
		return err
	}
	if err := root.Remove(source); err != nil {
		return err
	}
	if durable {
		return syncRestoreDirectories(root, o.target, workName, syncedDirs)
	}
	return nil
}

// discard releases an uncommitted output. A successful commit already moved it.
func (o *restoreOutput) discard(work *os.Root) error {
	var err error
	if o.file != nil {
		err = o.file.Close()
		o.file = nil
	}
	removeErr := removeRestoreTemp(work, o.name)
	if removeErr == nil && o.writer != nil && o.writer.budget != nil {
		o.writer.budget.release(o.name)
	}
	return errors.Join(err, removeErr)
}

// Sync descendants before ancestors so new directory entries are durable too.
func syncRestoreDirectories(root *os.Root, target, workName string, synced map[string]struct{}) error {
	direct := filepath.Dir(target)
	if err := syncRootDirectory(root, direct); err != nil {
		return err
	}
	if synced != nil {
		synced[direct] = struct{}{}
	}
	if direct != "." {
		for dir := filepath.Dir(direct); ; dir = filepath.Dir(dir) {
			if synced != nil {
				if _, ok := synced[dir]; ok {
					break
				}
			}
			if err := syncRootDirectory(root, dir); err != nil {
				return err
			}
			if synced != nil {
				synced[dir] = struct{}{}
			}
			if dir == "." {
				break
			}
		}
	}
	return syncRootDirectory(root, workName)
}

func syncRootDirectory(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func deepestExistingDir(output string) string {
	path, err := filepath.Abs(output)
	if err != nil {
		return ""
	}
	for {
		if _, err := os.Stat(path); err == nil {
			return path
		}
		parent := filepath.Dir(path)
		if parent == path {
			return ""
		}
		path = parent
	}
}

func syncOutputParents(output, existingRoot string) error {
	path, err := filepath.Abs(output)
	if err != nil {
		return err
	}
	for {
		dir, err := os.Open(path)
		if err != nil {
			if path == existingRoot && ignorableAncestorSyncErr(err) {
				return nil
			}
			return err
		}
		syncErr := errors.Join(dir.Sync(), dir.Close())
		if syncErr != nil {
			if path == existingRoot && ignorableAncestorSyncErr(syncErr) {
				return nil
			}
			return syncErr
		}
		if path == existingRoot {
			return nil
		}
		parent := filepath.Dir(path)
		if parent == path {
			return nil
		}
		path = parent
	}
}

func ignorableAncestorSyncErr(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.EROFS)
}

// spaceWriter checks the actual output filesystem, covering downloads and the
// growing merged output. Checks are amortized over 1 MiB, with a reserve margin.
type spaceWriter struct {
	diskSpace DiskSpace
	ctx       context.Context
	file      *os.File
	minFree   int64
	remaining int
	budget    *tempBudget
	name      string
}

func (w *spaceWriter) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		if err := w.ctx.Err(); err != nil {
			return written, context.Cause(w.ctx)
		}
		if w.minFree > 0 && w.remaining <= 0 {
			available, err := w.diskSpace(w.file)
			if err != nil {
				return written, fmt.Errorf("inspect restore disk space: %w", err)
			}
			const margin = 1 << 20
			if available < uint64(w.minFree)+margin {
				return written, fmt.Errorf("restore disk space below reserve: available=%d reserve=%d", available, w.minFree)
			}
			w.remaining = margin
		}
		size := len(p)
		if w.minFree > 0 {
			size = min(size, w.remaining)
		}
		if w.budget != nil {
			if err := w.budget.reserve(w.name, int64(size)); err != nil {
				return written, err
			}
		}
		n, err := w.file.Write(p[:size])
		if w.budget != nil && n < size {
			w.budget.refund(w.name, int64(size-n))
		}
		written += n
		p = p[n:]
		w.remaining -= n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}
