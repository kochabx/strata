package restore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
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
	if decompress {
		if job.entry.Object.Compressed {
			decoder, err := content.NewDecoder(strata.ContextReader(ctx, file))
			if err != nil {
				return err
			}
			defer decoder.Close()
			reader = decoder
		}
		if join && o.hasData && o.last != '\n' {
			if _, err := o.Write([]byte{'\n'}); err != nil {
				return err
			}
		}
	}
	_, err = io.Copy(o, strata.ContextReader(ctx, reader))
	return err
}

func (o *restoreOutput) commit(ctx context.Context, root *os.Root, workName, policy string, durable bool) error {
	if o.file != nil {
		err := o.file.Close()
		o.file = nil
		if err != nil {
			return err
		}
	}
	if o.failed {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.MkdirAll(filepath.Dir(o.target), 0755); err != nil {
		return err
	}
	source := filepath.Join(workName, o.name)
	syncCommit := durable
	if syncCommit {
		file, err := root.OpenFile(source, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		if err := errors.Join(file.Sync(), file.Close()); err != nil {
			return err
		}
	}
	if policy == existingOverwrite {
		if err := root.Rename(source, o.target); err != nil {
			return err
		}
		if syncCommit {
			return syncRestoreDirectories(root, o.target, workName)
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
	if syncCommit {
		return syncRestoreDirectories(root, o.target, workName)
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
func syncRestoreDirectories(root *os.Root, target, workName string) error {
	for dir := filepath.Dir(target); ; dir = filepath.Dir(dir) {
		if err := syncRootDirectory(root, dir); err != nil {
			return err
		}
		if dir == "." {
			break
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

func syncOutputParents(output string) error {
	path, err := filepath.Abs(output)
	if err != nil {
		return err
	}
	for {
		dir, err := os.Open(path)
		if err != nil {
			return err
		}
		if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
			return err
		}
		parent := filepath.Dir(path)
		if parent == path {
			return nil
		}
		path = parent
	}
}
