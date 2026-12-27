package restore

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"uuid"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

type restoreDownload struct {
	entry        *strata.File
	path, target string
	decompressed bool
	err          error
	done         chan struct{}
}

type restoreDownloads struct {
	jobs  <-chan *restoreDownload
	done  <-chan error
	slots chan struct{}
}

func (s *Service) startDownloads(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	criteria strata.Filter,
	cfg Config,
	session *restoreSession,
) restoreDownloads {
	jobs := make(chan *restoreDownload)
	unordered := cfg.Mode == ModeLatest
	ordered := make(chan *restoreDownload, cfg.Workers*2)
	slots := make(chan struct{}, cfg.Workers*2)
	var workers sync.WaitGroup
	for range cfg.Workers {
		workers.Go(func() {
			for job := range jobs {
				job.err = s.download(ctx, session, job, cfg)
				close(job.done)
				if unordered {
					// Emit independent ModeLatest jobs as soon as they finish to eliminate head-of-line blocking.
					ordered <- job
				}
			}
		})
	}
	done := make(chan error, 1)
	go func() {
		lastSkipped := ""
		err := s.walkEntries(ctx, criteria, cfg.Mode, func(entry *strata.File) error {
			target, err := restorePath(entry, cfg.Mode, cfg.Decompress)
			if err != nil {
				cancel(err)
				return err
			}
			if cfg.Existing == existingSkip {
				if _, err := session.root.Lstat(target); err == nil {
					if lastSkipped != target {
						session.skipped.Add(1)
						lastSkipped = target
						if err := session.notify(target, FileSkipped); err != nil {
							cancel(err)
							return err
						}
					}
					return nil
				} else if !errors.Is(err, os.ErrNotExist) {
					cancel(err)
					return err
				}
			}
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return context.Cause(ctx)
			}
			copy := *entry
			job := &restoreDownload{entry: &copy, path: uuid.NewV7().String(), target: target, done: make(chan struct{})}
			select {
			case jobs <- job:
			case <-ctx.Done():
				<-slots
				return context.Cause(ctx)
			}
			// The consumer owns dispatched jobs even during cancellation, and drains them.
			if !unordered {
				ordered <- job
			}
			return nil
		})
		close(jobs)
		workers.Wait()
		close(ordered)
		done <- err
	}()
	return restoreDownloads{jobs: ordered, done: done, slots: slots}
}

func (s *Service) download(ctx context.Context, session *restoreSession, job *restoreDownload, cfg Config) error {
	file, err := session.work.OpenFile(job.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	fileCtx := ctx
	cancel := func() {}
	if cfg.Timeout > 0 {
		fileCtx, cancel = context.WithTimeout(ctx, cfg.Timeout)
	}
	defer cancel()
	writer := &spaceWriter{ctx: fileCtx, file: file, minFree: cfg.MinFreeBytes, diskSpace: cfg.DiskSpace, budget: &session.budget, name: job.path}
	bufWriter := bufio.NewWriterSize(writer, 256<<10)
	if cfg.Mode == ModeLatest && cfg.Decompress && job.entry.Object.Compressed {
		err = s.downloadDecompressed(fileCtx, job.entry.Object.Key, bufWriter)
		if err == nil {
			job.decompressed = true
		}
	} else {
		err = s.storage.Get(fileCtx, job.entry.Object.Key, bufWriter)
	}
	if err == nil {
		err = bufWriter.Flush()
	}
	// Intermediate ModeMerge temp files are merged into a final fsynced output
	// and then deleted; only ModeLatest downloaded files need per-download fsync.
	if err == nil && session.durable && cfg.Mode == ModeLatest {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

func (s *Service) downloadDecompressed(ctx context.Context, key string, dst io.Writer) error {
	pr, pw := io.Pipe()
	getErrCh := make(chan error, 1)
	go func() {
		err := s.storage.Get(ctx, key, pw)
		_ = pw.CloseWithError(err)
		getErrCh <- err
	}()
	decoder, err := content.BorrowDecoder(strata.ContextReader(ctx, pr))
	if err != nil {
		_ = pr.CloseWithError(err)
		return errors.Join(err, <-getErrCh)
	}
	_, copyErr := io.Copy(dst, strata.ContextReader(ctx, decoder))
	if copyErr != nil {
		_ = pr.CloseWithError(copyErr)
	}
	content.ReturnDecoder(decoder)
	_ = pr.Close()
	getErr := <-getErrCh
	if copyErr != nil {
		return copyErr
	}
	return getErr
}
