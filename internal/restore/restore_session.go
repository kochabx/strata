package restore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"uuid"
)

type restoreSession struct {
	root, work *os.Root
	workName   string
	restored   int64
	skipped    atomic.Int64
	output     string
	onFile     func(FileResult) error
	notifyMu   sync.Mutex
	durable    bool
	budget     tempBudget
}

func newRestoreSession(output string, durable bool) (*restoreSession, error) {
	if err := os.MkdirAll(output, 0755); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(output)
	if err != nil {
		return nil, err
	}
	session := &restoreSession{root: root, workName: ".strata-restore-" + uuid.NewV7().String()}
	session.durable = durable
	if session.durable {
		if err := syncOutputParents(output); err != nil {
			return nil, errors.Join(err, root.Close())
		}
	}
	if err := root.Mkdir(session.workName, 0700); err != nil {
		return nil, errors.Join(err, root.Close())
	}
	session.work, err = root.OpenRoot(session.workName)
	if err != nil {
		return nil, errors.Join(err, root.RemoveAll(session.workName), root.Close())
	}
	return session, nil
}

func (s *restoreSession) Close() error {
	return errors.Join(s.work.Close(), s.root.RemoveAll(s.workName), s.root.Close())
}

func removeRestoreTemp(work *os.Root, name string) error {
	err := work.Remove(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// Every non-merge job has its own output; no history can be appended implicitly.
func (s *restoreSession) writeSingle(ctx context.Context, job *restoreDownload, cfg Config) (result error) {
	if job.err != nil {
		return job.err
	}
	if !cfg.Decompress || !job.entry.Object.Compressed {
		raw := &restoreOutput{target: job.target, name: job.path}
		return s.commit(ctx, raw, cfg.Existing)
	}
	output, err := newRestoreOutput(ctx, s.work, job.target, cfg.MinFreeBytes, cfg.DiskSpace, &s.budget)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, output.discard(s.work)) }()
	if err := output.copy(ctx, s.work, job, true, false); err != nil {
		return err
	}
	return s.commit(ctx, output, cfg.Existing)
}

func (s *restoreSession) commit(ctx context.Context, output *restoreOutput, policy string) error {
	if err := output.commit(ctx, s.root, s.workName, policy, s.durable); err != nil {
		return err
	}
	if !output.failed && !output.skipped {
		s.budget.release(output.name)
	}
	if output.skipped {
		s.skipped.Add(1)
		return s.notify(output.target, FileSkipped)
	}
	if !output.failed {
		s.restored++
		return s.notify(output.target, FileRestored)
	}
	return nil
}

// Scanning and committing may report concurrently; serialize output callbacks.
func (s *restoreSession) notify(target, outcome string) error {
	if s.onFile == nil {
		return nil
	}
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	return s.onFile(FileResult{Path: filepath.Join(s.output, target), Outcome: outcome})
}

func (s *restoreSession) removeTemp(name string) error {
	if err := removeRestoreTemp(s.work, name); err != nil {
		return err
	}
	s.budget.release(name)
	return nil
}
