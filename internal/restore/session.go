package restore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"uuid"

	"github.com/kochabx/strata/internal/strata"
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
	syncedDirs map[string]struct{}
	budget     tempBudget
}

func newRestoreSession(output string, durable bool) (*restoreSession, error) {
	var existingRoot string
	if durable {
		existingRoot = deepestExistingDir(output)
	}
	if err := os.MkdirAll(output, 0755); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(output)
	if err != nil {
		return nil, err
	}
	session := &restoreSession{
		root:       root,
		workName:   ".strata-restore-" + uuid.NewV7().String(),
		durable:    durable,
		syncedDirs: make(map[string]struct{}),
	}
	if session.durable {
		if err := syncOutputParents(output, existingRoot); err != nil {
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
	if job.decompressed || !cfg.Decompress || !job.entry.Object.Compressed {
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
	var synced map[string]struct{}
	if s.durable {
		synced = s.syncedDirs
	}
	if err := output.commit(ctx, s.root, s.workName, policy, s.durable, synced); err != nil {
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
func (s *restoreSession) notify(path, outcome string) error {
	if s.onFile == nil {
		return nil
	}
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	return s.onFile(FileResult{Path: filepath.Join(s.output, path), Outcome: outcome})
}

func (s *restoreSession) removeTemp(name string) error {
	err := removeRestoreTemp(s.work, name)
	if err == nil {
		s.budget.release(name)
	}
	return err
}

// Object keys are opaque storage addresses and never determine local names.
func restorePath(entry *strata.File, mode Mode, decompress bool) (string, error) {
	if err := strata.ValidateArchivePath(entry.Name); err != nil {
		return "", err
	}
	if entry.SourceName != "" {
		if err := strata.ValidateSourceName(entry.SourceName); err != nil {
			return "", err
		}
	}
	name := filepath.Join(entry.SourceName, entry.Name)
	if mode == ModeLatest && !decompress && entry.Object.Compressed {
		name += ".zst"
	}
	if !filepath.IsLocal(name) || strings.Contains(name, "\\") {
		return "", fmt.Errorf("%w: unsafe restore path", strata.ErrInvalidInput)
	}
	return name, nil
}

type restoreMergeGroup struct {
	identity strata.FileIdentity
	output   *restoreOutput
}

type restoreMerger struct {
	ctx     context.Context
	session *restoreSession
	cfg     Config
	current *restoreMergeGroup
}

func (m *restoreMerger) consume(job *restoreDownload) error {
	var previous error
	identity := job.entry.FileIdentity()
	if m.current == nil || m.current.identity != identity {
		previous = m.flush(false)
		m.current = &restoreMergeGroup{identity: identity}
		output, err := newRestoreOutput(m.ctx, m.session.work, job.target, m.cfg.MinFreeBytes, m.cfg.DiskSpace, &m.session.budget)
		if err != nil {
			return errors.Join(previous, job.err, err)
		}
		m.current.output = output
	}
	output := m.current.output
	if job.err != nil {
		if output != nil {
			output.failed = true
		}
		return errors.Join(previous, job.err)
	}
	// A group whose output could not be opened stays failed until the next identity.
	if output == nil || output.failed {
		return previous
	}
	if err := output.copy(m.ctx, m.session.work, job, m.cfg.Decompress, true); err != nil {
		output.failed = true
		return errors.Join(previous, err)
	}
	return previous
}

func (m *restoreMerger) flush(incomplete bool) (result error) {
	group := m.current
	m.current = nil
	if group == nil || group.output == nil {
		return nil
	}
	output := group.output
	defer func() { result = errors.Join(result, output.discard(m.session.work)) }()
	if incomplete {
		output.failed = true
	}
	return m.session.commit(m.ctx, output, m.cfg.Existing)
}

// tempBudget accounts for all in-flight files in one restore session.
// Reserve before writing so concurrent downloads cannot overshoot the limit.
type tempBudget struct {
	mu    sync.Mutex
	limit int64
	used  int64
	files map[string]int64
}

func (b *tempBudget) reserve(name string, size int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > 0 && size > b.limit-b.used {
		return fmt.Errorf("restore temporary space limit exceeded: used=%d requested=%d limit=%d", b.used, size, b.limit)
	}
	if b.files == nil {
		b.files = make(map[string]int64)
	}
	b.files[name] += size
	b.used += size
	return nil
}

func (b *tempBudget) refund(name string, size int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.files[name] -= size
	b.used -= size
}

func (b *tempBudget) release(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= b.files[name]
	delete(b.files, name)
}
