package restore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/kochabx/strata/internal/pipeline"
	"github.com/kochabx/strata/internal/strata"
)

// ArchiveHistoryReader visits committed records grouped by source and name,
// ordered by birth time and ID within each group across producer machines.
type ArchiveHistoryReader interface {
	Walk(context.Context, strata.Filter, func(*strata.File) error) error
}

// ArchiveRestoreReader returns selected latest versions directly from storage.
type ArchiveRestoreReader interface {
	ArchiveHistoryReader
	WalkLatest(context.Context, strata.Filter, func(*strata.File) error) error
}

type ObjectReader interface {
	Get(context.Context, string, io.Writer) error
}

// DiskSpace reads available bytes on an already-open output file's filesystem.
type DiskSpace func(*os.File) (uint64, error)

type Mode = strata.RestoreMode

const (
	ModeLatest Mode = strata.RestoreModeLatest
	ModeMerge  Mode = strata.RestoreModeMerge
)

type Service struct {
	config  Config
	repo    ArchiveRestoreReader
	storage ObjectReader
	tasks   *pipeline.TaskGroup
}

type Command struct {
	Criteria   strata.Filter
	Mode       Mode
	Decompress *bool
	OnFile     func(FileResult) error
}

const (
	FileRestored = "restored"
	FileSkipped  = "skipped"

	existingFail      = "fail"
	existingOverwrite = "overwrite"
	existingSkip      = "skip"
)

type FileResult struct {
	Path    string `json:"path"`
	Outcome string `json:"outcome"`
}

type Config struct {
	DiskSpace    DiskSpace
	Durable      bool
	Mode         Mode
	MinFreeBytes int64
	MaxTempBytes int64
	Decompress   bool
	Workers      int
	Timeout      time.Duration
	Output       string
	Existing     string // overwrite (default), fail, or skip
}

func NewService(cfg Config, repo ArchiveRestoreReader, storage ObjectReader) (*Service, error) {
	if repo == nil || storage == nil {
		return nil, errors.New("restore: nil repository or storage")
	}
	cfg, err := normalizeRestoreConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Service{config: cfg, repo: repo, storage: storage, tasks: pipeline.NewTaskGroup()}, nil
}

// Result counts committed output files, including one file per merge group.
type Result struct {
	Restored  int64  `json:"restored"`
	Skipped   int64  `json:"skipped"`
	Output    string `json:"output"`
	Mode      Mode   `json:"mode"`
	ElapsedMS int64  `json:"elapsedMs"`
}

func (s *Service) Restore(ctx context.Context, command *Command) error {
	_, err := s.RestoreWithResult(ctx, command)
	return err
}

func (s *Service) RestoreWithResult(ctx context.Context, command *Command) (summary Result, result error) {
	started := time.Now()
	defer func() { summary.ElapsedMS = time.Since(started).Milliseconds() }()

	if command == nil {
		return summary, fmt.Errorf("%w: restore request is nil", strata.ErrInvalidInput)
	}
	cfg := s.config
	if command.Mode != "" {
		cfg.Mode = command.Mode
	}
	if command.Decompress != nil {
		cfg.Decompress = *command.Decompress
	}
	cfg, err := normalizeRestoreConfig(cfg)
	if err != nil {
		return summary, err
	}
	summary.Mode = cfg.Mode
	summary.Output = cfg.Output
	err = s.restore(ctx, command.Criteria, cfg, &summary, command.OnFile)
	return summary, err
}

func (s *Service) restore(
	ctx context.Context,
	criteria strata.Filter,
	cfg Config,
	summary *Result,
	onFile func(FileResult) error,
) (result error) {
	if err := criteria.Validate(); err != nil {
		return err
	}
	if !criteria.HasCriteria() {
		return fmt.Errorf("%w: restore requires a filter", strata.ErrInvalidInput)
	}
	finish, ok := s.tasks.Start()
	if !ok {
		return context.Canceled
	}
	defer finish()
	ctx, stop := s.tasks.Context(ctx)
	defer stop()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	session, err := newRestoreSession(cfg.Output, cfg.Durable)
	if err != nil {
		return err
	}
	session.budget.limit = cfg.MaxTempBytes
	session.onFile = onFile
	session.output = cfg.Output
	defer func() {
		result = errors.Join(result, session.Close())
		summary.Restored = session.restored
		summary.Skipped = session.skipped.Load()
	}()
	downloads := s.startDownloads(ctx, cancel, criteria, cfg, session)
	errs := &pipeline.Errors{}
	var merger *restoreMerger
	if cfg.Mode == ModeMerge {
		merger = &restoreMerger{ctx: ctx, session: session, cfg: cfg}
	}
	for job := range downloads.jobs {
		<-job.done
		if merger != nil {
			errs.Add(merger.consume(job))
		} else {
			errs.Add(session.writeSingle(ctx, job, cfg))
		}
		errs.Add(session.removeTemp(job.path))
		<-downloads.slots
	}
	scanErr := <-downloads.done
	errs.Add(scanErr)
	if merger != nil {
		errs.Add(merger.flush(scanErr != nil))
	}
	if cause := context.Cause(ctx); cause != nil {
		return errors.Join(cause, errs.Err())
	}
	return errs.Err()
}

func (s *Service) walkEntries(
	ctx context.Context,
	criteria strata.Filter,
	mode Mode,
	visit func(*strata.File) error,
) error {
	if mode == ModeLatest {
		return s.repo.WalkLatest(ctx, criteria, visit)
	}
	return s.repo.Walk(ctx, criteria, visit)
}

func (s *Service) Close() {
	s.tasks.Shutdown()
	s.tasks.Wait()
}

func (s *Service) Stop(ctx context.Context) error {
	s.tasks.Shutdown()
	return s.tasks.WaitContext(ctx)
}

func normalizeRestoreConfig(cfg Config) (Config, error) {
	if cfg.Workers < 0 || cfg.Timeout < 0 {
		return cfg, fmt.Errorf("%w: restore execution limits must be non-negative", strata.ErrInvalidInput)
	}
	if cfg.Workers == 0 {
		cfg.Workers = 1
	}
	if cfg.MaxTempBytes < 0 {
		return cfg, fmt.Errorf("%w: restore maxTempBytes must be non-negative", strata.ErrInvalidInput)
	}
	if cfg.MinFreeBytes > 0 && cfg.DiskSpace == nil {
		return cfg, fmt.Errorf("restore disk space reader is required")
	}
	if cfg.MinFreeBytes < 0 {
		return cfg, fmt.Errorf("%w: restore minFreeBytes must be non-negative", strata.ErrInvalidInput)
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeLatest
	}
	if cfg.Mode != ModeLatest && cfg.Mode != ModeMerge {
		return cfg, fmt.Errorf("%w: restore mode must be latest or merge", strata.ErrInvalidInput)
	}
	if cfg.Existing == "" {
		cfg.Existing = existingOverwrite
	}
	if cfg.Existing != existingFail && cfg.Existing != existingOverwrite && cfg.Existing != existingSkip {
		return cfg, fmt.Errorf("%w: restore existing must be fail, overwrite or skip", strata.ErrInvalidInput)
	}
	return cfg, nil
}
