package fs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

type ScannerConfig struct {
	IgnorePatterns   []string
	IgnoreExtensions []string
	ChannelBuffer    int
}

type Scanner struct {
	config       ScannerConfig
	ignoreFilter *IgnoreFilter
	ignoreErr    error
	locker       *FileLocker
	machineID    string
	machineIDErr error
	now          func() time.Time
}

type ScannerOption func(*Scanner)

func WithScannerClock(now func() time.Time) ScannerOption {
	return func(scanner *Scanner) {
		if now != nil {
			scanner.now = now
		}
	}
}

func NewScanner(cfg ScannerConfig, locker *FileLocker, options ...ScannerOption) *Scanner {
	machineID, err := MachineID()
	ignoreFilter, ignoreErr := NewIgnoreFilter(cfg.IgnorePatterns, cfg.IgnoreExtensions)
	scanner := &Scanner{
		config:       cfg,
		ignoreFilter: ignoreFilter,
		ignoreErr:    ignoreErr,
		locker:       locker,
		machineID:    machineID,
		machineIDErr: err,
		now:          time.Now,
	}
	for _, option := range options {
		option(scanner)
	}
	return scanner
}

// Discover discovers files using a streaming channel and respects ctx cancellation.
func (s *Scanner) Discover(ctx context.Context, filter *strata.DiscoveryFilter) strata.FileStream {
	fileCh := make(chan *strata.LockedFile, max(s.config.ChannelBuffer, 1))
	done := make(chan error, 1)

	go func() {
		defer close(fileCh)

		if s.ignoreErr != nil {
			done <- s.ignoreErr
			return
		}

		base := filter.Root
		if base == "" {
			base = filter.Path
		}

		err := filepath.WalkDir(filter.Path, func(path string, d os.DirEntry, walkErr error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if walkErr != nil {
				if path != filter.Path && errors.Is(walkErr, os.ErrNotExist) {
					return nil
				}
				if d != nil && d.IsDir() {
					log.Warn("Skipping unreadable directory during scan", "path", path, "error", walkErr)
					return filepath.SkipDir
				}
				return fmt.Errorf("walk %s: %w", path, walkErr)
			}
			if path != filter.Path && s.ignoreFilter.ShouldIgnore(path) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if d.IsDir() || !d.Type().IsRegular() {
				return nil
			}

			// Evaluate eligibility before acquiring the global FileLocker write mutex
			// so young/active files do not cause lock-table churn.
			fileEntry, err := s.CreateFileEntry(base, path)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return fmt.Errorf("create file entry %s: %w", path, err)
			}
			if filter.Configure != nil {
				filter.Configure(fileEntry)
			}
			reclaimCandidate := filter.IncludeUnqualified != nil && filter.IncludeUnqualified(fileEntry)
			if !reclaimCandidate && filter.EnforceTimeConstraints.CreationAge && !s.meetsMinimumCreationAge(fileEntry, filter.MinAge) {
				return nil
			}
			if !reclaimCandidate && filter.EnforceTimeConstraints.ModificationAge && !s.meetsMinimumModificationAge(fileEntry, filter.MinIdle) {
				return nil
			}

			if err := s.locker.TryLock(path); err != nil {
				return nil
			}
			locked := NewLockedFile(fileEntry, s.locker, path)

			select {
			case fileCh <- locked:
			case <-ctx.Done():
				locked.Release()
				return ctx.Err()
			}

			return nil
		})

		if err != nil && ctx.Err() == nil {
			done <- fmt.Errorf("scan %s: %w", filter.Path, err)
			return
		}
		done <- nil
	}()

	return strata.NewFileStream(fileCh, func() error {
		return <-done
	})
}

// CreateFileEntry creates an archive entry from a path relative to the scan root.
func (s *Scanner) CreateFileEntry(base, path string) (*strata.SourceFile, error) {
	if s.machineIDErr != nil {
		return nil, s.machineIDErr
	}

	relPath, err := filepath.Rel(base, path)
	if err != nil {
		return nil, fmt.Errorf("failed to compute relative path for %s: %w", path, err)
	}

	// A file source uses its basename; a directory source preserves relative paths.
	if relPath == "." {
		relPath = filepath.Base(path)
	}

	if !filepath.IsLocal(relPath) {
		return nil, fmt.Errorf("file %s is outside scan root %s", path, base)
	}
	name := filepath.ToSlash(relPath)

	stat, err := Stat(path)
	if err != nil {
		return nil, fmt.Errorf("failed to get file stats for %s: %w", path, err)
	}

	return &strata.SourceFile{
		MachineID:  s.machineID,
		Name:       name,
		SourcePath: path,
		Metadata: strata.FileMetadata{
			Size:       stat.Size,
			BirthTime:  stat.BirthTime,
			ModifyTime: stat.ModifyTime,
			ChangeTime: stat.ChangeTime,
			AccessTime: stat.AccessTime,
		},
	}, nil
}

// meetsMinimumCreationAge reports whether the file is old enough to be discovered.
func (s *Scanner) meetsMinimumCreationAge(file *strata.SourceFile, minAge time.Duration) bool {
	return !time.Unix(file.Metadata.BirthTime, 0).After(s.now().Add(-minAge))
}

// meetsMinimumModificationAge reports whether the file has remained unchanged long enough to push.
func (s *Scanner) meetsMinimumModificationAge(file *strata.SourceFile, minAge time.Duration) bool {
	return !time.Unix(file.Metadata.ModifyTime, 0).After(s.now().Add(-minAge))
}

// ValidatePaths checks local filesystem properties without embedding I/O in domain rules.
func (s *Scanner) ValidatePaths(roots []string) error {
	resolved := make([]string, 0, len(roots))
	for _, root := range roots {
		info, err := os.Lstat(root)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil {
			if !info.IsDir() && !info.Mode().IsRegular() {
				return fmt.Errorf("%w: source path must be a regular file or directory", strata.ErrInvalidInput)
			}
			root, err = filepath.EvalSymlinks(root)
			if err != nil {
				return err
			}
		}
		for _, other := range resolved {
			if strata.RootContains(other, root) || strata.RootContains(root, other) {
				return fmt.Errorf("%w: overlapping source paths %q and %q", strata.ErrInvalidInput, other, root)
			}
		}
		resolved = append(resolved, root)
	}
	return nil
}
