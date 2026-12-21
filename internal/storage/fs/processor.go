package fs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
	"golang.org/x/sys/unix"
)

type Processor struct{ locker *FileLocker }

type sourceSnapshot struct {
	info    os.FileInfo
	size    int64
	modTime int64
}

func NewProcessor(locker *FileLocker) *Processor { return &Processor{locker: locker} }

func (processor *Processor) Process(
	ctx context.Context,
	plan *strata.ArchivePlan,
	releaseLock func(),
) (*strata.PreparedArchive, error) {
	if plan == nil || plan.File == nil {
		if releaseLock != nil {
			releaseLock()
		}
		return nil, strata.ErrInvalidInput
	}
	file := plan.File
	if releaseLock == nil {
		if err := processor.locker.TryLock(file.SourcePath); err != nil {
			return nil, strata.ErrFileLocked
		}
		releaseLock = func() {
			processor.locker.Unlock(file.SourcePath)
		}
	}

	source, err := os.Open(file.SourcePath)
	if err != nil {
		releaseLock()
		return nil, err
	}
	release := releaseLock
	var releaseOnce sync.Once
	releaseAll := func() {
		releaseOnce.Do(func() {
			_ = source.Close()
			release()
		})
	}

	var raw unix.Statx_t
	if err := unix.Statx(int(source.Fd()), "", unix.AT_EMPTY_PATH, unix.STATX_BASIC_STATS|unix.STATX_BTIME, &raw); err != nil {
		releaseAll()
		return nil, err
	}
	stat := fileStatFromStatx(raw)
	info, err := source.Stat()
	if err != nil {
		releaseAll()
		return nil, err
	}
	pathInfo, err := os.Lstat(file.SourcePath)
	if err != nil || !os.SameFile(info, pathInfo) {
		releaseAll()
		return nil, strata.ErrFileChanged
	}
	file.Metadata = strata.FileMetadata{
		Size:       stat.Size,
		BirthTime:  stat.BirthTime,
		ModifyTime: stat.ModifyTime,
		ChangeTime: stat.ChangeTime,
		AccessTime: stat.AccessTime,
	}

	fingerprint, err := fingerprintReader(source, file.SourcePath, stat)
	if err != nil {
		releaseAll()
		return nil, err
	}
	if _, err := source.Seek(0, 0); err != nil {
		releaseAll()
		return nil, fmt.Errorf("rewind source file: %w", err)
	}

	compressed := plan.Compressed

	log.Debug("Prepared file for push",
		"file", file.SourcePath,
		"name", file.Name,
		"fingerprint", fingerprint,
		"size", file.Metadata.Size,
		"compressed", compressed,
	)

	return &strata.PreparedArchive{
		OriginalFile: file,
		Entry: strata.File{
			MachineID:    file.MachineID,
			SourceName:   file.SourceName,
			DisplayGroup: file.DisplayGroup,
			Name:         file.Name,
			Fingerprint:  fingerprint,
			Metadata:     file.Metadata,
		},
		Compressed:       compressed,
		CompressionLevel: plan.CompressionLevel,
		Delete:           plan.DeleteSource,
		Source: &localSource{
			File:     source,
			path:     file.SourcePath,
			release:  release,
			snapshot: sourceSnapshot{info: info, size: info.Size(), modTime: info.ModTime().UnixNano()},
		},
	}, nil
}

type localSource struct {
	*os.File
	path     string
	snapshot sourceSnapshot
	release  func()
	once     sync.Once
	closeErr error
}

func (s *localSource) Close() error {
	s.once.Do(func() {
		s.closeErr = s.File.Close()
		if s.release != nil {
			s.release()
		}
	})
	return s.closeErr
}

// PreparedSource requires the handle captured by Processor.Process; reopening
// the path would discard the prepared file's identity and mutation snapshot.
func PreparedSource(file *strata.PreparedArchive) (strata.SourceHandle, error) {
	if file == nil || file.OriginalFile == nil || file.Source == nil {
		return nil, fmt.Errorf("%w: prepared archive requires an owned source handle", strata.ErrInvalidInput)
	}
	return file.Source, nil
}

func (s *localSource) Unchanged() (bool, error) {
	info, err := s.File.Stat()
	if err != nil {
		return false, err
	}
	current, err := os.Lstat(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	unchanged := current.Mode().IsRegular() &&
		os.SameFile(s.snapshot.info, info) &&
		os.SameFile(info, current) &&
		info.Size() == s.snapshot.size &&
		info.ModTime().UnixNano() == s.snapshot.modTime
	return unchanged, nil
}

func (p *Processor) RemoveSource(ctx context.Context, file *strata.PreparedArchive) strata.ReclaimResult {
	return SourceReclaimer{}.RemoveSource(ctx, file)
}
