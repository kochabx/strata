package restore

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/kochabx/strata/internal/strata"
)

type ObjectThawer interface {
	ThawStatus(context.Context, string) (strata.ThawStatus, error)
	Thaw(context.Context, string, strata.ThawOptions) (strata.ThawStatus, error)
}

type ThawCommand struct {
	Criteria   strata.Filter
	Mode       strata.RestoreMode
	Workers    int
	StatusOnly bool
	Options    strata.ThawOptions
}

func (c ThawCommand) Validate() error {
	if err := c.Criteria.Validate(); err != nil {
		return err
	}
	if !c.Criteria.HasCriteria() {
		return fmt.Errorf("%w: thaw requires a filter", strata.ErrInvalidInput)
	}
	if c.Workers < 0 || c.Workers > 64 {
		return fmt.Errorf("%w: thaw workers must be between 1 and 64", strata.ErrInvalidInput)
	}
	if c.Mode != "" && c.Mode != strata.RestoreModeLatest && c.Mode != strata.RestoreModeMerge {
		return fmt.Errorf("%w: mode must be latest or merge", strata.ErrInvalidInput)
	}
	if !c.StatusOnly {
		return c.Options.Validate()
	}
	return nil
}

type ThawResult struct {
	ArchiveID int64             `json:"archiveId"`
	Source    string            `json:"source"`
	Name      string            `json:"name"`
	Key       string            `json:"key"`
	Status    strata.ThawStatus `json:"status"`
	Error     string            `json:"error,omitzero"`
}

// Thaw streams results and continues past per-object errors. Selection matches pull.
func Thaw(
	ctx context.Context,
	repo ArchiveRestoreReader,
	store ObjectThawer,
	command ThawCommand,
	emit func(ThawResult) error,
) error {
	if err := command.Validate(); err != nil {
		return err
	}
	if command.Mode == "" {
		command.Mode = strata.RestoreModeLatest
	}
	workers := command.Workers
	if workers == 0 {
		workers = 4
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	entries := make(chan *strata.File, workers)
	results := make(chan ThawResult, workers)
	scanDone := make(chan error, 1)
	go func() {
		defer close(entries)
		walk := repo.Walk
		if command.Mode == strata.RestoreModeLatest {
			walk = repo.WalkLatest
		}
		scanDone <- walk(workCtx, command.Criteria, func(entry *strata.File) error {
			copy := *entry
			select {
			case entries <- &copy:
				return nil
			case <-workCtx.Done():
				return workCtx.Err()
			}
		})
	}()
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for entry := range entries {
				if workCtx.Err() != nil {
					return
				}
				result := ThawResult{ArchiveID: entry.ID, Source: entry.SourceName, Name: entry.Name, Key: entry.Object.Key}
				var err error
				if command.StatusOnly {
					result.Status, err = store.ThawStatus(workCtx, entry.Object.Key)
				} else {
					result.Status, err = store.Thaw(workCtx, entry.Object.Key, command.Options)
				}
				if err != nil {
					result.Error = err.Error()
				}
				select {
				case results <- result:
				case <-workCtx.Done():
					return
				}
			}
		})
	}
	go func() {
		wg.Wait()
		close(results)
	}()
	failures := 0
	var outputErr error
	for result := range results {
		if result.Error != "" {
			failures++
		}
		if outputErr == nil {
			outputErr = emit(result)
			if outputErr != nil {
				cancel()
			}
		}
	}
	scanErr := <-scanDone
	if outputErr != nil && errors.Is(scanErr, context.Canceled) {
		scanErr = nil
	}
	err := errors.Join(scanErr, outputErr, ctx.Err())
	if failures > 0 {
		err = errors.Join(err, fmt.Errorf("thaw failed for %d object(s); see result errors", failures))
	}
	return err
}
