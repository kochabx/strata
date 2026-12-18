package restore

import (
	"context"
	"errors"
	"fmt"

	"github.com/kochabx/strata/internal/strata"
)

type ObjectInspector interface {
	Inspect(context.Context, string) (strata.ObjectObservation, error)
}

type ObjectObservationWriter interface {
	RecordObjectObservation(context.Context, int64, string, strata.ObjectObservation) (strata.ObjectObservation, error)
}

type VerifyResult struct {
	ID          int64                    `json:"archiveId"`
	Source      string                   `json:"source"`
	Name        string                   `json:"name"`
	Key         string                   `json:"key"`
	Observation strata.ObjectObservation `json:"observation"`
	Error       string                   `json:"error,omitzero"`
}

func Verify(
	ctx context.Context,
	repo ArchiveHistoryReader,
	writer ObjectObservationWriter,
	storage ObjectInspector,
	criteria strata.Filter,
	emit func(VerifyResult) error,
) error {
	if err := criteria.Validate(); err != nil {
		return err
	}
	if !criteria.HasCriteria() {
		return fmt.Errorf("%w: verify requires a filter", strata.ErrInvalidInput)
	}
	failures := 0
	err := repo.Walk(ctx, criteria, func(entry *strata.File) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		result := VerifyResult{ID: entry.ID, Source: entry.SourceName, Name: entry.Name, Key: entry.Object.Key}
		observation, err := storage.Inspect(ctx, entry.Object.Key)
		if err == nil {
			observation, err = writer.RecordObjectObservation(ctx, entry.ID, entry.Object.Key, observation)
		}
		result.Observation = observation
		if err != nil {
			failures++
			result.Error = err.Error()
		}
		return emit(result)
	})
	if failures > 0 {
		err = errors.Join(err, fmt.Errorf("verification failed for %d object(s)", failures))
	}
	return errors.Join(err, ctx.Err())
}
