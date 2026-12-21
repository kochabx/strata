package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/kochabx/strata/internal/strata"
)

type VerifyResult struct {
	ID          int64                    `json:"archiveId"`
	Source      string                   `json:"source"`
	Name        string                   `json:"name"`
	Key         string                   `json:"key"`
	Observation strata.ObjectObservation `json:"observation"`
	Error       string                   `json:"error,omitzero"`
}

const (
	verifyWorkers   = 8
	verifyBatchSize = 64
)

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
	type verifyItem struct {
		entry       *strata.File
		observation strata.ObjectObservation
		err         error
		done        chan struct{}
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan *verifyItem, verifyWorkers*2)
	ordered := make(chan *verifyItem, verifyBatchSize)
	var wg sync.WaitGroup
	for range verifyWorkers {
		wg.Go(func() {
			for item := range jobs {
				if workCtx.Err() != nil {
					item.err = workCtx.Err()
					close(item.done)
					continue
				}
				item.observation, item.err = storage.Inspect(workCtx, item.entry.Object.Key)
				close(item.done)
			}
		})
	}

	walkDone := make(chan error, 1)
	go func() {
		defer func() {
			close(jobs)
			wg.Wait()
			close(ordered)
		}()
		walkDone <- repo.Walk(workCtx, criteria, func(entry *strata.File) error {
			copy := *entry
			item := &verifyItem{entry: &copy, done: make(chan struct{})}
			select {
			case jobs <- item:
			case <-workCtx.Done():
				return workCtx.Err()
			}
			select {
			case ordered <- item:
				return nil
			case <-workCtx.Done():
				return workCtx.Err()
			}
		})
	}()

	batchWriter, hasBatch := writer.(ObjectObservationBatchWriter)
	failures := 0
	var emitErr error
	flushBatch := func(items []*verifyItem) {
		if len(items) == 0 || emitErr != nil {
			return
		}
		var okIndices []int
		var updates []strata.ObjectObservationUpdate
		for i, item := range items {
			if item.err == nil {
				okIndices = append(okIndices, i)
				updates = append(updates, strata.ObjectObservationUpdate{
					ID:          item.entry.ID,
					Key:         item.entry.Object.Key,
					Observation: item.observation,
				})
			}
		}
		if len(updates) > 0 {
			if hasBatch {
				observations, errs := batchWriter.BatchRecordObjectObservations(workCtx, updates)
				for idx, orig := range okIndices {
					if errs[idx] != nil {
						items[orig].err = errs[idx]
					} else {
						items[orig].observation = observations[idx]
					}
				}
			} else {
				for idx, orig := range okIndices {
					obs, err := writer.RecordObjectObservation(workCtx, updates[idx].ID, updates[idx].Key, updates[idx].Observation)
					if err != nil {
						items[orig].err = err
					} else {
						items[orig].observation = obs
					}
				}
			}
		}
		for _, item := range items {
			result := VerifyResult{
				ID:          item.entry.ID,
				Source:      item.entry.SourceName,
				Name:        item.entry.Name,
				Key:         item.entry.Object.Key,
				Observation: item.observation,
			}
			if item.err != nil {
				failures++
				result.Error = item.err.Error()
			}
			if err := emit(result); err != nil {
				emitErr = err
				cancel()
				return
			}
		}
	}

	batch := make([]*verifyItem, 0, verifyBatchSize)
	for item := range ordered {
		<-item.done
		if emitErr != nil {
			continue
		}
		batch = append(batch, item)
		if len(batch) == cap(batch) {
			flushBatch(batch)
			batch = batch[:0]
		}
	}
	flushBatch(batch)

	walkErr := <-walkDone
	if emitErr != nil && errors.Is(walkErr, context.Canceled) {
		walkErr = nil
	}
	err := errors.Join(walkErr, emitErr, ctx.Err())
	if failures > 0 {
		err = errors.Join(err, fmt.Errorf("verification failed for %d object(s)", failures))
	}
	return err
}
