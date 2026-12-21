package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kochabx/strata/internal/strata"
)

const recordObservationSQL = `
UPDATE archives
SET object_availability = CASE
        WHEN $1 = 'available' THEN 'available'
        WHEN object_expires_at <= $2 THEN 'expired'
        ELSE 'missing'
    END,
    object_checked_at = $2,
    object_expires_at = CASE WHEN $1 = 'available' THEN $3 ELSE object_expires_at END
WHERE id = $4 AND object_key = $5 AND state = $6
  AND (object_checked_at IS NULL OR object_checked_at <= $2)
RETURNING object_availability, object_checked_at, object_expires_at`

func (r *Repository) RecordObjectObservation(
	ctx context.Context,
	id int64,
	key string,
	observation strata.ObjectObservation,
) (strata.ObjectObservation, error) {
	observed := observation.Availability == strata.ObjectAvailable || observation.Availability == strata.ObjectMissing
	if observation.CheckedAt.IsZero() || !observed {
		return observation, strata.ErrInvalidInput
	}
	var (
		avail     string
		checkedAt time.Time
		expiresAt *time.Time
	)
	err := r.pool.QueryRow(ctx, recordObservationSQL,
		string(observation.Availability), observation.CheckedAt, observation.ExpiresAt,
		id, key, string(strata.ArchiveCommitted),
	).Scan(&avail, &checkedAt, &expiresAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return observation, strata.ErrFileChanged
		}
		return observation, queryError(ctx, err)
	}
	return strata.ObjectObservation{
		Availability: strata.ObjectAvailability(avail),
		CheckedAt:    checkedAt,
		ExpiresAt:    expiresAt,
	}, nil
}

// ObjectObservationUpdate pairs an archive target with its observed S3 state.
type ObjectObservationUpdate = strata.ObjectObservationUpdate

// BatchRecordObjectObservations applies observation updates in a single pgx.Batch.
func (r *Repository) BatchRecordObjectObservations(
	ctx context.Context,
	updates []ObjectObservationUpdate,
) ([]strata.ObjectObservation, []error) {
	results := make([]strata.ObjectObservation, len(updates))
	errs := make([]error, len(updates))
	if len(updates) == 0 {
		return results, errs
	}
	batch := &pgx.Batch{}
	indices := make([]int, 0, len(updates))
	for i, u := range updates {
		observed := u.Observation.Availability == strata.ObjectAvailable || u.Observation.Availability == strata.ObjectMissing
		if u.Observation.CheckedAt.IsZero() || !observed {
			errs[i] = strata.ErrInvalidInput
			continue
		}
		indices = append(indices, i)
		batch.Queue(recordObservationSQL,
			string(u.Observation.Availability), u.Observation.CheckedAt, u.Observation.ExpiresAt,
			u.ID, u.Key, string(strata.ArchiveCommitted),
		)
	}
	if len(indices) == 0 {
		return results, errs
	}
	br := r.pool.SendBatch(ctx, batch)
	defer br.Close()
	for _, idx := range indices {
		var (
			avail     string
			checkedAt time.Time
			expiresAt *time.Time
		)
		err := br.QueryRow().Scan(&avail, &checkedAt, &expiresAt)
		if err != nil {
			if err == pgx.ErrNoRows {
				errs[idx] = strata.ErrFileChanged
			} else {
				errs[idx] = queryError(ctx, err)
			}
			continue
		}
		results[idx] = strata.ObjectObservation{
			Availability: strata.ObjectAvailability(avail),
			CheckedAt:    checkedAt,
			ExpiresAt:    expiresAt,
		}
	}
	return results, errs
}
