package postgres

import (
	"context"

	"github.com/kochabx/strata/internal/strata"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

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
	updates := map[string]any{
		"object_availability": observation.Availability,
		"object_checked_at":   observation.CheckedAt,
	}
	if observation.Availability == strata.ObjectAvailable {
		updates["object_expires_at"] = observation.ExpiresAt
	} else {
		updates["object_availability"] = gorm.Expr("CASE WHEN object_expires_at <= ? THEN 'expired' ELSE 'missing' END", observation.CheckedAt)
	}
	var row fileRecord
	result := r.db.WithContext(ctx).
		Model(&row).
		Clauses(clause.Returning{}).
		Where(
			"id=? AND object_key=? AND state=? AND (object_checked_at IS NULL OR object_checked_at<=?)",
			id,
			key,
			strata.ArchiveCommitted,
			observation.CheckedAt,
		).Updates(updates)
	if result.Error != nil {
		return observation, result.Error
	}
	if result.RowsAffected != 1 {
		return observation, strata.ErrFileChanged
	}
	return strata.ObjectObservation{
		Availability: row.Object.Availability,
		CheckedAt:    *row.Object.CheckedAt,
		ExpiresAt:    row.Object.ExpiresAt,
	}, nil
}
