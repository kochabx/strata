package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kochabx/strata/internal/strata"
)

type Repository struct {
	pool         *pgxpool.Pool
	onPruneBatch func(int64)
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

const archiveColumns = `id, machine_id, source_name, display_group, name, fingerprint,
	meta_size, meta_birth_time, meta_modify_time, meta_change_time, meta_access_time,
	object_key, object_size, object_compressed, bloom,
	object_availability, object_checked_at, object_expires_at,
	created_at, updated_at`

const archiveColumnsNoBloom = `id, machine_id, source_name, display_group, name, fingerprint,
	meta_size, meta_birth_time, meta_modify_time, meta_change_time, meta_access_time,
	object_key, object_size, object_compressed, NULL::bytea,
	object_availability, object_checked_at, object_expires_at,
	created_at, updated_at`

const reservationColumns = archiveColumnsNoBloom + `, state, lease_token, lease_until`

func scanFile(row pgx.Row) (*strata.File, error) {
	f := &strata.File{}
	var avail string
	err := row.Scan(
		&f.ID, &f.MachineID, &f.SourceName, &f.DisplayGroup, &f.Name, &f.Fingerprint,
		&f.Metadata.Size, &f.Metadata.BirthTime, &f.Metadata.ModifyTime, &f.Metadata.ChangeTime, &f.Metadata.AccessTime,
		&f.Object.Key, &f.Object.Size, &f.Object.Compressed, &f.Object.Bloom,
		&avail, &f.Object.CheckedAt, &f.Object.ExpiresAt,
		&f.CreatedAt, &f.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	f.Object.Availability = strata.ObjectAvailability(avail)
	return f, nil
}

func scanReservation(row pgx.Row) (*strata.ArchiveReservation, error) {
	r := &strata.ArchiveReservation{}
	var avail, state string
	var leaseUntil *time.Time
	err := row.Scan(
		&r.ID, &r.MachineID, &r.SourceName, &r.DisplayGroup, &r.Name, &r.Fingerprint,
		&r.Metadata.Size, &r.Metadata.BirthTime, &r.Metadata.ModifyTime, &r.Metadata.ChangeTime, &r.Metadata.AccessTime,
		&r.Object.Key, &r.Object.Size, &r.Object.Compressed, &r.Object.Bloom,
		&avail, &r.Object.CheckedAt, &r.Object.ExpiresAt,
		&r.CreatedAt, &r.UpdatedAt,
		&state, &r.LeaseToken, &leaseUntil,
	)
	if err != nil {
		return nil, err
	}
	r.Object.Availability = strata.ObjectAvailability(avail)
	r.State = strata.ArchiveState(state)
	if leaseUntil != nil {
		r.LeaseUntil = *leaseUntil
	}
	return r, nil
}

func queryError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return strata.ErrNotFound
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case "2201B":
			return fmt.Errorf("%w: invalid regular expression", strata.ErrInvalidInput)
		case "23505":
			return fmt.Errorf("%w: %s", strata.ErrAlreadyExists, pgErr.Message)
		}
	}
	return err
}
