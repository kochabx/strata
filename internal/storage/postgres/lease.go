package postgres

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kochabx/strata/internal/strata"
)

func (d *Repository) FindByIdentity(
	ctx context.Context,
	identity strata.ArchiveIdentity,
) (*strata.ArchiveReservation, error) {
	row := d.pool.QueryRow(ctx,
		`SELECT `+reservationColumns+` FROM archives WHERE machine_id = $1 AND source_name = $2 AND name = $3 AND fingerprint = $4`,
		identity.MachineID, identity.SourceName, identity.Name, identity.Fingerprint,
	)
	res, err := scanReservation(row)
	if err != nil {
		return nil, queryError(ctx, err)
	}
	return res, nil
}

const reserveSQL = `
INSERT INTO archives (
	machine_id, source_name, display_group, name, fingerprint,
	meta_size, meta_birth_time, meta_modify_time, meta_change_time, meta_access_time,
	object_key, object_size, object_compressed,
	object_availability, state, lease_token, lease_until,
	created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5,
	$6, $7, $8, $9, $10,
	$11, $12, $13,
	'` + string(strata.ObjectUnknown) + `', '` + string(strata.ArchivePending) + `', $14, clock_timestamp() + ($15 * interval '1 millisecond'),
	EXTRACT(EPOCH FROM clock_timestamp())::bigint, EXTRACT(EPOCH FROM clock_timestamp())::bigint
)
ON CONFLICT (machine_id, source_name, name, fingerprint) DO UPDATE SET
	lease_token = EXCLUDED.lease_token,
	lease_until = EXCLUDED.lease_until,
	updated_at = EXCLUDED.updated_at,
	state = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.state ELSE '` + string(strata.ArchivePending) + `' END,
	meta_size = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.meta_size ELSE EXCLUDED.meta_size END,
	meta_birth_time = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.meta_birth_time ELSE EXCLUDED.meta_birth_time END,
	meta_modify_time = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.meta_modify_time ELSE EXCLUDED.meta_modify_time END,
	meta_change_time = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.meta_change_time ELSE EXCLUDED.meta_change_time END,
	meta_access_time = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.meta_access_time ELSE EXCLUDED.meta_access_time END,
	display_group = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.display_group ELSE EXCLUDED.display_group END,
	object_key = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.object_key ELSE EXCLUDED.object_key END,
	object_size = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.object_size ELSE EXCLUDED.object_size END,
	object_compressed = CASE WHEN archives.state = '` + string(strata.ArchiveUploaded) + `' THEN archives.object_compressed ELSE EXCLUDED.object_compressed END
WHERE (archives.state <> '` + string(strata.ArchiveCommitted) + `' OR ($16 <> '' AND archives.object_key = $16))
  AND (archives.lease_token = '' OR archives.lease_until IS NULL OR archives.lease_until <= clock_timestamp())
RETURNING ` + reservationColumns

// Reserve holds a row lock only while claiming the lease, never during I/O.
func (d *Repository) Reserve(
	ctx context.Context,
	candidate *strata.File,
	expectedKey string,
) (*strata.ArchiveReservation, error) {
	if candidate == nil {
		return nil, strata.ErrInvalidInput
	}
	if err := candidate.Identity().Validate(); err != nil {
		return nil, err
	}
	if candidate.Object.Key == "" {
		return nil, strata.ErrInvalidInput
	}
	token := uuid.NewV7().String()
	row := d.pool.QueryRow(ctx, reserveSQL,
		candidate.MachineID, candidate.SourceName, candidate.DisplayGroup, candidate.Name, candidate.Fingerprint,
		candidate.Metadata.Size, candidate.Metadata.BirthTime, candidate.Metadata.ModifyTime, candidate.Metadata.ChangeTime, candidate.Metadata.AccessTime,
		candidate.Object.Key, candidate.Object.Size, candidate.Object.Compressed,
		token, strata.ArchiveLeaseDuration.Milliseconds(), expectedKey,
	)
	res, err := scanReservation(row)
	if err == nil {
		return res, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, queryError(ctx, err)
	}
	// Conflict predicate rejected the update: either committed (not matching expectedKey) or busy lease.
	current, findErr := d.FindByIdentity(ctx, candidate.Identity())
	if findErr != nil {
		return nil, findErr
	}
	if current.State == strata.ArchiveCommitted && (expectedKey == "" || current.Object.Key != expectedKey) {
		return current, nil
	}
	return nil, strata.ErrArchiveBusy
}

// checkLeaseUpdate requires a guarded mutation to match the lease holder.
func checkLeaseUpdate(ctx context.Context, tag pgconn.CommandTag, err error) error {
	if err != nil {
		return queryError(ctx, err)
	}
	if tag.RowsAffected() != 1 {
		return strata.ErrArchiveBusy
	}
	return nil
}

func (d *Repository) Renew(ctx context.Context, id int64, token string) error {
	tag, err := d.pool.Exec(ctx,
		`UPDATE archives SET lease_until = clock_timestamp() + ($1 * interval '1 millisecond')
		 WHERE id = $2 AND lease_token = $3 AND state <> $4 AND lease_until > clock_timestamp()`,
		strata.ArchiveLeaseDuration.Milliseconds(), id, token, string(strata.ArchiveCommitted),
	)
	return checkLeaseUpdate(ctx, tag, err)
}

func (d *Repository) MarkUploaded(ctx context.Context, entry *strata.ArchiveReservation) error {
	if entry == nil || entry.Object.Size < 0 {
		return strata.ErrInvalidInput
	}
	tag, err := d.pool.Exec(ctx,
		`UPDATE archives SET state = $1, object_size = $2, bloom = $8, updated_at = EXTRACT(EPOCH FROM clock_timestamp())::bigint
		 WHERE id = $3 AND lease_token = $4 AND state <> $5 AND lease_until > clock_timestamp()
		   AND object_key = $6 AND object_compressed = $7`,
		string(strata.ArchiveUploaded), entry.Object.Size,
		entry.ID, entry.LeaseToken, string(strata.ArchiveCommitted),
		entry.Object.Key, entry.Object.Compressed, entry.Object.Bloom,
	)
	return checkLeaseUpdate(ctx, tag, err)
}

func (d *Repository) Commit(ctx context.Context, id int64, token string) error {
	tag, err := d.pool.Exec(ctx,
		`UPDATE archives
		 SET state = $1, lease_token = '', lease_until = NULL,
		     object_availability = $2, object_checked_at = clock_timestamp(), object_expires_at = NULL,
		     updated_at = EXTRACT(EPOCH FROM clock_timestamp())::bigint
		 WHERE id = $3 AND lease_token = $4 AND state = $5 AND lease_until > clock_timestamp()`,
		string(strata.ArchiveCommitted), string(strata.ObjectAvailable),
		id, token, string(strata.ArchiveUploaded),
	)
	return checkLeaseUpdate(ctx, tag, err)
}

// CommitUploaded atomically records the uploaded object metadata (size, bloom)
// and transitions the archive to committed in a single database round-trip.
func (d *Repository) CommitUploaded(ctx context.Context, entry *strata.ArchiveReservation) error {
	if entry == nil || entry.Object.Size < 0 {
		return strata.ErrInvalidInput
	}
	tag, err := d.pool.Exec(ctx,
		`UPDATE archives
		 SET state = $1, object_size = $2, bloom = $8,
		     lease_token = '', lease_until = NULL,
		     object_availability = $9, object_checked_at = clock_timestamp(), object_expires_at = NULL,
		     updated_at = EXTRACT(EPOCH FROM clock_timestamp())::bigint
		 WHERE id = $3 AND lease_token = $4 AND state <> $5 AND lease_until > clock_timestamp()
		   AND object_key = $6 AND object_compressed = $7`,
		string(strata.ArchiveCommitted), entry.Object.Size,
		entry.ID, entry.LeaseToken, string(strata.ArchiveCommitted),
		entry.Object.Key, entry.Object.Compressed, entry.Object.Bloom,
		string(strata.ObjectAvailable),
	)
	return checkLeaseUpdate(ctx, tag, err)
}

func (d *Repository) Release(ctx context.Context, id int64, token string) error {
	_, err := d.pool.Exec(ctx,
		`UPDATE archives SET lease_token = '', lease_until = NULL
		 WHERE id = $1 AND lease_token = $2 AND state <> $3`,
		id, token, string(strata.ArchiveCommitted),
	)
	return queryError(ctx, err)
}

// FindCommittedFingerprints returns committed fingerprint -> object_key mappings
// for machineID in a single batch query with zero TOAST bloom reads.
func (d *Repository) FindCommittedFingerprints(ctx context.Context, machineID string, fingerprints []string) (map[string]string, error) {
	out := make(map[string]string, len(fingerprints))
	if len(fingerprints) == 0 {
		return out, nil
	}
	rows, err := d.pool.Query(ctx,
		`SELECT fingerprint, object_key
		 FROM archives
		 WHERE machine_id = $1 AND state = $2 AND fingerprint = ANY($3::text[])`,
		machineID, string(strata.ArchiveCommitted), fingerprints,
	)
	if err != nil {
		return nil, queryError(ctx, err)
	}
	defer rows.Close()
	for rows.Next() {
		var fp, key string
		if err := rows.Scan(&fp, &key); err != nil {
			return nil, queryError(ctx, err)
		}
		out[fp] = key
	}
	return out, queryError(ctx, rows.Err())
}
