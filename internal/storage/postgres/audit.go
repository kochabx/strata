package postgres

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/kochabx/strata/internal/strata"
)

const (
	maxAuditListLimit   = 1000
	jobStaleAfterSQL    = "interval '2 minutes'"
	reclaimLeaseTTLExpr = "clock_timestamp() + interval '2 minutes'"
	jobColumns          = "id, machine_id, status, updated_at, payload, " +
		"(status IN ('" + string(strata.JobPending) + "', '" + string(strata.JobRunning) +
		"') AND updated_at < clock_timestamp() - " + jobStaleAfterSQL + ") AS stale"
)

func (r *Repository) SaveJob(ctx context.Context, job strata.JobRecord) error {
	data, err := json.Marshal(job.Job)
	if err != nil {
		return err
	}
	_, err = r.pool.Exec(ctx, `
INSERT INTO archive_jobs (id, machine_id, status, updated_at, payload)
VALUES ($1, $2, $3, clock_timestamp(), $4::jsonb)
ON CONFLICT (id) DO UPDATE SET
	status = EXCLUDED.status,
	updated_at = clock_timestamp(),
	payload = EXCLUDED.payload
WHERE archive_jobs.machine_id = EXCLUDED.machine_id
  AND (
      archive_jobs.status = $5
      OR (archive_jobs.status = $6 AND EXCLUDED.status <> $5)
      OR archive_jobs.status = EXCLUDED.status
  )`,
		job.ID, job.MachineID, string(job.Job.Status), string(data),
		string(strata.JobPending), string(strata.JobRunning),
	)
	return queryError(ctx, err)
}

func scanJobRecord(ctx context.Context, row pgx.Row) (strata.JobRecord, error) {
	var (
		record  strata.JobRecord
		status  string
		payload []byte
		stale   bool
	)
	if err := row.Scan(&record.ID, &record.MachineID, &status, &record.UpdatedAt, &payload, &stale); err != nil {
		return strata.JobRecord{}, queryError(ctx, err)
	}
	if err := json.Unmarshal(payload, &record.Job); err != nil {
		return strata.JobRecord{}, err
	}
	record.Job.Status = strata.JobStatus(status)
	record.Job.LastUpdatedAt = record.UpdatedAt
	record.Job.Stale = stale
	return record, nil
}

func (r *Repository) LoadJob(ctx context.Context, id string) (*strata.JobRecord, error) {
	record, err := scanJobRecord(ctx, r.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM archive_jobs WHERE id = $1`, id))
	if err != nil {
		return nil, err
	}
	return &record, nil
}

func (r *Repository) ListJobs(ctx context.Context, machine string, limit int) ([]strata.JobRecord, error) {
	if limit < 1 || limit > maxAuditListLimit {
		return nil, strata.ErrInvalidInput
	}
	var (
		sql  string
		args []any
	)

	if machine != "" {
		sql = `SELECT ` + jobColumns + ` FROM archive_jobs WHERE machine_id = $1 ORDER BY updated_at DESC, id LIMIT $2`
		args = []any{machine, limit}
	} else {
		sql = `SELECT ` + jobColumns + ` FROM archive_jobs ORDER BY updated_at DESC, id LIMIT $1`
		args = []any{limit}
	}
	rows, err := r.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, queryError(ctx, err)
	}
	defer rows.Close()

	result := make([]strata.JobRecord, 0, min(limit, 64))
	for rows.Next() {
		rec, err := scanJobRecord(ctx, rows)
		if err != nil {
			return nil, err
		}
		result = append(result, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, queryError(ctx, err)
	}
	return result, nil
}

// Keep this SQL predicate literal so PostgreSQL can match the partial index.
const retryableReclaimSQL = "phase = '" + strata.ReclaimPhaseArchived +
	"' AND outcome IN ('" + string(strata.ReclaimPending) + "', '" +
	string(strata.ReclaimFailed) + "', '" + string(strata.ReclaimCanceled) + "')"

const dueReclaimSQL = retryableReclaimSQL + " AND next_attempt_at <= clock_timestamp()" +
	" AND (lease_until IS NULL OR lease_until <= clock_timestamp())"

const reclaimColumns = `id, task_id, phase, machine_id, source_name, name, path, fingerprint, object_key,
	outcome, reason, error, attempts, updated_at, next_attempt_at, lease_token, lease_until`

func scanReclaim(row pgx.Row) (strata.ReclaimRecord, error) {
	var rec strata.ReclaimRecord
	var outcome, reason string
	var leaseUntil *time.Time
	err := row.Scan(
		&rec.ID, &rec.TaskID, &rec.Phase, &rec.MachineID, &rec.SourceName, &rec.Name, &rec.Path,
		&rec.Fingerprint, &rec.ObjectKey, &outcome, &reason, &rec.Error, &rec.Attempts,
		&rec.UpdatedAt, &rec.NextAttemptAt, &rec.LeaseToken, &leaseUntil,
	)
	if err != nil {
		return strata.ReclaimRecord{}, err
	}
	rec.Outcome = strata.ReclaimOutcome(outcome)
	rec.Reason = strata.ReclaimReason(reason)
	if leaseUntil != nil {
		rec.LeaseUntil = *leaseUntil
	}
	return rec, nil
}

func (r *Repository) CreateReclaim(ctx context.Context, record *strata.ReclaimRecord) error {
	token := uuid.NewV7().String()
	phase := record.Phase
	if phase == "" {
		phase = strata.ReclaimPhaseArchived
	}
	row := r.pool.QueryRow(ctx, `INSERT INTO reclaim_records
(id, task_id, machine_id, source_name, name, path, fingerprint, object_key, phase, lease_token, lease_until)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, `+reclaimLeaseTTLExpr+`)
RETURNING `+reclaimColumns,
		record.ID, record.TaskID, record.MachineID, record.SourceName, record.Name,
		record.Path, record.Fingerprint, record.ObjectKey, phase, token,
	)
	created, err := scanReclaim(row)
	if err != nil {
		return queryError(ctx, err)
	}
	*record = created
	return nil
}

func (r *Repository) FinishReclaim(ctx context.Context, record *strata.ReclaimRecord) error {
	delay := time.Minute * time.Duration(1<<min(max(record.Attempts-1, 0), 10))
	var updatedAt, nextAttemptAt time.Time
	err := r.pool.QueryRow(ctx, `
UPDATE reclaim_records
SET outcome = $1, reason = $2, error = $3,
    updated_at = clock_timestamp(),
    next_attempt_at = clock_timestamp() + ($4 * interval '1 second'),
    lease_token = '',
    lease_until = NULL
WHERE id = $5 AND lease_token = $6
RETURNING updated_at, next_attempt_at`,
		string(record.Outcome), string(record.Reason), record.Error,
		int64(delay.Seconds()), record.ID, record.LeaseToken,
	).Scan(&updatedAt, &nextAttemptAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return strata.ErrArchiveBusy
		}
		return queryError(ctx, err)
	}
	record.UpdatedAt = updatedAt
	record.NextAttemptAt = nextAttemptAt
	record.LeaseToken = ""
	record.LeaseUntil = time.Time{}
	return nil
}

func (r *Repository) RenewReclaim(ctx context.Context, id, token string) error {
	tag, err := r.pool.Exec(ctx, `
UPDATE reclaim_records
SET lease_until = `+reclaimLeaseTTLExpr+`
WHERE id = $1 AND lease_token = $2 AND lease_until > clock_timestamp()`,
		id, token,
	)
	return checkLeaseUpdate(ctx, tag, err)
}

func (r *Repository) ListReclaim(
	ctx context.Context,
	machine string,
	retryable bool,
	limit int,
) ([]strata.ReclaimRecord, error) {
	if limit < 1 || limit > maxAuditListLimit {
		return nil, strata.ErrInvalidInput
	}
	w := &whereBuilder{}
	if machine != "" {
		w.add("machine_id = $1", machine)
	}
	if retryable {
		w.add(dueReclaimSQL)
	}
	whereSQL := ""
	if len(w.clauses) > 0 {
		whereSQL = "WHERE " + w.sql()
	}
	limitArg := len(w.args) + 1
	sql := fmt.Sprintf("SELECT %s FROM reclaim_records %s ORDER BY next_attempt_at, id LIMIT $%d",
		reclaimColumns, whereSQL, limitArg)
	args := append(w.args, limit)

	rows, err := r.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, queryError(ctx, err)
	}
	defer rows.Close()

	result := make([]strata.ReclaimRecord, 0, min(limit, 64))
	for rows.Next() {
		rec, err := scanReclaim(rows)
		if err != nil {
			return nil, queryError(ctx, err)
		}
		result = append(result, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, queryError(ctx, err)
	}
	return result, nil
}

func (r *Repository) ClaimReclaim(ctx context.Context, id, machine string) (*strata.ReclaimRecord, error) {
	token := uuid.NewV7().String()
	row := r.pool.QueryRow(ctx, `UPDATE reclaim_records
SET lease_token = $1, lease_until = `+reclaimLeaseTTLExpr+`, attempts = attempts + 1
WHERE id = $2 AND machine_id = $3 AND `+dueReclaimSQL+`
RETURNING `+reclaimColumns,
		token, id, machine,
	)
	rec, err := scanReclaim(row)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, strata.ErrArchiveBusy
		}
		return nil, queryError(ctx, err)
	}
	return &rec, nil
}

func (r *Repository) LoadReclaim(ctx context.Context, id string) (*strata.ReclaimRecord, error) {
	row := r.pool.QueryRow(ctx, `SELECT `+reclaimColumns+` FROM reclaim_records WHERE id = $1`, id)
	rec, err := scanReclaim(row)
	if err != nil {
		return nil, queryError(ctx, err)
	}
	return &rec, nil
}

const auditPruneBatchSize = 500

// Keep status/outcome literals so PostgreSQL matches the partial prune indexes.
const pruneJobsSQL = `
WITH batch AS (
    SELECT id
    FROM archive_jobs
    WHERE updated_at < $1 AND status IN ('` + string(strata.JobComplete) + `','` + string(strata.JobFailed) + `','` + string(strata.JobCanceled) + `')
    ORDER BY updated_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
DELETE FROM archive_jobs AS jobs
USING batch
WHERE jobs.id = batch.id
`

const pruneReclaimSQL = `
WITH batch AS (
    SELECT id
    FROM reclaim_records
    WHERE updated_at < $1 AND (phase = '` + strata.ReclaimPhaseExcluded + `' OR outcome IN ('` +
	string(strata.ReclaimDeleted) + `','` + string(strata.ReclaimMissing) + `','` +
	string(strata.ReclaimChanged) + `','` + string(strata.ReclaimRetained) + `'))
    ORDER BY updated_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
DELETE FROM reclaim_records AS reclaim
USING batch
WHERE reclaim.id = batch.id
`

// PruneAudit deletes terminal audit records older than `before` in bounded batches.
func (r *Repository) PruneAudit(ctx context.Context, before time.Time) error {
	if err := r.pruneAuditBatches(ctx, pruneJobsSQL, before); err != nil {
		return err
	}
	return r.pruneAuditBatches(ctx, pruneReclaimSQL, before)
}

func (r *Repository) pruneAuditBatches(ctx context.Context, query string, before time.Time) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		tag, err := r.pool.Exec(ctx, query, before, auditPruneBatchSize)
		if err != nil {
			return queryError(ctx, err)
		}
		if r.onPruneBatch != nil {
			r.onPruneBatch(tag.RowsAffected())
		}
		if tag.RowsAffected() < auditPruneBatchSize {
			return nil
		}
	}
}
