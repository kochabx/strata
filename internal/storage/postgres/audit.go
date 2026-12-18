package postgres

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"
	"uuid"

	"github.com/kochabx/strata/internal/strata"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type jobRecord struct {
	ID        string
	MachineID string
	Status    strata.JobStatus
	UpdatedAt time.Time
	Payload   string `gorm:"type:jsonb"`
}

func (jobRecord) TableName() string { return "archive_jobs" }

const jobSnapshotUpdateCondition = `
archive_jobs.machine_id = EXCLUDED.machine_id
AND archive_jobs.updated_at < EXCLUDED.updated_at
AND (
    archive_jobs.status = ?
    OR (archive_jobs.status = ? AND EXCLUDED.status <> ?)
    OR archive_jobs.status = EXCLUDED.status
)`

func (r *Repository) SaveJob(ctx context.Context, job strata.JobRecord) error {
	data, err := json.Marshal(job.Job)
	if err != nil {
		return err
	}
	row := jobRecord{
		ID:        job.ID,
		MachineID: job.MachineID,
		Status:    job.Job.Status,
		UpdatedAt: job.UpdatedAt,
		Payload:   string(data),
	}
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "id"}},
		DoUpdates: clause.AssignmentColumns([]string{"status", "updated_at", "payload"}),
		Where: clause.Where{Exprs: []clause.Expression{clause.Expr{
			SQL:  jobSnapshotUpdateCondition,
			Vars: []any{strata.JobPending, strata.JobRunning, strata.JobPending},
		}}},
	}).Create(&row).Error
}

func (r *Repository) LoadJob(ctx context.Context, id string) (*strata.JobRecord, error) {
	var row jobRecord
	err := r.db.WithContext(ctx).Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, strata.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	result := &strata.JobRecord{ID: row.ID, MachineID: row.MachineID, UpdatedAt: row.UpdatedAt}
	err = json.Unmarshal([]byte(row.Payload), &result.Job)
	markJobFreshness(result)
	return result, err
}

func (r *Repository) ListJobs(ctx context.Context, machine string, limit int) ([]strata.JobRecord, error) {
	if limit < 1 || limit > maxAuditListLimit {
		return nil, strata.ErrInvalidInput
	}
	q := r.db.WithContext(ctx)
	if machine != "" {
		q = q.Where("machine_id = ?", machine)
	}
	var rows []jobRecord
	if err := q.Order("updated_at DESC").Order("id").Limit(limit).Find(&rows).Error; err != nil {
		return nil, err
	}
	result := make([]strata.JobRecord, 0, len(rows))
	for _, row := range rows {
		job := strata.JobRecord{ID: row.ID, MachineID: row.MachineID, UpdatedAt: row.UpdatedAt}
		if err := json.Unmarshal([]byte(row.Payload), &job.Job); err != nil {
			return nil, err
		}
		markJobFreshness(&job)
		result = append(result, job)
	}
	return result, nil
}

const (
	maxAuditListLimit = 1000
	jobStaleAfter     = 2 * time.Minute
)

// Keep this SQL predicate literal so PostgreSQL can match the partial index.
const retryableReclaimSQL = "phase = '" + strata.ReclaimPhaseArchived +
	"' AND outcome IN ('" + string(strata.ReclaimPending) + "', '" +
	string(strata.ReclaimFailed) + "', '" + string(strata.ReclaimCanceled) + "')"

const dueReclaimSQL = retryableReclaimSQL + " AND next_attempt_at <= clock_timestamp()" +
	" AND (lease_until IS NULL OR lease_until <= clock_timestamp())"

type reclaimRow strata.ReclaimRecord

func (reclaimRow) TableName() string { return "reclaim_records" }

func (r *Repository) CreateReclaim(ctx context.Context, record *strata.ReclaimRecord) error {
	record.LeaseToken = uuid.NewV7().String()
	if record.Phase == "" {
		record.Phase = strata.ReclaimPhaseArchived
	}
	var row reclaimRow
	result := r.db.WithContext(ctx).Raw(`INSERT INTO reclaim_records
(id,task_id,machine_id,source_name,name,path,fingerprint,object_key,phase,lease_token,lease_until)
VALUES (?,?,?,?,?,?,?,?,?,?,clock_timestamp()+interval '2 minutes') RETURNING *`,
		record.ID, record.TaskID, record.MachineID, record.SourceName, record.Name,
		record.Path, record.Fingerprint, record.ObjectKey, record.Phase, record.LeaseToken,
	).Scan(&row)
	if result.Error != nil {
		return result.Error
	}
	*record = strata.ReclaimRecord(row)
	return nil
}

func (r *Repository) FinishReclaim(ctx context.Context, record *strata.ReclaimRecord) error {
	delay := time.Minute * time.Duration(1<<min(max(record.Attempts-1, 0), 10))
	record.NextAttemptAt = time.Now().Add(delay)
	record.UpdatedAt = time.Now().UTC()
	result := r.db.WithContext(ctx).Model(&reclaimRow{}).Where("id = ? AND lease_token = ?", record.ID, record.LeaseToken).Updates(map[string]any{
		"outcome":         record.Outcome,
		"reason":          record.Reason,
		"error":           record.Error,
		"updated_at":      gorm.Expr("clock_timestamp()"),
		"next_attempt_at": gorm.Expr("clock_timestamp() + (? * interval '1 second')", int64(delay.Seconds())),
		"lease_token":     "",
		"lease_until":     nil,
	})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return strata.ErrArchiveBusy
	}
	return nil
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
	q := r.db.WithContext(ctx).Model(&reclaimRow{})
	if machine != "" {
		q = q.Where("machine_id = ?", machine)
	}
	if retryable {
		q = q.Where(dueReclaimSQL)
	}
	var rows []reclaimRow
	if err := q.Order("next_attempt_at").Order("id").Limit(limit).Find(&rows).Error; err != nil {
		return nil, err
	}
	result := make([]strata.ReclaimRecord, 0, len(rows))
	for _, row := range rows {
		result = append(result, strata.ReclaimRecord(row))
	}
	return result, nil
}

func (r *Repository) ClaimReclaim(ctx context.Context, id, machine string) (*strata.ReclaimRecord, error) {
	token := uuid.NewV7().String()
	var row reclaimRow
	result := r.db.WithContext(ctx).Raw(`UPDATE reclaim_records SET lease_token=?, lease_until=clock_timestamp()+interval '2 minutes', attempts=attempts+1
 WHERE id=? AND machine_id=? AND `+dueReclaimSQL+` RETURNING *`, token, id, machine).Scan(&row)
	if result.Error != nil {
		return nil, result.Error
	}
	if result.RowsAffected != 1 {
		return nil, strata.ErrArchiveBusy
	}
	record := strata.ReclaimRecord(row)
	return &record, nil
}

const auditPruneBatchSize = 500

const pruneJobsSQL = `
WITH batch AS (
    SELECT id
    FROM archive_jobs
    WHERE updated_at < ? AND status IN ?
    ORDER BY updated_at, id
    LIMIT ?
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
    WHERE updated_at < ? AND (phase = '` + strata.ReclaimPhaseExcluded + `' OR outcome IN ?)
    ORDER BY updated_at, id
    LIMIT ?
    FOR UPDATE SKIP LOCKED
)
DELETE FROM reclaim_records AS reclaim
USING batch
WHERE reclaim.id = batch.id
`

// Each DELETE is its own bounded transaction. Concurrent pruners skip locked
// rows; interrupted pruning keeps completed batches and can be rerun safely.
func (r *Repository) PruneAudit(ctx context.Context, before time.Time) error {
	terminalStatuses := []strata.JobStatus{strata.JobComplete, strata.JobFailed, strata.JobCanceled}
	if err := r.pruneAuditBatches(ctx, pruneJobsSQL, before, terminalStatuses); err != nil {
		return err
	}
	reclaimOutcomes := []strata.ReclaimOutcome{strata.ReclaimDeleted, strata.ReclaimMissing, strata.ReclaimChanged, strata.ReclaimRetained}
	return r.pruneAuditBatches(ctx, pruneReclaimSQL, before, reclaimOutcomes)
}

func (r *Repository) pruneAuditBatches(ctx context.Context, query string, before time.Time, states any) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		result := r.db.WithContext(ctx).Exec(query, before, states, auditPruneBatchSize)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return nil
		}
	}
}

func markJobFreshness(record *strata.JobRecord) {
	record.Job.LastUpdatedAt = record.UpdatedAt
	active := record.Job.Status == strata.JobPending || record.Job.Status == strata.JobRunning
	record.Job.Stale = active && time.Since(record.UpdatedAt) > jobStaleAfter
}

func (r *Repository) LoadReclaim(ctx context.Context, id string) (*strata.ReclaimRecord, error) {
	var row reclaimRow
	err := r.db.WithContext(ctx).Where("id=?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, strata.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	record := strata.ReclaimRecord(row)
	return &record, nil
}
