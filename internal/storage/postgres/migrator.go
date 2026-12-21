package postgres

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

type Migrator struct{ pool *pgxpool.Pool }

func NewMigrator(pool *pgxpool.Pool) *Migrator { return &Migrator{pool: pool} }

// Migrate initializes the schema atomically. Repeated or concurrent calls are safe.
func (m *Migrator) Migrate(ctx context.Context) error {
	if m.pool == nil {
		return fmt.Errorf("schema initialization: nil database")
	}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(721644901)"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	if err := checkSchema(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type schemaChecker interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// CheckSchema checks the columns used by runtime queries without scanning data.
func CheckSchema(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return fmt.Errorf("schema check: nil database")
	}
	return checkSchema(ctx, pool)
}

func checkSchema(ctx context.Context, q schemaChecker) error {
	rows, err := q.Query(ctx, `SELECT
 a.id,a.machine_id,a.source_name,a.display_group,a.name,a.fingerprint,
 a.meta_size,a.meta_birth_time,a.meta_modify_time,a.meta_change_time,a.meta_access_time,
 a.object_key,a.object_size,a.object_compressed,a.object_seekable,a.object_availability,a.object_checked_at,a.object_expires_at,
 a.state,a.lease_token,a.lease_until,a.created_at,a.updated_at,
 j.id,j.machine_id,j.status,j.updated_at,j.payload,
 r.id,r.task_id,r.phase,r.machine_id,r.source_name,r.name,r.path,r.fingerprint,r.object_key,
 r.outcome,r.reason,r.error,r.attempts,r.updated_at,r.next_attempt_at,r.lease_token,r.lease_until,
 n.machine_id,n.instance_id,n.advertise_url,n.sources,n.version,n.lease_until,n.updated_at
 FROM archives a CROSS JOIN archive_jobs j CROSS JOIN reclaim_records r CROSS JOIN agent_nodes n
 WHERE j.status = 'complete' LIMIT 0`)
	if err != nil {
		return err
	}
	rows.Close()
	return rows.Err()
}
