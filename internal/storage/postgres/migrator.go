package postgres

import (
	"context"
	_ "embed"
	"fmt"

	"gorm.io/gorm"
)

//go:embed schema.sql
var schemaSQL string

var migrations = []struct {
	version int
	sql     string
}{
	{1, schemaSQL},
	{2, `ALTER TABLE archives ADD COLUMN IF NOT EXISTS meta_modify_time bigint NOT NULL DEFAULT 0`},
	{3, `CREATE INDEX IF NOT EXISTS archives_committed_source_window
    ON archives (source_name, GREATEST(meta_modify_time, meta_birth_time) DESC) WHERE state = 'committed';
CREATE INDEX IF NOT EXISTS archives_committed_window
    ON archives (GREATEST(meta_modify_time, meta_birth_time) DESC) WHERE state = 'committed';
CREATE INDEX IF NOT EXISTS archives_committed_latest_size
    ON archives (machine_id, source_name, name, meta_birth_time DESC, id DESC) WHERE state = 'committed';
`},
}

type Migrator struct{ db *gorm.DB }

func NewMigrator(db *gorm.DB) *Migrator { return &Migrator{db: db} }

// Migrate initializes the schema atomically. Repeated or concurrent calls are
// safe.
func (m *Migrator) Migrate(ctx context.Context) error {
	if m.db == nil {
		return fmt.Errorf("schema initialization: nil database")
	}
	return m.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SELECT pg_advisory_xact_lock(721644901)").Error; err != nil {
			return err
		}
		if err := tx.Exec(`CREATE TABLE IF NOT EXISTS strata_schema_migrations (
			version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()
		)`).Error; err != nil {
			return err
		}
		var versions []int
		if err := tx.Table("strata_schema_migrations").Order("version").Pluck("version", &versions).Error; err != nil {
			return err
		}
		for i, version := range versions {
			if i >= len(migrations) || migrations[i].version != version {
				return fmt.Errorf("unsupported database migration version %d", version)
			}
		}
		for _, migration := range migrations[len(versions):] {
			if err := tx.Exec(migration.sql).Error; err != nil {
				return fmt.Errorf("apply schema migration %d: %w", migration.version, err)
			}
			if err := tx.Exec("INSERT INTO strata_schema_migrations(version) VALUES (?)", migration.version).Error; err != nil {
				return err
			}
		}
		return CheckSchema(ctx, tx)
	})
}

// CheckSchema checks the columns used by runtime queries without scanning data.
func CheckSchema(ctx context.Context, db *gorm.DB) error {
	return db.WithContext(ctx).Exec(`SELECT
 a.id,a.machine_id,a.source_name,a.display_group,a.name,a.fingerprint,
 a.meta_size,a.meta_birth_time,a.meta_modify_time,a.meta_change_time,a.meta_access_time,
 a.object_key,a.object_size,a.object_compressed,a.object_seekable,a.object_availability,a.object_checked_at,a.object_expires_at,
 a.state,a.lease_token,a.lease_until,a.created_at,a.updated_at,a.deleted_at,
 j.id,j.machine_id,j.status,j.updated_at,j.payload,
 r.id,r.task_id,r.phase,r.machine_id,r.source_name,r.name,r.path,r.fingerprint,r.object_key,
 r.outcome,r.reason,r.error,r.attempts,r.updated_at,r.next_attempt_at,r.lease_token,r.lease_until,
 n.machine_id,n.instance_id,n.advertise_url,n.sources,n.version,n.lease_until,n.updated_at
 FROM archives a CROSS JOIN archive_jobs j CROSS JOIN reclaim_records r CROSS JOIN agent_nodes n
 WHERE j.status = 'complete' LIMIT 0`).Error
}
