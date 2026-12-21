package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func TestRuntimeGaugesCountArchiveStates(t *testing.T) {
	pool := testDatabase(t)
	if err := NewMigrator(pool).Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	repo := NewRepository(pool)
	for i, state := range []strata.ArchiveState{strata.ArchivePending, strata.ArchiveUploaded, strata.ArchiveCommitted} {
		lease := time.Now().Add(time.Hour)
		seedArchives(t, pool, []seedArchive{{
			MachineID:   "node",
			SourceName:  "logs",
			Name:        string(rune('a' + i)),
			Fingerprint: "fingerprint",
			ObjectKey:   string(rune('a' + i)),
			State:       state,
			LeaseUntil:  &lease,
		}})
	}
	if _, err := pool.Exec(t.Context(), "UPDATE archives SET lease_until=clock_timestamp()-interval '1 minute' WHERE state='pending'"); err != nil {
		t.Fatal(err)
	}
	values, err := repo.RuntimeGauges(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"strata_pending_archives", "strata_uploaded_uncommitted_archives", "strata_expired_archive_leases"} {
		if values[key] != 1 {
			t.Fatalf("%s=%v", key, values[key])
		}
	}
	if values["strata_reclaim_backlog"] != 0 {
		t.Fatalf("unexpected backlog: %v", values)
	}
}

func TestRuntimeGaugesReflectDatabaseChangesImmediately(t *testing.T) {
	repo := testRepository(t)
	initial, err := repo.RuntimeGauges(t.Context())
	if err != nil || initial["strata_pending_archives"] != 0 {
		t.Fatalf("initial=%v error=%v", initial, err)
	}
	seedArchives(t, repo.pool, []seedArchive{{
		MachineID: "node", SourceName: "logs", Name: "new", Fingerprint: "fp", ObjectKey: "key", State: strata.ArchivePending,
	}})
	if _, err := repo.pool.Exec(t.Context(),
		`INSERT INTO reclaim_records (id, task_id, machine_id, source_name, name, path, fingerprint, object_key, phase, outcome, updated_at)
		 VALUES ('reclaim', 'job', 'node', 'logs', 'new', '/tmp/new', 'fp', 'key', 'archived', 'failed', $1)`,
		time.Now(),
	); err != nil {
		t.Fatal(err)
	}
	other := NewRepository(repo.pool)
	current, err := other.RuntimeGauges(t.Context())
	if err != nil || current["strata_pending_archives"] != 1 || current["strata_reclaim_backlog"] != 1 {
		t.Fatalf("counts did not refresh: %v error=%v", current, err)
	}
	if _, err := repo.pool.Exec(t.Context(), "UPDATE archives SET state = $1 WHERE name = 'new'", string(strata.ArchiveCommitted)); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.pool.Exec(t.Context(), "UPDATE reclaim_records SET outcome = 'deleted' WHERE id = 'reclaim'"); err != nil {
		t.Fatal(err)
	}
	current, err = repo.RuntimeGauges(t.Context())
	if err != nil || current["strata_pending_archives"] != 0 || current["strata_reclaim_backlog"] != 0 {
		t.Fatalf("counts retained stale data: %v error=%v", current, err)
	}
}

func TestRuntimeAggregatePlanAvoidsCommittedHistory(t *testing.T) {
	db := testDatabase(t)
	if err := NewMigrator(db).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), `INSERT INTO archives
 (machine_id,source_name,name,fingerprint,meta_size,meta_birth_time,meta_change_time,meta_access_time,
 object_key,object_size,state,lease_until,created_at,updated_at)
 SELECT 'host','logs','log-'||i,'fp-'||i,0,0,0,0,'object-'||i,0,
 CASE WHEN i<=50000 THEN 'committed' ELSE 'pending' END,
 clock_timestamp()-interval '1 minute',0,0 FROM generate_series(1,50200) AS i`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), "VACUUM (ANALYZE) archives"); err != nil {
		t.Fatal(err)
	}
	var plan string
	if err := db.QueryRow(t.Context(), "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+runtimeCountsSQL).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "idx_archives_runtime") || !strings.Contains(plan, "Index Only Scan") {
		t.Fatalf("aggregate scans committed history: %s", plan)
	}
	t.Logf("Aggregate plan for 50,000 committed + 200 pending records: %s", plan)
	values, err := NewRepository(db).RuntimeGauges(t.Context())
	if err != nil || values["strata_pending_archives"] != 200 || values["strata_expired_archive_leases"] != 200 {
		t.Fatalf("values=%v error=%v", values, err)
	}
}
