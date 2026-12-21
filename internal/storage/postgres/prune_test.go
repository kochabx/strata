package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kochabx/strata/internal/strata"
)

func seedPruneJobs(t *testing.T, pool *pgxpool.Pool, count int) {
	t.Helper()
	ctx := context.Background()
	updated := time.Now().Add(-48 * time.Hour)
	for i := range count {
		if _, err := pool.Exec(ctx,
			`INSERT INTO archive_jobs (id, machine_id, status, updated_at, payload) VALUES ($1, 'host', $2, $3, '{}'::jsonb)`,
			fmt.Sprintf("old-%05d", i), string(strata.JobComplete), updated,
		); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAuditPruningUsesBoundedBatchesAndPreservesLiveWork(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.pool, 1205)
	old := time.Now().Add(-48 * time.Hour)
	for _, row := range []struct {
		id     string
		status strata.JobStatus
		at     time.Time
	}{
		{"pending", strata.JobPending, old},
		{"recent", strata.JobComplete, time.Now()},
	} {
		if _, err := repo.pool.Exec(t.Context(),
			`INSERT INTO archive_jobs (id, machine_id, status, updated_at, payload) VALUES ($1, 'host', $2, $3, '{}'::jsonb)`,
			row.id, string(row.status), row.at,
		); err != nil {
			t.Fatal(err)
		}
	}
	var affected []int64
	repo.onPruneBatch = func(n int64) {
		affected = append(affected, n)
	}
	defer func() { repo.onPruneBatch = nil }()

	// A lock held by another transaction must not block maintenance.
	locked, err := repo.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = locked.Rollback(t.Context()) }()
	if _, err := locked.Exec(t.Context(), "SELECT id FROM archive_jobs WHERE id='old-00000' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := repo.PruneAudit(ctx, time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if len(affected) < 4 {
		t.Fatalf("not batched: %v", affected)
	}
	for _, rows := range affected {
		if rows > auditPruneBatchSize {
			t.Fatalf("unbounded DELETE: %d", rows)
		}
	}
	var remaining int64
	if err := repo.pool.QueryRow(t.Context(), "SELECT count(*) FROM archive_jobs").Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 3 {
		t.Fatalf("remaining=%d; want locked + pending + recent", remaining)
	}
	if err := locked.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := repo.PruneAudit(t.Context(), time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := repo.pool.QueryRow(t.Context(), "SELECT count(*) FROM archive_jobs").Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 2 {
		t.Fatalf("rerun left %d jobs", remaining)
	}
}

func TestInterruptedPruneKeepsCommittedBatches(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.pool, 1205)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	repo.onPruneBatch = func(n int64) {
		if n > 0 {
			cancel()
		}
	}
	defer func() { repo.onPruneBatch = nil }()

	if err := repo.PruneAudit(ctx, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatalf("prune error=%v", err)
	}
	var remaining int64
	if err := repo.pool.QueryRow(t.Context(), "SELECT count(*) FROM archive_jobs").Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 1205-auditPruneBatchSize {
		t.Fatalf("committed batches lost: %d jobs remain", remaining)
	}
}

func TestConcurrentAuditPruners(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.pool, 1205)
	updated := time.Now().Add(-48 * time.Hour)
	for i := range 1205 {
		if _, err := repo.pool.Exec(t.Context(),
			`INSERT INTO reclaim_records (id, task_id, machine_id, source_name, name, path, fingerprint, object_key, phase, outcome, updated_at)
			 VALUES ($1, 'old', 'host', 'logs', 'a.log', '/tmp/a.log', 'fp', 'k', 'archived', 'deleted', $2)`,
			fmt.Sprintf("reclaim-%05d", i), updated,
		); err != nil {
			t.Fatal(err)
		}
	}
	var workers sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		workers.Go(func() {
			errs <- NewRepository(repo.pool).PruneAudit(t.Context(), time.Now().Add(-24*time.Hour))
		})
	}
	workers.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"archive_jobs", "reclaim_records"} {
		var remaining int64
		if err := repo.pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&remaining); err != nil {
			t.Fatal(err)
		}
		if remaining != 0 {
			t.Fatalf("%s retained %d expired rows", table, remaining)
		}
	}
}

func TestPruneIndexPredicateMatchesTerminalJobStatuses(t *testing.T) {
	want := fmt.Sprintf("archive_jobs(updated_at,id) WHERE status IN ('%s','%s','%s');", strata.JobComplete, strata.JobFailed, strata.JobCanceled)
	if !strings.Contains(schemaSQL, want) {
		t.Fatalf("archive_jobs_prune predicate drifted from terminal job statuses; want %q", want)
	}
}

func TestPruneQueryUsesPartialIndex(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.pool, 2000)
	if _, err := repo.pool.Exec(t.Context(), "ANALYZE archive_jobs"); err != nil {
		t.Fatal(err)
	}
	tx, err := repo.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(t.Context()) }()
	if _, err := tx.Exec(t.Context(), "SET LOCAL enable_seqscan = off"); err != nil {
		t.Fatal(err)
	}
	statuses := []string{string(strata.JobComplete), string(strata.JobFailed), string(strata.JobCanceled)}
	rows, err := tx.Query(t.Context(), "EXPLAIN SELECT id FROM archive_jobs WHERE updated_at < $1 AND status = ANY($2::text[]) ORDER BY updated_at, id LIMIT $3",
		time.Now(), statuses, auditPruneBatchSize)
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	rows.Close()
	if !strings.Contains(strings.Join(plan, "\n"), "archive_jobs_prune") {
		t.Fatalf("prune query does not use archive_jobs_prune:\n%s", strings.Join(plan, "\n"))
	}
}

func explain(t *testing.T, repo *Repository, query string, args ...any) string {
	t.Helper()
	tx, err := repo.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(t.Context()) }()
	if _, err := tx.Exec(t.Context(), "SET LOCAL enable_seqscan = off"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(t.Context(), "EXPLAIN "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	rows.Close()
	return strings.Join(plan, "\n")
}

func TestRuntimeAndNodeIndexesAreUsed(t *testing.T) {
	repo := testRepository(t)
	if plan := explain(t, repo, "SELECT count(*) FROM archives WHERE state <> 'committed' AND lease_until < now()"); !strings.Contains(plan, "idx_archives_runtime") {
		t.Fatalf("runtime gauge does not use idx_archives_runtime:\n%s", plan)
	}
	if plan := explain(t, repo, "SELECT machine_id FROM agent_nodes WHERE lease_until > clock_timestamp() ORDER BY lease_until DESC"); !strings.Contains(plan, "agent_nodes_lease") {
		t.Fatalf("node lookup does not use agent_nodes_lease:\n%s", plan)
	}
}

func TestNodeLeaseLifecycle(t *testing.T) {
	repo := testRepository(t)
	ctx := t.Context()
	node := strata.NodeLease{MachineID: "m1", InstanceID: "old", AdvertiseURL: "10.0.0.1:9090", Sources: []string{"api"}, Version: "v2"}
	if err := repo.RenewNode(ctx, node, time.Minute); err != nil {
		t.Fatal(err)
	}
	node.InstanceID = "new"
	if err := repo.RenewNode(ctx, node, time.Minute); err != nil {
		t.Fatal(err)
	}
	// A late shutdown of the old process must not remove the new one.
	if err := repo.ReleaseNode(ctx, "m1", "old"); err != nil {
		t.Fatal(err)
	}
	nodes, err := repo.ListActiveNodes(ctx)
	if err != nil || len(nodes) != 1 || nodes[0].InstanceID != "new" || nodes[0].Sources[0] != "api" {
		t.Fatalf("nodes=%+v err=%v", nodes, err)
	}
	if err := repo.RenewNode(ctx, strata.NodeLease{MachineID: "gone", InstanceID: "x", AdvertiseURL: "u"}, -2*time.Hour); err != nil {
		t.Fatal(err)
	}
	if nodes, _ := repo.ListActiveNodes(ctx); len(nodes) != 1 {
		t.Fatalf("expired node listed: %+v", nodes)
	}
	if n, err := repo.PruneExpiredNodes(ctx, time.Hour); err != nil || n != 1 {
		t.Fatalf("pruned=%d err=%v", n, err)
	}
	if err := repo.ReleaseNode(ctx, "m1", "new"); err != nil {
		t.Fatal(err)
	}
	if nodes, _ := repo.ListActiveNodes(ctx); len(nodes) != 0 {
		t.Fatalf("released node listed: %+v", nodes)
	}
}
