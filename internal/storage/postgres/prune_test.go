package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/strata"
	"gorm.io/gorm"
)

func seedPruneJobs(t *testing.T, db *gorm.DB, count int) {
	t.Helper()
	rows := make([]jobRecord, count)
	for i := range rows {
		rows[i] = jobRecord{ID: fmt.Sprintf("old-%05d", i), MachineID: "host", Status: ingest.JobComplete, UpdatedAt: time.Now().Add(-48 * time.Hour), Payload: "{}"}
	}
	if err := db.CreateInBatches(rows, 200).Error; err != nil {
		t.Fatal(err)
	}
}

func TestAuditPruningUsesBoundedBatchesAndPreservesLiveWork(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.db, 1205)
	old := time.Now().Add(-48 * time.Hour)
	for _, row := range []jobRecord{{ID: "pending", MachineID: "host", Status: ingest.JobPending, UpdatedAt: old, Payload: "{}"}, {ID: "recent", MachineID: "host", Status: ingest.JobComplete, UpdatedAt: time.Now(), Payload: "{}"}} {
		if err := repo.db.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	var affected []int64
	if err := repo.db.Callback().Raw().After("gorm:raw").Register("test:prune-batch", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "DELETE FROM archive_jobs AS jobs") {
			affected = append(affected, tx.RowsAffected)
		}
	}); err != nil {
		t.Fatal(err)
	}
	// A lock held by another transaction must not block maintenance.
	locked := repo.db.Begin()
	defer locked.Rollback()
	if err := locked.Exec("SELECT id FROM archive_jobs WHERE id='old-00000' FOR UPDATE").Error; err != nil {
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
	if err := repo.db.Model(&jobRecord{}).Count(&remaining).Error; err != nil {
		t.Fatal(err)
	}
	if remaining != 3 {
		t.Fatalf("remaining=%d; want locked + pending + recent", remaining)
	}
	if err := locked.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.PruneAudit(t.Context(), time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := repo.db.Model(&jobRecord{}).Count(&remaining).Error; err != nil {
		t.Fatal(err)
	}
	if remaining != 2 {
		t.Fatalf("rerun left %d jobs", remaining)
	}
}

func TestInterruptedPruneKeepsCommittedBatches(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.db, 1205)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := repo.db.Callback().Raw().After("gorm:raw").Register("test:interrupt-prune", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "DELETE FROM archive_jobs AS jobs") && tx.RowsAffected > 0 {
			cancel()
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := repo.PruneAudit(ctx, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatalf("prune error=%v", err)
	}
	var remaining int64
	if err := repo.db.Model(&jobRecord{}).Count(&remaining).Error; err != nil {
		t.Fatal(err)
	}
	if remaining != 1205-auditPruneBatchSize {
		t.Fatalf("committed batches lost: %d jobs remain", remaining)
	}
}

func TestConcurrentAuditPruners(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.db, 1205)
	rows := make([]reclaimRow, 1205)
	for i := range rows {
		rows[i] = reclaimRow{ID: fmt.Sprintf("reclaim-%05d", i), TaskID: "old", MachineID: "host", Phase: "archived", Outcome: "deleted", UpdatedAt: time.Now().Add(-48 * time.Hour)}
	}
	if err := repo.db.CreateInBatches(rows, 100).Error; err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		workers.Go(func() {
			errs <- NewRepository(repo.db.Session(&gorm.Session{NewDB: true})).PruneAudit(t.Context(), time.Now().Add(-24*time.Hour))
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
		if err := repo.db.Table(table).Count(&remaining).Error; err != nil {
			t.Fatal(err)
		}
		if remaining != 0 {
			t.Fatalf("%s retained %d expired rows", table, remaining)
		}
	}
}

func TestPruneIndexPredicateMatchesTerminalJobStatuses(t *testing.T) {
	want := fmt.Sprintf("archive_jobs(updated_at,id) WHERE status IN ('%s','%s','%s');", ingest.JobComplete, ingest.JobFailed, ingest.JobCanceled)
	if !strings.Contains(schemaSQL, want) {
		t.Fatalf("archive_jobs_prune predicate drifted from terminal job statuses; want %q", want)
	}
}

func TestPruneQueryUsesPartialIndex(t *testing.T) {
	repo := testRepository(t)
	seedPruneJobs(t, repo.db, 2000)
	if err := repo.db.Exec("ANALYZE archive_jobs").Error; err != nil {
		t.Fatal(err)
	}
	tx := repo.db.Begin()
	defer tx.Rollback()
	if err := tx.Exec("SET LOCAL enable_seqscan = off").Error; err != nil {
		t.Fatal(err)
	}
	var plan []string
	statuses := []ingest.JobStatus{ingest.JobComplete, ingest.JobFailed, ingest.JobCanceled}
	if err := tx.Raw("EXPLAIN SELECT id FROM archive_jobs WHERE updated_at < ? AND status IN ? ORDER BY updated_at, id LIMIT ?",
		time.Now(), statuses, auditPruneBatchSize).Scan(&plan).Error; err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(plan, "\n"), "archive_jobs_prune") {
		t.Fatalf("prune query does not use archive_jobs_prune:\n%s", strings.Join(plan, "\n"))
	}
}

func explain(t *testing.T, repo *Repository, query string, args ...any) string {
	t.Helper()
	tx := repo.db.Begin()
	defer tx.Rollback()
	if err := tx.Exec("SET LOCAL enable_seqscan = off").Error; err != nil {
		t.Fatal(err)
	}
	var plan []string
	if err := tx.Raw("EXPLAIN "+query, args...).Scan(&plan).Error; err != nil {
		t.Fatal(err)
	}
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
