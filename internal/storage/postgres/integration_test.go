package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kochabx/strata/internal/strata"
)

// Tests create and remove their own schema; STRATA_TEST_POSTGRES_DSN must point
// to a dedicated test database with CREATE privileges.
func testDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("STRATA_TEST_POSTGRES_DSN")
	if dsn == "" {
		if os.Getenv("STRATA_REQUIRE_INTEGRATION") == "1" {
			t.Fatal("integration service configuration is required")
		}
		t.Skip("set STRATA_TEST_POSTGRES_DSN to run PostgreSQL integration tests")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "strata_test_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	return pool
}

type seedArchive struct {
	MachineID    string
	SourceName   string
	DisplayGroup string
	Name         string
	Fingerprint  string
	Size         int64
	BirthTime    int64
	ModifyTime   int64
	ObjectKey    string
	ObjectSize   int64
	Compressed   bool
	State        strata.ArchiveState
	LeaseToken   string
	LeaseUntil   *time.Time
}

func seedArchives(t *testing.T, pool *pgxpool.Pool, rows []seedArchive) {
	t.Helper()
	ctx := context.Background()
	for _, r := range rows {
		state := r.State
		if state == "" {
			state = strata.ArchiveCommitted
		}
		if _, err := pool.Exec(ctx, `
INSERT INTO archives (
	machine_id, source_name, display_group, name, fingerprint,
	meta_size, meta_birth_time, meta_modify_time, meta_change_time, meta_access_time,
	object_key, object_size, object_compressed, state, lease_token, lease_until,
	created_at, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,0,0,$9,$10,$11,$12,$13,$14,0,0)`,
			r.MachineID, r.SourceName, r.DisplayGroup, r.Name, r.Fingerprint,
			r.Size, r.BirthTime, r.ModifyTime,
			r.ObjectKey, r.ObjectSize, r.Compressed, string(state), r.LeaseToken, r.LeaseUntil,
		); err != nil {
			t.Fatal(err)
		}
	}
}

func testRepository(t *testing.T) *Repository {
	t.Helper()
	db := testDatabase(t)
	if err := NewMigrator(db).Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return NewRepository(db)
}

func TestPostgresConcurrentMigrations(t *testing.T) {
	db := testDatabase(t)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Go(func() { errs <- NewMigrator(db).Migrate(context.Background()) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := CheckSchema(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if err := NewMigrator(db).Migrate(context.Background()); err != nil {
		t.Fatalf("repeat initialization: %v", err)
	}
}

func TestPostgresReRunsMigrationWithoutLosingArchives(t *testing.T) {
	db := testDatabase(t)
	ctx := t.Context()
	if err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO archives
		(machine_id,source_name,name,fingerprint,meta_size,meta_birth_time,meta_change_time,meta_access_time,object_key,object_size,created_at,updated_at)
		VALUES ('node','source','app.log','hash',10,1,2,3,'archive',10,1,1)`); err != nil {
		t.Fatal(err)
	}
	if err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var size int64
	if err := db.QueryRow(ctx, "SELECT meta_size FROM archives WHERE object_key = 'archive'").Scan(&size); err != nil || size != 10 {
		t.Fatalf("existing archive size=%d, err=%v", size, err)
	}
}

func TestPostgresLeaseRecoveryAndFencing(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	candidate := &strata.File{
		MachineID:   "host",
		SourceName:  "files",
		Name:        "app.log",
		Fingerprint: "fingerprint",
		Object:      strata.ArchivedObject{Key: "app/log", Compressed: false},
	}
	first, err := repo.Reserve(ctx, candidate, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.pool.Exec(ctx, "UPDATE archives SET lease_until = $1 WHERE id = $2", time.Now().Add(-time.Minute), first.ID); err != nil {
		t.Fatal(err)
	}
	next, err := repo.Reserve(ctx, candidate, "")
	if err != nil {
		t.Fatal(err)
	}
	if next.Object.Key != first.Object.Key || next.LeaseToken == first.LeaseToken {
		t.Fatal("replacement changed object key or reused stale lease token")
	}
	if err := repo.MarkUploaded(ctx, first); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("stale write=%v", err)
	}
	next.Object.Size = 12
	if err := repo.MarkUploaded(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := repo.Release(ctx, next.ID, next.LeaseToken); err != nil {
		t.Fatal(err)
	}
	resumed, err := repo.Reserve(ctx, candidate, "")
	if err != nil {
		t.Fatal(err)
	}
	if resumed.State != strata.ArchiveUploaded || resumed.Object.Key != next.Object.Key || resumed.Object.Size != 12 {
		t.Fatalf("resume=%+v", resumed)
	}
	if err := repo.Renew(ctx, resumed.ID, resumed.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if err := repo.Commit(ctx, resumed.ID, resumed.LeaseToken); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresConcurrentReservation(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	var won atomic.Int32
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, err := repo.Reserve(ctx, &strata.File{
				MachineID:   "host",
				SourceName:  "files",
				Name:        "log",
				Fingerprint: "fp",
				Object:      strata.ArchivedObject{Key: "key", Compressed: false},
			}, "")
			if err == nil {
				won.Add(1)
			} else if !errors.Is(err, strata.ErrArchiveBusy) {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if won.Load() != 1 {
		t.Fatalf("reservations=%d", won.Load())
	}
}

func TestPostgresQueryAndStreaming(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	for i, name := range []string{"Error_100%.log", "nested/" + strings.Repeat("long", 90) + ".log", "error.log"} {
		entry, err := repo.Reserve(ctx, &strata.File{
			MachineID:   "host",
			SourceName:  "files",
			Name:        name,
			Fingerprint: fmt.Sprint(i),
			Metadata:    strata.FileMetadata{BirthTime: 100},
			Object:      strata.ArchivedObject{Key: "prefix/" + fmt.Sprint(i), Compressed: false},
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.MarkUploaded(ctx, entry); err != nil {
			t.Fatal(err)
		}
		if err := repo.Commit(ctx, entry.ID, entry.LeaseToken); err != nil {
			t.Fatal(err)
		}
	}
	page, err := repo.Query(ctx, strata.Filter{Contains: "_100%"}, strata.PageRequest{Limit: 1})
	if err != nil || len(page.Files) != 1 || page.Files[0].Name != "Error_100%.log" {
		t.Fatalf("contains=%+v err=%v", page, err)
	}
	page, err = repo.Query(ctx, strata.Filter{Pattern: "^error"}, strata.PageRequest{})
	if err != nil || len(page.Files) != 1 {
		t.Fatalf("regex=%+v err=%v", page, err)
	}
	var ids []int64
	cursor := ""
	for {
		page, err := repo.Query(ctx, strata.Filter{}, strata.PageRequest{Limit: 1, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range page.Files {
			ids = append(ids, e.ID)
		}
		cursor = page.NextCursor
		if cursor == "" {
			break
		}
	}
	if len(ids) != 3 || ids[0] <= ids[1] || ids[1] <= ids[2] {
		t.Fatalf("pagination=%v", ids)
	}
	var names []string
	if err := repo.Walk(ctx, strata.Filter{}, func(e *strata.File) error {
		names = append(names, e.Name)
		return nil
	}); err != nil || len(names) != 3 {
		t.Fatalf("walk=%v err=%v", names, err)
	}
	cause := errors.New("stop")
	if err := repo.Walk(ctx, strata.Filter{}, func(*strata.File) error { return cause }); !errors.Is(err, cause) {
		t.Fatalf("walk callback=%v", err)
	}
}

func TestPostgresSchemaInitializationRollsBackFailure(t *testing.T) {
	db := testDatabase(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE reclaim_records (id text PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if err := NewMigrator(db).Migrate(ctx); err == nil {
		t.Fatal("incomplete table accepted")
	}
	var archivesTable *string
	if err := db.QueryRow(ctx, "SELECT to_regclass('archives')").Scan(&archivesTable); err != nil {
		t.Fatal(err)
	}
	if archivesTable != nil {
		t.Fatal("failed initialization left partial schema")
	}
	if _, err := db.Exec(ctx, "DROP TABLE reclaim_records"); err != nil {
		t.Fatal(err)
	}
	if err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := CheckSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresInventoryIncludesPendingKeysAndEscapesPrefix(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	for i, key := range []string{"logs/100%_/one", "logs/100XX/two"} {
		if _, err := repo.Reserve(ctx, &strata.File{
			MachineID:   "host",
			SourceName:  "files",
			Name:        fmt.Sprint(i),
			Fingerprint: "fp",
			Object:      strata.ArchivedObject{Key: key, Compressed: false},
		}, ""); err != nil {
			t.Fatal(err)
		}
	}
	var keys []string
	if err := repo.WalkObjectKeys(ctx, "logs/100%_/", func(key string) error {
		keys = append(keys, key)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || !strings.HasPrefix(keys[0], "logs/100%_/") {
		t.Fatalf("inventory keys=%v", keys)
	}
	page, err := repo.Query(ctx, strata.Filter{}, strata.PageRequest{})
	if err != nil || len(page.Files) != 0 {
		t.Fatalf("pending records leaked to query: %+v %v", page, err)
	}
}

func TestPostgresWalkReleasesConnectionAndBoundsNewInserts(t *testing.T) {
	repo := testRepository(t)
	cfg := repo.pool.Config().Copy()
	cfg.MaxConns = 1
	singlePool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer singlePool.Close()
	singleRepo := NewRepository(singlePool)
	records := make([]seedArchive, 260)
	for i := range records {
		records[i] = seedArchive{
			MachineID:   "host",
			SourceName:  "files",
			Name:        "log",
			Fingerprint: fmt.Sprint(i),
			State:       strata.ArchiveCommitted,
			BirthTime:   int64(i / 2),
			ObjectKey:   fmt.Sprint(i),
		}
	}
	seedArchives(t, singlePool, records)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var seen []int64
	err = singleRepo.Walk(ctx, strata.Filter{}, func(entry *strata.File) error {
		// This would block with maxOpenConns=1 if Walk kept its query open.
		var count int64
		if err := singlePool.QueryRow(ctx, "SELECT count(*) FROM archives").Scan(&count); err != nil {
			return err
		}
		if len(seen) == 0 {
			seedArchives(t, singlePool, []seedArchive{{
				MachineID:   "host",
				SourceName:  "files",
				Name:        "log",
				Fingerprint: "late",
				State:       strata.ArchiveCommitted,
				BirthTime:   1000,
				ObjectKey:   "late",
			}})
		}
		seen = append(seen, entry.ID)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != 260 {
		t.Fatalf("walk included late insert or lost records: count=%d", len(seen))
	}
	for i := 1; i < len(seen); i++ {
		if seen[i] <= seen[i-1] {
			t.Fatalf("walk duplicated or reordered: %v", seen)
		}
	}
}

func TestPostgresSourceIdentityAndDisplayGroup(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	for _, source := range []string{"logs", "backups"} {
		candidate := &strata.File{
			MachineID:    "host",
			SourceName:   source,
			DisplayGroup: "Human readable",
			Name:         "team/file.bin",
			Fingerprint:  "same-fingerprint",
			Object: strata.ArchivedObject{
				Key:        source + "/team/same-fingerprint.file.bin",
				Compressed: false,
			},
		}
		reservation, err := repo.Reserve(ctx, candidate, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.MarkUploaded(ctx, reservation); err != nil {
			t.Fatal(err)
		}
		if err := repo.Commit(ctx, reservation.ID, reservation.LeaseToken); err != nil {
			t.Fatal(err)
		}
	}
	criteria := strata.Filter{DisplayGroup: "Human readable"}
	first, err := repo.Query(ctx, criteria, strata.PageRequest{Limit: 1})
	if err != nil || len(first.Files) != 1 || first.NextCursor == "" {
		t.Fatalf("first page: %+v %v", first, err)
	}
	second, err := repo.Query(ctx, criteria, strata.PageRequest{Limit: 1, Cursor: first.NextCursor})
	if err != nil || len(second.Files) != 1 || second.Files[0].ID == first.Files[0].ID {
		t.Fatalf("second page: %+v %v", second, err)
	}
	missing, err := repo.Query(ctx, strata.Filter{DisplayGroup: "Human"}, strata.PageRequest{})
	if err != nil || len(missing.Files) != 0 {
		t.Fatalf("group filter must be exact: %+v %v", missing, err)
	}
	for _, source := range []string{"logs", "backups"} {
		page, err := repo.Query(ctx, strata.Filter{SourceName: source, DisplayGroup: "Human readable"}, strata.PageRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Files) != 1 || page.Files[0].SourceName != source || page.Files[0].DisplayGroup != "Human readable" || page.Files[0].Name != "team/file.bin" {
			t.Fatalf("page=%+v", page)
		}
	}
}

func TestPostgresMatchingCopies(t *testing.T) {
	repo := testRepository(t)
	records := []seedArchive{
		{MachineID: "host", SourceName: "logs", Name: "a.log", Fingerprint: "first", State: strata.ArchiveCommitted, BirthTime: 1, Size: 7, ObjectKey: "first"},
		{MachineID: "host", SourceName: "logs", Name: "a.log", Fingerprint: "latest", State: strata.ArchiveCommitted, BirthTime: 1, Size: 8, ObjectKey: "latest"},
		{MachineID: "other", SourceName: "logs", Name: "a.log", Fingerprint: "empty", State: strata.ArchiveCommitted, BirthTime: 2, ObjectKey: "empty"},
	}
	seedArchives(t, repo.pool, records)
	keys := make([]strata.ArchiveIdentity, 502)
	for i := range keys {
		keys[i] = strata.ArchiveIdentity{MachineID: "missing", SourceName: "logs", Name: fmt.Sprint(i), Fingerprint: "absent"}
	}
	for i, record := range records {
		keys[i] = strata.ArchiveIdentity{MachineID: record.MachineID, SourceName: record.SourceName, Name: record.Name, Fingerprint: record.Fingerprint}
	}
	keys[501] = keys[2]
	copies, err := repo.MatchingCopies(t.Context(), strata.Filter{TimeRange: strata.TimeRange{Start: 2}}, keys)
	if err != nil || len(copies) != 1 || !copies[keys[2]] {
		t.Fatalf("copies=%v err=%v", copies, err)
	}
}
