package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kochabx/strata/internal/strata"
)

func TestEscapeLikePattern(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "plain", in: "error", want: "error"},
		{name: "percent", in: "app%log", want: `app\%log`},
		{name: "underscore", in: "app_log", want: `app\_log`},
		{name: "backslash", in: `app\log`, want: `app\\log`},
		{name: "mixed", in: `a%b_c\d`, want: `a\%b\_c\\d`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := escapeLikePattern(tt.in); got != tt.want {
				t.Fatalf("escapeLikePattern() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRepositoryLeaseLifecycle(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	candidate := &strata.File{
		MachineID:   "machine-1",
		SourceName:  "files",
		Name:        "app.log",
		Fingerprint: "abc123",
		Object:      strata.ArchivedObject{Key: "app/abc123.log", Compressed: false},
	}
	entry, err := repo.Reserve(ctx, candidate, "")
	if err != nil {
		t.Fatal(err)
	}
	if entry.State != strata.ArchivePending || entry.LeaseToken == "" {
		t.Fatalf("invalid reservation: %+v", entry)
	}
	if _, err := repo.Reserve(ctx, candidate, ""); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("concurrent reserve: %v", err)
	}
	if err := repo.Commit(ctx, entry.ID, entry.LeaseToken); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("committed pending: %v", err)
	}
	entry.Object.Size = 42
	if err := repo.MarkUploaded(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if err := repo.Commit(ctx, entry.ID, entry.LeaseToken); err != nil {
		t.Fatal(err)
	}
	found, err := repo.FindByIdentity(ctx, candidate.Identity())
	if err != nil {
		t.Fatal(err)
	}
	if found.State != strata.ArchiveCommitted || found.Object.Size != 42 || found.LeaseToken != "" {
		t.Fatalf("found=%+v", found)
	}
	// A stale uploader cannot change metadata after commit.
	if err := repo.MarkUploaded(ctx, entry); !errors.Is(err, strata.ErrArchiveBusy) {
		t.Fatalf("stale writer: %v", err)
	}
	candidate.MachineID = "machine-2"
	if _, err := repo.Reserve(ctx, candidate, ""); err != nil {
		t.Fatalf("machine identity: %v", err)
	}
}

func TestRepositoryRejectsNilArchive(t *testing.T) {
	if _, err := testRepository(t).Reserve(context.Background(), nil, ""); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("nil reservation: %v", err)
	}
}

func TestReservationPreservesLongCallerObjectKey(t *testing.T) {
	repo := testRepository(t)
	key := "files/sub/" + strings.Repeat("a", 1024) + ".log"
	candidate := &strata.File{
		MachineID:   "host",
		SourceName:  "files",
		Name:        "sub/file.log",
		Fingerprint: "fp",
		Object:      strata.ArchivedObject{Key: key, Compressed: false},
	}
	reservation, err := repo.Reserve(context.Background(), candidate, "")
	if err != nil {
		t.Fatal(err)
	}
	if reservation.Object.Key != key {
		t.Fatalf("repository changed object identity: got %s want %s", reservation.Object.Key, key)
	}
	if reservation.LeaseToken == "" || strings.Contains(key, reservation.LeaseToken) {
		t.Fatal("object identity coupled to lease")
	}
}

func TestQueryErrorClassifiesRegexAndCancellation(t *testing.T) {
	invalid := &pgconn.PgError{Code: "2201B", Message: "invalid regex"}
	if !errors.Is(queryError(context.Background(), invalid), strata.ErrInvalidInput) {
		t.Fatal("invalid regex not classified")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if !errors.Is(queryError(ctx, invalid), context.Canceled) {
		t.Fatal("cancellation not preserved")
	}
	other := errors.New("database unavailable")
	if !errors.Is(queryError(context.Background(), other), other) {
		t.Fatal("database error lost")
	}
}

func TestWalkObjectKeysReleasesConnectionAndExcludesNewInserts(t *testing.T) {
	repo := testRepository(t)
	cfg := repo.pool.Config().Copy()
	cfg.MaxConns = 1
	singlePool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer singlePool.Close()
	singleRepo := NewRepository(singlePool)
	for i := range 260 {
		entry := &strata.File{
			MachineID:   "walk-host",
			SourceName:  "files",
			Name:        fmt.Sprint(i),
			Fingerprint: fmt.Sprint(i),
			Object:      strata.ArchivedObject{Key: fmt.Sprintf("walk/%d", i), Compressed: false},
		}
		if _, err := singleRepo.Reserve(context.Background(), entry, ""); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	count := 0
	err = singleRepo.WalkObjectKeys(ctx, "walk/", func(string) error {
		count++
		// Requires the sole connection, proving the cursor was released.
		var one int
		if err := singlePool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
			return err
		}
		if count == 1 {
			_, err := singleRepo.Reserve(ctx, &strata.File{
				MachineID:   "walk-host",
				SourceName:  "files",
				Name:        "new",
				Fingerprint: "new",
				Object:      strata.ArchivedObject{Key: "walk/new", Compressed: false},
			}, "")
			return err
		}
		return nil
	})
	if err != nil || count != 260 {
		t.Fatalf("count=%d err=%v", count, err)
	}
}

func TestBuildFilterWhereAndSchemaBaseline(t *testing.T) {
	w, err := buildFilterWhere(strata.Filter{
		MachineID:    "m1",
		SourceName:   "logs",
		DisplayGroup: "api",
		Contains:     "err_100%",
	})
	if err != nil {
		t.Fatal(err)
	}
	sql := w.sql()
	if !strings.Contains(sql, "state = 'committed'") || strings.Contains(sql, "deleted_at") {
		t.Fatalf("unexpected filter SQL: %s", sql)
	}
	if len(w.args) != 4 {
		t.Fatalf("args=%v, want 4", w.args)
	}
	if strings.Contains(schemaSQL, "deleted_at") || strings.Contains(schemaSQL, "idx_archives_recovery") {
		t.Fatal("schema.sql still contains removed columns or redundant indexes")
	}
}
