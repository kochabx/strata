package postgres

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kochabx/strata/internal/strata"
)

func TestWalkLatestFiltersVersionsAndPaginatesLogicalFiles(t *testing.T) {
	repo := testRepository(t)
	cfg := repo.pool.Config().Copy()
	cfg.MaxConns = 1
	singlePool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer singlePool.Close()
	singleRepo := NewRepository(singlePool)
	var rows []seedArchive
	for i := range 260 {
		for version := range 3 {
			state := strata.ArchiveCommitted
			if version == 2 {
				state = strata.ArchivePending
			}
			birth := int64(100)
			if version == 1 {
				birth = 1
			}
			rows = append(rows, seedArchive{
				MachineID:    fmt.Sprint(version),
				SourceName:   "logs",
				Name:         fmt.Sprintf("%04d.log", i),
				Fingerprint:  fmt.Sprint(version),
				DisplayGroup: fmt.Sprint(version),
				BirthTime:    birth,
				ObjectKey:    fmt.Sprintf("logs/%d/%d", i, version),
				State:        state,
			})
		}
	}
	seedArchives(t, singlePool, rows)
	ctx := context.Background()
	count := 0
	err = singleRepo.WalkLatest(ctx, strata.Filter{SourceName: "logs"}, func(entry *strata.File) error {
		if entry.Name != fmt.Sprintf("%04d.log", count) || entry.Fingerprint != "1" {
			return fmt.Errorf("wrong selected version: %+v", entry)
		}
		count++
		// Uses the sole connection, proving callbacks never hold a database cursor.
		var one int
		if err := singlePool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
			return err
		}
		if count == 1 {
			seedArchives(t, singlePool, []seedArchive{{
				MachineID:   "new",
				SourceName:  "logs",
				Name:        "later.log",
				Fingerprint: "new",
				State:       strata.ArchiveCommitted,
				ObjectKey:   "later",
			}})
		}
		return nil
	})
	if err != nil || count != 260 {
		t.Fatalf("latest count=%d err=%v", count, err)
	}
	for _, criteria := range []strata.Filter{
		{SourceName: "logs", Name: "0000.log", TimeRange: strata.TimeRange{Start: 50, End: 150}},
		{SourceName: "logs", Name: "0000.log", DisplayGroup: "0"},
	} {
		count = 0
		err := singleRepo.WalkLatest(ctx, criteria, func(entry *strata.File) error {
			count++
			if entry.Fingerprint != "0" {
				return fmt.Errorf("selected latest before applying filter: %+v", entry)
			}
			return nil
		})
		if err != nil || count != 1 {
			t.Fatalf("filtered count=%d err=%v", count, err)
		}
	}
}
