package postgres

import (
	"context"
	"fmt"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestWalkLatestFiltersVersionsAndPaginatesLogicalFiles(t *testing.T) {
	repo := testRepository(t)
	sqlDB, err := repo.db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	var rows []fileRecord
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
			rows = append(
				rows,
				fileRecord{
					MachineID:    fmt.Sprint(version),
					SourceName:   "logs",
					Name:         fmt.Sprintf("%04d.log", i),
					Fingerprint:  fmt.Sprint(version),
					DisplayGroup: fmt.Sprint(version),
					Metadata:     metadataRecord{BirthTime: birth},
					Object:       objectRecord{Key: fmt.Sprintf("logs/%d/%d", i, version), Compressed: false},
					State:        state,
				},
			)
		}
	}
	if err := repo.db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	count := 0
	err = repo.WalkLatest(ctx, strata.Filter{SourceName: "logs"}, func(entry *strata.File) error {
		if entry.Name != fmt.Sprintf("%04d.log", count) || entry.Fingerprint != "1" {
			return fmt.Errorf("wrong selected version: %+v", entry)
		}
		count++
		// Uses the sole connection, proving callbacks never hold a database cursor.
		if err := repo.db.Exec("SELECT 1").Error; err != nil {
			return err
		}
		if count == 1 {
			return repo.db.Create(
				&fileRecord{
					MachineID:   "new",
					SourceName:  "logs",
					Name:        "later.log",
					Fingerprint: "new",
					State:       strata.ArchiveCommitted,
					Object:      objectRecord{Key: "later", Compressed: false},
				},
			).Error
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
		err := repo.WalkLatest(ctx, criteria, func(entry *strata.File) error {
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
