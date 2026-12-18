package postgres

import (
	"context"
	"slices"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

// A file matches a time window when its creation-to-last-write span overlaps
// it, so a daily log created at midnight is found for an hour at noon.
func TestQueryTimeRangeMatchesFileSpan(t *testing.T) {
	repo := testRepository(t)
	rows := []fileRecord{
		{Name: "daily.log", Metadata: metadataRecord{BirthTime: 0 * 3600, ModifyTime: 23 * 3600}},
		{Name: "before.log", Metadata: metadataRecord{BirthTime: 1 * 3600, ModifyTime: 9 * 3600}},
		{Name: "inside.log", Metadata: metadataRecord{BirthTime: 10*3600 + 60, ModifyTime: 10*3600 + 120}},
		{Name: "after.log", Metadata: metadataRecord{BirthTime: 11 * 3600, ModifyTime: 13 * 3600}},
		{Name: "no-mtime.log", Metadata: metadataRecord{BirthTime: 10*3600 + 30}},
	}
	for i := range rows {
		rows[i].MachineID, rows[i].SourceName, rows[i].Fingerprint = "m", "logs", rows[i].Name
		rows[i].Object = objectRecord{Key: rows[i].Name}
		rows[i].State = strata.ArchiveCommitted
	}
	if err := repo.db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	page, err := repo.Query(context.Background(), strata.Filter{SourceName: "logs", TimeRange: strata.TimeRange{Start: 10 * 3600, End: 11 * 3600}}, strata.PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range page.Files {
		names = append(names, f.Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"daily.log", "inside.log", "no-mtime.log"}) {
		t.Fatalf("names=%v", names)
	}
}
