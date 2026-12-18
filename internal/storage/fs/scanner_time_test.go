package fs

import (
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func TestScannerUsesInjectedClockForAgeChecks(t *testing.T) {
	now := time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC)
	scanner := &Scanner{now: func() time.Time { return now }}
	file := &strata.SourceFile{
		Metadata: strata.FileMetadata{
			BirthTime:  now.Add(-2 * time.Minute).Unix(),
			ModifyTime: now.Add(-30 * time.Second).Unix(),
		},
	}

	if !scanner.meetsMinimumCreationAge(file, time.Minute) {
		t.Fatal("file should meet minimum creation age")
	}
	if scanner.meetsMinimumModificationAge(file, time.Minute) {
		t.Fatal("file should not meet minimum modification age")
	}
}

func TestIdleAgeUsesMtimeInsteadOfCtime(t *testing.T) {
	now := time.Unix(1000, 0)
	scanner := &Scanner{now: func() time.Time { return now }}
	file := &strata.SourceFile{Metadata: strata.FileMetadata{ModifyTime: 800, ChangeTime: 999}}
	if !scanner.meetsMinimumModificationAge(file, time.Minute) {
		t.Fatal("metadata-only change reset content idle age")
	}
	file.Metadata.ModifyTime = 999
	file.Metadata.ChangeTime = 800
	if scanner.meetsMinimumModificationAge(file, time.Minute) {
		t.Fatal("recent content change was ignored")
	}
}
