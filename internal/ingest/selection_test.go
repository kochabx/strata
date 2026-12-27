package ingest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

func TestUploadSelectionAndLocalRetention(t *testing.T) {
	for _, tc := range []struct {
		name, file              string
		age                     time.Duration
		delete                  bool
		retention               time.Duration
		uploadErr               error
		wantDeleted, wantUpload bool
	}{
		{
			name:        "included",
			file:        "app.log",
			delete:      true,
			retention:   7 * 24 * time.Hour,
			wantDeleted: true,
			wantUpload:  true,
		},
		{
			name:        "excluded expired",
			file:        "debug.log",
			age:         8 * 24 * time.Hour,
			delete:      true,
			retention:   7 * 24 * time.Hour,
			wantDeleted: true,
		},
		{
			name:      "excluded fresh",
			file:      "debug.log",
			age:       time.Hour,
			delete:    true,
			retention: 7 * 24 * time.Hour,
		},
		{
			name:        "not included expired",
			file:        "app.tmp",
			age:         8 * 24 * time.Hour,
			delete:      true,
			retention:   7 * 24 * time.Hour,
			wantDeleted: true,
		},
		{
			name:        "retain archived files still cleans excluded files",
			file:        "debug.log",
			age:         8 * 24 * time.Hour,
			retention:   7 * 24 * time.Hour,
			wantDeleted: true,
		},
		{name: "retention disabled", file: "debug.log", age: 8 * 24 * time.Hour, delete: true},
		{
			name:       "upload failure retains old source",
			file:       "app.log",
			age:        8 * 24 * time.Hour,
			delete:     true,
			retention:  7 * 24 * time.Hour,
			uploadErr:  errors.New("failed"),
			wantUpload: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, tc.file)
			if err := os.WriteFile(path, []byte("hello"), 0600); err != nil {
				t.Fatal(err)
			}
			modified := time.Now().Add(-tc.age)
			if err := os.Chtimes(path, modified, modified); err != nil {
				t.Fatal(err)
			}
			locker := fs.NewFileLocker()
			store := &failingArchiveStorage{putErr: tc.uploadErr}
			repo := &countingFileRepository{}
			cfg := Config{
				Sources: []strata.SourceConfig{
					{
						Name: "default",
						Path: dir,
						Policy: strata.SourcePolicy{
							Compressed:        false,
							Include:           []string{`\.log$`},
							Exclude:           []string{`(^|/)debug\.log$`},
							DeleteSource:      tc.delete,
							ExcludedRetention: tc.retention,
						},
					},
				},
			}
			service, err := NewService(cfg, repo, store, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), NewPusher(store, nil, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			_, err = service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{path}})
			if (err != nil) != (tc.uploadErr != nil) {
				t.Fatalf("Archive: %v", err)
			}
			_, statErr := os.Stat(path)
			if os.IsNotExist(statErr) != tc.wantDeleted {
				t.Fatalf("source deleted=%v want=%v", os.IsNotExist(statErr), tc.wantDeleted)
			}
			if (store.uploads > 0) != tc.wantUpload {
				t.Fatalf("uploads=%d", store.uploads)
			}
			if !tc.wantUpload && repo.created.Load() != 0 {
				t.Fatal("excluded file wrote metadata")
			}
			if locker.IsLocked(path) {
				t.Fatal("source lock leaked")
			}
		})
	}
}

func TestPeriodicReclaimBypassesUploadAgeGatesButHonorsScannerIgnore(t *testing.T) {
	dir := t.TempDir()
	old := time.Now().Add(-8 * 24 * time.Hour)
	for _, name := range []string{"expired.tmp", "empty.tmp", "fresh.tmp", "ignored.tmp", "upload.log"} {
		content := []byte("hello")
		if name == "empty.tmp" {
			content = nil
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, content, 0600); err != nil {
			t.Fatal(err)
		}
		if name != "fresh.tmp" {
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	locker := fs.NewFileLocker()
	store := &failingArchiveStorage{}
	repo := &countingFileRepository{}
	cfg := Config{
		Sources: []strata.SourceConfig{
			{
				Name:    "default",
				Path:    dir,
				MinAge:  24 * time.Hour,
				MinIdle: 24 * time.Hour,
				Policy: strata.SourcePolicy{
					Compressed:        false,
					Include:           []string{`\.log$`},
					DeleteSource:      true,
					ExcludedRetention: 7 * 24 * time.Hour,
				},
			},
		},
	}
	scanner := fs.NewScanner(fs.ScannerConfig{
		IgnorePatterns: []string{`ignored\.tmp$`},
	}, locker)
	service, err := NewService(cfg, repo, store, scanner, fs.NewProcessor(locker), NewPusher(store, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	stream, err := service.planner.Discover(context.Background(), &Command{Trigger: strata.TriggerScheduled, Policy: strata.ScheduledPolicy()})
	if err != nil {
		t.Fatal(err)
	}
	current, err := service.taskTracker.Create(archiveProgress{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.startArchiveTask(context.Background(), current.ID(), stream, &Command{Trigger: strata.TriggerScheduled, Policy: strata.ScheduledPolicy()}, func() {}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"expired.tmp", "empty.tmp", "fresh.tmp", "ignored.tmp", "upload.log"} {
		_, err := os.Stat(filepath.Join(dir, name))
		wantDeleted := name == "expired.tmp" || name == "empty.tmp"
		if os.IsNotExist(err) != wantDeleted {
			t.Fatalf("%s deleted=%v want=%v", name, os.IsNotExist(err), wantDeleted)
		}
		if locker.IsLocked(filepath.Join(dir, name)) {
			t.Fatalf("lock leaked: %s", name)
		}
	}
	if store.uploads != 0 {
		t.Fatal("upload age gates bypassed for included file")
	}
}
