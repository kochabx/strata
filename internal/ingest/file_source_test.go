package ingest

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

func TestFileSourcePreviewArchiveAndRestore(t *testing.T) {
	for _, tc := range []struct {
		name             string
		trigger          strata.ArchiveTrigger
		policy           strata.ArchivePolicy
		explicit, remove bool
	}{
		{name: "source", trigger: strata.TriggerManual, policy: strata.ManualPolicy()},
		{name: "explicit file", trigger: strata.TriggerManual, policy: strata.ManualPolicy(), explicit: true},
		{name: "scheduled", trigger: strata.TriggerScheduled, policy: strata.ScheduledPolicy()},
		{name: "disk pressure", trigger: strata.TriggerDiskPressure, policy: strata.DiskPressurePolicy()},
		{name: "delete after commit", trigger: strata.TriggerManual, policy: strata.ManualPolicy(), remove: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeSourceFile(t, dir, "app.log", []byte("single log\n"))
			sibling := writeSourceFile(t, dir, "other.log", []byte("do not archive\n"))
			cfg := Config{
				Sources: []strata.SourceConfig{
					{Name: "logs", Path: path, Policy: strata.SourcePolicy{Compressed: true, DeleteSource: tc.remove, Include: []string{`^app\.log$`}}},
				},
			}
			locker := fs.NewFileLocker()
			var preview []strata.PreviewEntry
			err := Preview(
				context.Background(),
				cfg,
				fs.NewScanner(fs.ScannerConfig{}, locker),
				fs.NewProcessor(locker),
				&Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "logs"},
				func(entry strata.PreviewEntry) error {
					preview = append(preview, entry)
					return nil
				},
			)
			if err != nil || len(preview) != 1 || preview[0].Path != "app.log" {
				t.Fatalf("preview=%+v err=%v", preview, err)
			}
			repo := &protocolRepository{}
			store := &protocolStore{objects: map[string][]byte{}}
			service, err := newTestArchiveService(t, cfg, repo, store)
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			command := &Command{Trigger: tc.trigger, Policy: tc.policy, SourceName: "logs"}
			if tc.policy.StopAtWatermark {
				command.DiskLowWatermark = 70
				service.diskUsage = func(string) (*strata.DiskUsage, error) {
					return &strata.DiskUsage{UsedPercent: 85, Available: 100}, nil
				}
			}
			if tc.explicit {
				command.Paths = []string{path}
			}
			if _, err := service.Run(context.Background(), command); err != nil {
				t.Fatal(err)
			}
			if repo.entry == nil || repo.entry.State != strata.ArchiveCommitted || repo.entry.Name != "app.log" || len(store.objects) != 1 {
				t.Fatalf("reservation=%+v objects=%d", repo.entry, len(store.objects))
			}
			if repo.entry.Object.Key != preview[0].ObjectKey {
				t.Fatalf("preview key=%s uploaded key=%s", preview[0].ObjectKey, repo.entry.Object.Key)
			}
			if _, err := os.Stat(sibling); err != nil {
				t.Fatalf("sibling affected: %v", err)
			}
			_, err = os.Stat(path)
			if tc.remove && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("committed file retained: %v", err)
			}
			if !tc.remove && err != nil {
				t.Fatalf("retained file missing: %v", err)
			}
			object := store.objects[repo.entry.Object.Key]
			reader, err := content.OpenReaderAt(bytes.NewReader(object), int64(len(object)), repo.entry.Object.Compressed)
			if err != nil {
				t.Fatal(err)
			}
			lines, err := reader.ReadLines(t.Context(), 1, 10)
			if err != nil || len(lines) != 1 || lines[0].Text != "single log" {
				t.Fatalf("archived object lines=%+v err=%v", lines, err)
			}
		})
	}
}
