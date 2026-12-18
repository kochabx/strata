package postgres

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/strata"
)

type globalRestoreObjects map[string]string

func (s globalRestoreObjects) Get(_ context.Context, key string, out io.Writer) error {
	body, ok := s[key]
	if !ok {
		return fmt.Errorf("missing object %s", key)
	}
	_, err := io.WriteString(out, body)
	return err
}

func TestGlobalSourceRestoresFromMultipleMachines(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	store := globalRestoreObjects{}
	ids := make([]int64, 0, 2)
	for i, host := range []string{"host-a", "host-b"} {
		key := fmt.Sprintf("global/shared/fp-%s.file", host)
		candidate := &strata.File{
			MachineID:   host,
			SourceName:  "global",
			Name:        "shared/file",
			Fingerprint: "same-snapshot",
			Metadata:    strata.FileMetadata{BirthTime: int64(i + 1)},
			Object:      strata.ArchivedObject{Key: key, Compressed: false},
		}
		reserved, err := repo.Reserve(ctx, candidate, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.MarkUploaded(ctx, reserved); err != nil {
			t.Fatal(err)
		}
		if err := repo.Commit(ctx, reserved.ID, reserved.LeaseToken); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, reserved.ID)
		store[reserved.Object.Key] = host
	}
	if ids[0] == ids[1] {
		t.Fatal("producer snapshots collapsed")
	}
	// Simulate producer clock skew in persisted metadata.
	if err := repo.db.Model(&fileRecord{}).Where("id = ?", ids[0]).UpdateColumn("created_at", int64(1<<50)).Error; err != nil {
		t.Fatal(err)
	}
	for _, mode := range []restore.Mode{restore.ModeLatest, restore.ModeMerge} {
		t.Run(string(mode), func(t *testing.T) {
			output := t.TempDir()
			service, err := restore.NewService(restore.Config{Output: output, Mode: mode, Decompress: true, Workers: 2}, repo, store)
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			if err := service.Restore(ctx, &restore.Command{Criteria: strata.Filter{SourceName: "global"}}); err != nil {
				t.Fatal(err)
			}
			expected := map[string]string{"global/shared/file": "host-b"}
			if mode == restore.ModeMerge {
				expected["global/shared/file"] = "host-a" + string(byte(10)) + "host-b"
			}
			for path, want := range expected {
				got, err := os.ReadFile(filepath.Join(output, path))
				if err != nil || string(got) != want {
					t.Fatalf("path=%s got=%q want=%q err=%v", path, got, want, err)
				}
			}
		})
	}
}
