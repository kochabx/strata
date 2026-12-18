package restore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestTruncatedZstdRestorePreservesExistingFile(t *testing.T) {
	payload := zstdBytes(t, []byte("restored log content\n"))
	payload = payload[:len(payload)-1]
	for _, mode := range []Mode{ModeLatest, ModeMerge} {
		t.Run(string(mode), func(t *testing.T) {
			output := t.TempDir()
			path := filepath.Join(output, "app.log")
			if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
			entry := &strata.File{
				ID:     1,
				Name:   "app.log",
				Object: strata.ArchivedObject{Key: "key", Compressed: true},
			}
			service, err := NewService(
				Config{Output: output, Decompress: true, Mode: mode},
				staticFileRepository{files: []*strata.File{entry}},
				&memoryObjectStore{objects: map[string][]byte{"key": payload}},
			)
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}}); err == nil {
				t.Fatal("truncated zstd accepted")
			}
			assertFileContent(t, path, "original")
			entries, err := os.ReadDir(output)
			if err != nil || len(entries) != 1 {
				t.Fatalf("temporary files leaked: %v error=%v", entries, err)
			}
		})
	}
}
