package fs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestCreateFileEntryPreservesCompleteRelativePath(t *testing.T) {
	root := t.TempDir()
	scanner := &Scanner{machineID: "test-machine"}
	for _, relativePath := range []string{"invitation-award/pod/log/2026-10-20.txt", "root.log", "app/app/file.log"} {
		t.Run(relativePath, func(t *testing.T) {
			source := filepath.Join(root, relativePath)
			if err := os.MkdirAll(filepath.Dir(source), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(source, []byte("log\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			entry, err := scanner.CreateFileEntry(root, source)
			if err != nil {
				t.Fatal(err)
			}
			key, err := strata.BuildObjectName("files", entry.Name, "hash", true)
			if err != nil {
				t.Fatal(err)
			}
			want := filepath.Join("files", relativePath)
			want = filepath.Join(filepath.Dir(want), "hash."+filepath.Base(want)+".zst")
			if key != want || entry.SourcePath != source || entry.Name != filepath.ToSlash(relativePath) || entry.SourceName != "" {
				t.Fatalf("key = %q, want %q; source = %q", key, want, entry.SourcePath)
			}
		})
	}
}

func TestCreateFileEntryRejectsPathOutsideScanRoot(t *testing.T) {
	scanner := &Scanner{machineID: "test-machine"}
	root := t.TempDir()
	if _, err := scanner.CreateFileEntry(root, filepath.Join(root, "..", "outside.log")); err == nil {
		t.Fatal("accepted a file outside scan root")
	}
}
