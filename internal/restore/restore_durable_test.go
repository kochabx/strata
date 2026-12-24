package restore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestDurableRestoreAcrossCommitPaths(t *testing.T) {
	for _, mode := range []Mode{ModeLatest, ModeMerge} {
		for _, decompress := range []bool{false, true} {
			for _, policy := range []string{"overwrite", "skip", "fail"} {
				name := string(mode) + "/raw/" + policy
				if decompress {
					name = string(mode) + "/decoded/" + policy
				}
				t.Run(name, func(t *testing.T) {
					output := filepath.Join(t.TempDir(), "new", "output")
					entries := []*strata.File{
						{
							ID:     1,
							Name:   "nested/app.log",
							Object: strata.ArchivedObject{Key: "old", Compressed: true},
						},
						{
							ID:     2,
							Name:   "nested/app.log",
							Object: strata.ArchivedObject{Key: "new", Compressed: true},
						},
					}
					oldBody, newBody := zstdBytes(t, []byte("old\n")), zstdBytes(t, []byte("new\n"))
					cfg := Config{
						Durable:    true,
						Output:     output,
						Mode:       mode,
						Decompress: decompress,
						Existing:   policy,
					}
					storage := &memoryObjectStore{objects: map[string][]byte{
						"old": oldBody,
						"new": newBody,
					}}
					service, err := NewService(cfg, staticFileRepository{files: entries}, storage)
					if err != nil {
						t.Fatal(err)
					}
					defer service.Close()
					command := &Command{Criteria: strata.Filter{Name: "nested/app.log"}}
					result, err := service.RestoreWithResult(context.Background(), command)
					if err != nil || result.Restored != 1 {
						t.Fatalf("result=%+v err=%v", result, err)
					}
					target := "nested/app.log"
					want := newBody
					if decompress {
						want = []byte("new\n")
					}
					if mode == ModeMerge {
						if decompress {
							want = []byte("old\nnew\n")
						} else {
							want = append(append([]byte{}, oldBody...), newBody...)
						}
					} else if !decompress {
						target += ".zst"
					}
					body, err := os.ReadFile(filepath.Join(output, target))
					if err != nil || string(body) != string(want) {
						t.Fatalf("content mismatch: %v", err)
					}
					result, err = service.RestoreWithResult(context.Background(), command)
					switch policy {
					case "fail":
						if !errors.Is(err, os.ErrExist) {
							t.Fatalf("expected exists, got %v", err)
						}
					case "skip":
						if err != nil || result.Skipped != 1 {
							t.Fatalf("result=%+v err=%v", result, err)
						}
					case "overwrite":
						if err != nil || result.Restored != 1 {
							t.Fatalf("result=%+v err=%v", result, err)
						}
					}
					files, err := os.ReadDir(output)
					if err != nil || len(files) != 1 || files[0].Name() != "nested" {
						t.Fatalf("temporary files remain: %v %v", files, err)
					}
				})
			}
		}
	}
}

func TestDurableRestoreMultiFileSameDirectory(t *testing.T) {
	output := filepath.Join(t.TempDir(), "output")
	entries := []*strata.File{
		{ID: 1, Name: "nested/a.log", Object: strata.ArchivedObject{Key: "a"}},
		{ID: 2, Name: "nested/b.log", Object: strata.ArchivedObject{Key: "b"}},
	}
	cfg := Config{Durable: true, Output: output, Mode: ModeLatest, Existing: "overwrite"}
	storage := &memoryObjectStore{objects: map[string][]byte{"a": []byte("alpha\n"), "b": []byte("beta\n")}}
	service, err := NewService(cfg, staticFileRepository{files: entries}, storage)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	result, err := service.RestoreWithResult(context.Background(), &Command{Criteria: strata.Filter{Pattern: "nested/*.log"}})
	if err != nil || result.Restored != 2 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	for name, want := range map[string]string{"nested/a.log": "alpha\n", "nested/b.log": "beta\n"} {
		body, err := os.ReadFile(filepath.Join(output, name))
		if err != nil || string(body) != want {
			t.Fatalf("%s = %q (%v), want %q", name, body, err, want)
		}
	}
}
