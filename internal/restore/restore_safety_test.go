package restore

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestRestoreExistingPolicies(t *testing.T) {
	for _, policy := range []string{"fail", "skip", "overwrite"} {
		t.Run(policy, func(t *testing.T) {
			output := t.TempDir()
			dst := filepath.Join(output, "app.log")
			if err := os.WriteFile(dst, []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
			service, err := NewService(Config{Output: output, Decompress: true, Workers: 2, Existing: policy}, staticFileRepository{
				files: []*strata.File{
					{
						ID:     1,
						Name:   "app.log",
						Object: strata.ArchivedObject{Key: "object", Compressed: false},
					},
				},
			}, &memoryObjectStore{objects: map[string][]byte{"object": []byte("restored")}})
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			err = service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}})
			if (err != nil) != (policy == "fail") {
				t.Fatalf("policy=%s error=%v", policy, err)
			}
			expected := "original"
			if policy == "overwrite" {
				expected = "restored"
			}
			assertFileContent(t, dst, expected)
			entries, err := os.ReadDir(output)
			if err != nil || len(entries) != 1 {
				t.Fatalf("temporary files leaked: %v %v", entries, err)
			}
		})
	}
}

func TestRestoreRejectsEscapingSymlink(t *testing.T) {
	output, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(output, "source")); err != nil {
		t.Fatal(err)
	}
	service := newTestRestoreService(t, output, true, []*strata.File{
		{
			ID:         1,
			SourceName: "source",
			Name:       "log",
			Object:     strata.ArchivedObject{Key: "object", Compressed: false},
		},
	}, &memoryObjectStore{objects: map[string][]byte{"object": []byte("data")}})
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{SourceName: "source"}}); err == nil {
		t.Fatal("restore escaped through symlink")
	}
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 0 {
		t.Fatalf("outside directory modified: %v %v", entries, err)
	}
}

func TestConcurrentRestoresDoNotShareIntermediateFiles(t *testing.T) {
	output := t.TempDir()
	service := newTestRestoreService(t, output, true, []*strata.File{
		{
			ID:         1,
			SourceName: "source",
			Name:       "log",
			Object:     strata.ArchivedObject{Key: "object", Compressed: false},
		},
	}, &memoryObjectStore{objects: map[string][]byte{"object": []byte("data")}})
	service.config.Existing = "fail"
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			results <- service.Restore(context.Background(), &Command{Criteria: strata.Filter{SourceName: "source"}})
		})
	}
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("successful no-replace commits=%d", successes)
	}
	assertFileContent(t, filepath.Join(output, "source", "log"), "data")
}

func TestRestoreFailurePreservesExistingDestination(t *testing.T) {
	output := t.TempDir()
	dst := filepath.Join(output, "app.log")
	if err := os.WriteFile(dst, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	service, err := NewService(Config{Output: output, Decompress: true, Existing: "overwrite"}, staticFileRepository{
		files: []*strata.File{
			{
				ID:     1,
				Name:   "app.log",
				Object: strata.ArchivedObject{Key: "bad", Compressed: true},
			},
		},
	}, &memoryObjectStore{objects: map[string][]byte{"bad": []byte("invalid zstd")}})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}}); err == nil {
		t.Fatal("invalid zstd accepted")
	}
	assertFileContent(t, dst, "original")
}

func TestRestoreMergesVersionsInChronologicalOrder(t *testing.T) {
	output := t.TempDir()
	entries := []*strata.File{
		{
			ID:       2,
			Name:     "log",
			Metadata: strata.FileMetadata{BirthTime: 20},
			Object:   strata.ArchivedObject{Key: "new", Compressed: false},
		},
		{
			ID:       1,
			Name:     "log",
			Metadata: strata.FileMetadata{BirthTime: 10},
			Object:   strata.ArchivedObject{Key: "old", Compressed: true},
		},
	}
	service := newTestRestoreService(t, output, true, entries, &memoryObjectStore{objects: map[string][]byte{"new": []byte("second\n"), "old": zstdBytes(t, []byte("first"))}})
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "log"}}); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, filepath.Join(output, "log"), "first\nsecond\n")
}
