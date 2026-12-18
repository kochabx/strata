package restore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestTempBudgetConcurrentReservationsAndReuse(t *testing.T) {
	budget := &tempBudget{limit: 100}
	var wg sync.WaitGroup
	accepted := make(chan string, 20)
	for i := range 20 {
		wg.Go(func() {
			name := string(rune('a' + i))
			if budget.reserve(name, 10) == nil {
				accepted <- name
			}
		})
	}
	wg.Wait()
	close(accepted)
	if len(accepted) != 10 {
		t.Fatalf("accepted %d reservations", len(accepted))
	}
	for name := range accepted {
		budget.release(name)
	}
	if err := budget.reserve("next", 100); err != nil {
		t.Fatal(err)
	}
	budget.refund("next", 20)
	if err := budget.reserve("other", 20); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreTempLimitIncludesDecompressedOutput(t *testing.T) {
	data := strings.Repeat("log line\n", 1024)
	compressed := zstdBytes(t, []byte(data))
	for _, mode := range []Mode{ModeLatest, ModeMerge} {
		t.Run(string(mode), func(t *testing.T) {
			output := t.TempDir()
			if err := os.WriteFile(filepath.Join(output, "app.log"), []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
			service, err := NewService(
				Config{
					Output:       output,
					Mode:         mode,
					Decompress:   true,
					MaxTempBytes: int64(len(compressed) + 100),
				},
				staticFileRepository{
					files: []*strata.File{{
						ID:   1,
						Name: "app.log",
						Object: strata.ArchivedObject{
							Key:        "key",
							Compressed: true,
						},
					}},
				},
				&memoryObjectStore{objects: map[string][]byte{"key": compressed}},
			)
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			err = service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}})
			if err == nil || !strings.Contains(err.Error(), "temporary space limit exceeded") {
				t.Fatalf("error=%v", err)
			}
			assertFileContent(t, filepath.Join(output, "app.log"), "original")
			entries, err := os.ReadDir(output)
			if err != nil || len(entries) != 1 {
				t.Fatalf("temporary files leaked: entries=%v error=%v", entries, err)
			}
		})
	}
}

func TestRestoreTempLimitRejectsDownloadBeforeCommit(t *testing.T) {
	output := t.TempDir()
	service, err := NewService(
		Config{Output: output, MaxTempBytes: 3},
		staticFileRepository{
			files: []*strata.File{{
				ID:   1,
				Name: "app.log",
				Object: strata.ArchivedObject{
					Key:        "key",
					Compressed: false,
				},
			}},
		},
		&memoryObjectStore{objects: map[string][]byte{"key": []byte("four")}},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	err = service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "app.log"}})
	if err == nil || !strings.Contains(err.Error(), "temporary space limit exceeded") {
		t.Fatalf("error=%v", err)
	}
	entries, err := os.ReadDir(output)
	if err != nil || len(entries) != 0 {
		t.Fatalf("unexpected output: %v error=%v", entries, err)
	}
}

func TestRestoreSessionReleasesCommittedAndRemovedTempBytes(t *testing.T) {
	session, err := newRestoreSession(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	session.budget.limit = 4
	for _, name := range []string{"first", "second"} {
		if err := session.budget.reserve(name, 4); err != nil {
			t.Fatal(err)
		}
		file, err := session.work.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteString("data"); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if name == "first" {
			if err := session.commit(context.Background(), &restoreOutput{name: name, target: "app.log"}, "overwrite"); err != nil {
				t.Fatal(err)
			}
		} else if err := session.removeTemp(name); err != nil {
			t.Fatal(err)
		}
	}
	if session.budget.used != 0 {
		t.Fatalf("budget leaked: %d", session.budget.used)
	}
}
