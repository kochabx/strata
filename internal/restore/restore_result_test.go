package restore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestRestoreResultCountsCommittedOutputs(t *testing.T) {
	for _, mode := range []Mode{ModeLatest, ModeMerge} {
		for _, decompress := range []bool{false, true} {
			for _, existing := range []string{"overwrite", "skip"} {
				contentMode := "raw"
				if decompress {
					contentMode = "decoded"
				}
				t.Run(string(mode)+"/"+existing+"/"+contentMode, func(t *testing.T) {
					output := t.TempDir()
					files := []*strata.File{
						{
							ID:     1,
							Name:   "app.log",
							Object: strata.ArchivedObject{Key: "a", Compressed: false},
						},
						{
							ID:     2,
							Name:   "app.log",
							Object: strata.ArchivedObject{Key: "b", Compressed: false},
						},
					}
					cfg := Config{
						Output:     output,
						Mode:       mode,
						Existing:   existing,
						Decompress: decompress,
					}
					storage := &memoryObjectStore{objects: map[string][]byte{
						"a": []byte("old\n"),
						"b": []byte("new\n"),
					}}
					service, err := NewService(cfg, staticFileRepository{files: files}, storage)
					if err != nil {
						t.Fatal(err)
					}
					defer service.Close()
					var events []FileResult
					command := &Command{
						Criteria: strata.Filter{Name: "app.log"},
						OnFile: func(file FileResult) error {
							events = append(events, file)
							return nil
						},
					}
					summary, err := service.RestoreWithResult(context.Background(), command)
					if err != nil {
						t.Fatal(err)
					}
					if summary.Restored != 1 || summary.Skipped != 0 || summary.Mode != mode || summary.Output != output {
						t.Fatalf("first result: %+v", summary)
					}
					if len(events) != 1 || events[0].Path != filepath.Join(output, "app.log") || events[0].Outcome != "restored" {
						t.Fatalf("file events: %+v", events)
					}
					events = nil
					want := "new\n"
					if mode == ModeMerge {
						want = "old\nnew\n"
					}
					assertFileContent(t, filepath.Join(output, "app.log"), want)
					summary, err = service.RestoreWithResult(context.Background(), command)
					if err != nil {
						t.Fatal(err)
					}
					if existing == "skip" {
						if summary.Restored != 0 || summary.Skipped != 1 {
							t.Fatalf("skip result: %+v", summary)
						}
					} else if summary.Restored != 1 || summary.Skipped != 0 {
						t.Fatalf("overwrite result: %+v", summary)
					}
					wantOutcome := "restored"
					if existing == "skip" {
						wantOutcome = "skipped"
					}
					if len(events) != 1 || events[0].Outcome != wantOutcome {
						t.Fatalf("repeat events: %+v", events)
					}
					entries, err := os.ReadDir(output)
					if err != nil || len(entries) != 1 {
						t.Fatalf("temporary files: %v %v", entries, err)
					}
				})
			}
		}
	}
}

func TestRestoreResultNoMatches(t *testing.T) {
	service := newTestRestoreService(t, t.TempDir(), true, nil, &memoryObjectStore{})
	summary, err := service.RestoreWithResult(context.Background(), &Command{Criteria: strata.Filter{Name: "missing"}})
	if err != nil || summary.Restored != 0 || summary.Skipped != 0 {
		t.Fatalf("result=%+v error=%v", summary, err)
	}
}
