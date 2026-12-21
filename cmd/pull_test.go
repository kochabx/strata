package cmd

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"strings"
	"testing"

	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

func TestWriteRestoreResult(t *testing.T) {
	for _, format := range []string{"text", "json"} {
		for _, empty := range []bool{false, true} {
			caseName := "restored"
			if empty {
				caseName = "empty"
			}
			t.Run(format+"/"+caseName, func(t *testing.T) {
				var out bytes.Buffer
				cmd := &cobra.Command{}
				cmd.Flags().String("output", format, "")
				cmd.SetOut(&out)
				result := app.PullResult{
					Restored:  2,
					Skipped:   1,
					Output:    "downloads",
					ElapsedMS: 25,
					Mode:      app.PullModeLatest,
				}
				if empty {
					result.Restored = 0
					result.Skipped = 0
				}
				if err := writeRestoreResult(cmd, newResultEncoder(cmd), result); err != nil {
					t.Fatal(err)
				}
				if format == "json" {
					var got app.PullResult
					if err := json.Unmarshal(out.Bytes(), &got); err != nil || got != result {
						t.Fatalf("json=%q error=%v", out.String(), err)
					}
				} else {
					want := "恢复 2 个文件，跳过 1 个文件"
					if empty {
						want = "未匹配到可恢复的归档文件"
					}
					if !strings.Contains(out.String(), want) {
						t.Fatal(out.String())
					}
				}
			})
		}
	}
}

func TestWriteRestoreFile(t *testing.T) {
	for _, outcome := range []string{"restored", "skipped"} {
		for _, format := range []string{"text", "json"} {
			var out bytes.Buffer
			cmd := &cobra.Command{}
			cmd.Flags().String("output", format, "")
			cmd.SetOut(&out)
			file := app.PullFileResult{Path: "downloads/logs/1.txt", Outcome: outcome}
			if err := writeRestoreFile(cmd, newResultEncoder(cmd), file); err != nil {
				t.Fatal(err)
			}
			if format == "json" {
				var got app.PullFileResult
				if err := json.Unmarshal(out.Bytes(), &got); err != nil || got != file {
					t.Fatalf("output=%q error=%v", out.String(), err)
				}
			} else {
				want := "已恢复： "
				if outcome == "skipped" {
					want = "跳过： "
				}
				if !strings.Contains(out.String(), want+file.Path) {
					t.Fatal(out.String())
				}
			}
		}
	}
}

func TestFinishRestoreReportsPartialFailure(t *testing.T) {
	cause := errors.New("download failed")
	for _, format := range []string{"text", "json"} {
		var out bytes.Buffer
		cmd := &cobra.Command{}
		cmd.Flags().String("output", format, "")
		cmd.SetOut(&out)
		err := finishRestore(cmd, newResultEncoder(cmd), app.PullResult{Restored: 2, Skipped: 1, Output: "downloads"}, cause)
		if !errors.Is(err, cause) {
			t.Fatalf("lost restore error: %v", err)
		}
		if format == "json" {
			var result struct {
				Restored int    `json:"restored"`
				Complete bool   `json:"complete"`
				Error    string `json:"error"`
			}
			if err := json.Unmarshal(out.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if result.Restored != 2 || result.Complete || result.Error != cause.Error() {
				t.Fatalf("result=%+v", result)
			}
		} else if !strings.Contains(out.String(), "恢复未完成：已恢复 2") || strings.Contains(out.String(), "恢复完成") {
			t.Fatal(out.String())
		}
	}
}

func TestFinishRestorePreservesOutputAndRestoreErrors(t *testing.T) {
	cause := errors.New("restore failed")
	outputErr := errors.New("output failed")
	cmd := &cobra.Command{}
	cmd.Flags().String("output", "json", "")
	cmd.SetOut(restoreFailWriter{outputErr})
	err := finishRestore(cmd, newResultEncoder(cmd), app.PullResult{}, cause)
	if !errors.Is(err, cause) || !errors.Is(err, outputErr) {
		t.Fatalf("error=%v", err)
	}
}

type restoreFailWriter struct{ err error }

func (w restoreFailWriter) Write([]byte) (int, error) { return 0, w.err }
