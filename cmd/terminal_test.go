package cmd

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

func TestCatKeepsPlainLogTextWithForcedColor(t *testing.T) {
	t.Setenv("FORCE_COLOR", "3")
	t.Setenv("STRATA_SERVER", "")
	logs := t.TempDir()
	path := filepath.Join(t.TempDir(), "online.yaml")
	body := []byte("sources:\n  - name: logs\n    path: " + logs + "\n")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	const line = "中文日志\twith spaces\n"
	if err := os.WriteFile(filepath.Join(logs, "file.log"), []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
	cat := newCatCommand()
	cat.Flags().String("config", path, "config")
	var out bytes.Buffer
	cat.SetOut(&out)
	cat.SetArgs([]string{"--source", "logs", "--file", "file.log"})
	if err := cat.ExecuteContext(t.Context()); err != nil || out.String() != line {
		t.Fatalf("err=%v output=%q", err, out.String())
	}
}

func TestHelpVersionAndRestoreDisableColor(t *testing.T) {
	t.Setenv("TERM", "xterm-256color")
	for _, force := range []string{"", "3"} {
		t.Run(force, func(t *testing.T) {
			t.Setenv("FORCE_COLOR", force)
			if force != "" {
				t.Setenv("NO_COLOR", "1")
			}
			var out bytes.Buffer
			command := &cobra.Command{Use: "strata", Short: "归档"}
			command.SetOut(&out)
			command.SetHelpTemplate(commandHelpTemplate)
			if err := command.Help(); err != nil {
				t.Fatal(err)
			}
			out.WriteString(versionText(command))
			if err := writeRestoreFile(command, newResultEncoder(command), app.PullFileResult{Path: "app.log", Outcome: "skipped"}); err != nil {
				t.Fatal(err)
			}
			if err := output.Warn(&out, "节点未响应"); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(out.String(), "\x1b[") || !strings.Contains(out.String(), "SKIP") || !strings.Contains(out.String(), "WARN") {
				t.Fatal(out.String())
			}
		})
	}
}
