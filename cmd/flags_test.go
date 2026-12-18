package cmd

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/kit/log"
	"github.com/spf13/cobra"
)

func TestCommandLoggingEnablesDebugFromInheritedFlag(t *testing.T) {
	previous := log.Default()
	t.Cleanup(func() { log.SetDefault(previous) })
	log.SetDefault(log.New(log.WithLevel(slog.LevelInfo)))

	root := &cobra.Command{Use: "root"}
	AddRootFlags(root)
	child := &cobra.Command{Use: "child"}
	root.AddCommand(child)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("log:\n  level: error\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := root.PersistentFlags().Set("config", path); err != nil {
		t.Fatal(err)
	}

	if err := root.PersistentFlags().Set("debug", "true"); err != nil {
		t.Fatalf("set debug: %v", err)
	}

	child.SetContext(context.Background())
	if err := child.ParseFlags(nil); err != nil {
		t.Fatal(err)
	}
	if err := initializeCommandLogging(child); err != nil {
		t.Fatal(err)
	}

	if !log.Default().Slog().Enabled(t.Context(), slog.LevelDebug) {
		t.Fatal("global logger does not enable debug messages")
	}
}

func TestConfigPathUsesDefaultSearchPathsWhenFlagIsNotSet(t *testing.T) {
	root := &cobra.Command{Use: "root"}
	AddRootFlags(root)
	child := &cobra.Command{Use: "child"}
	root.AddCommand(child)
	if err := child.ParseFlags(nil); err != nil {
		t.Fatalf("parse flags: %v", err)
	}

	if got := configPath(child); got != "" {
		t.Fatalf("configPath() = %q, want empty path", got)
	}
}

func TestConfigPathUsesExplicitFlag(t *testing.T) {
	root := &cobra.Command{Use: "root"}
	AddRootFlags(root)
	child := &cobra.Command{Use: "child"}
	root.AddCommand(child)

	const want = "/etc/strata/config.yaml"
	if err := child.ParseFlags([]string{"--config", want}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	if got := configPath(child); got != want {
		t.Fatalf("configPath() = %q, want %q", got, want)
	}
}

func TestApplyFilterOverridesRejectsRangeWithStartOrEnd(t *testing.T) {
	cmd := &cobra.Command{}
	AddFilterFlags(cmd)

	if err := cmd.Flags().Set("range", "7d"); err != nil {
		t.Fatalf("set range: %v", err)
	}
	if err := cmd.Flags().Set("start", "2024-01-01"); err != nil {
		t.Fatalf("set start: %v", err)
	}

	if _, err := ApplyFilterOverridesToModel(cmd); err == nil {
		t.Fatal("expected range and start to be rejected")
	}
}

func TestApplyFilterOverridesParsesDateEndAsExclusiveUpperBound(t *testing.T) {
	cmd := &cobra.Command{}
	AddFilterFlags(cmd)

	if err := cmd.Flags().Set("start", "2024-12-31"); err != nil {
		t.Fatalf("set start: %v", err)
	}
	if err := cmd.Flags().Set("end", "2024-12-31"); err != nil {
		t.Fatalf("set end: %v", err)
	}

	filter, err := ApplyFilterOverridesToModel(cmd)
	if err != nil {
		t.Fatalf("ApplyFilterOverridesToModel() error = %v", err)
	}
	if filter.TimeRange.Start == 0 || filter.TimeRange.End == 0 {
		t.Fatalf("expected start and end to be set: %#v", filter.TimeRange)
	}
	if filter.TimeRange.End <= filter.TimeRange.Start {
		t.Fatalf("expected end to be after start: %#v", filter.TimeRange)
	}
}

func TestApplyFilterOverridesParsesContainsAndMatch(t *testing.T) {
	cmd := &cobra.Command{}
	AddFilterFlags(cmd)

	if err := cmd.Flags().Set("contains", "nginx"); err != nil {
		t.Fatalf("set contains: %v", err)
	}
	if err := cmd.Flags().Set("match", "nginx/.+access"); err != nil {
		t.Fatalf("set match: %v", err)
	}

	filter, err := ApplyFilterOverridesToModel(cmd)
	if err != nil {
		t.Fatalf("ApplyFilterOverridesToModel() error = %v", err)
	}
	if filter.Contains != "nginx" {
		t.Fatalf("Contains = %q, want nginx", filter.Contains)
	}
	if filter.Pattern != "nginx/.+access" {
		t.Fatalf("Pattern = %q, want nginx/.+access", filter.Pattern)
	}
}

func TestLsDisplayGroupFilter(t *testing.T) {
	command := &cobra.Command{Use: "ls"}
	AddFilterFlags(command)
	AddLsFlags(command)
	if err := command.ParseFlags([]string{"--source", "logs", "--group", "demo", "--limit", "1"}); err != nil {
		t.Fatal(err)
	}
	filter, err := ApplyFilterOverridesToModel(command)
	if err != nil {
		t.Fatal(err)
	}
	if filter.DisplayGroup != "demo" || filter.SourceName != "logs" || filter.Limit != 1 || !filter.HasCriteria() {
		t.Fatalf("unexpected filter: %+v", filter)
	}
}
