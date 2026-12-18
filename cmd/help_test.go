package cmd

import (
	"bytes"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestRootHelpGroupsCommands(t *testing.T) {
	out := &bytes.Buffer{}
	previous := rootCmd.OutOrStdout()
	rootCmd.SetOut(out)
	defer rootCmd.SetOut(previous)
	if err := rootCmd.Help(); err != nil {
		t.Fatal(err)
	}
	help := out.String()
	if strings.Contains(help, "\x1b[") {
		t.Fatalf("captured help contains ANSI colors: %q", help)
	}
	service, file, system := strings.Index(help, "服务命令："), strings.Index(help, "文件命令："), strings.Index(help, "系统命令：")
	if service < 0 || file <= service || system <= file {
		t.Fatal(help)
	}
	sections := map[string]string{serviceGroup: help[service:file], fileGroup: help[file:system], systemGroup: help[system:]}
	for group, names := range map[string][]string{
		serviceGroup: {"run", "agent", "server"},
		fileGroup:    {"push", "pull", "ls", "search", "cat"},
		systemGroup:  {"check", "storage", "admin"},
	} {
		for _, name := range names {
			command, _, err := rootCmd.Find([]string{name})
			if err != nil || command.Name() != name || command.GroupID != group || !strings.Contains(sections[group], "\n  "+name+" ") {
				t.Fatalf("command %s not in group %s: %v\n%s", name, group, err, help)
			}
		}
	}
	// Grouped commands exist only under their group.
	for _, name := range []string{"migrate", "jobs", "reclaim", "nodes", "thaw", "version", "mcp"} {
		if command, _, err := rootCmd.Find([]string{name}); err == nil && command != rootCmd {
			t.Fatalf("%s must not exist at the top level", name)
		}
	}
	if !strings.Contains(help, "-v, --version") {
		t.Fatalf("global -v/--version missing:\n%s", help)
	}
	for _, path := range [][]string{
		{"admin", "migrate"}, {"admin", "jobs", "prune"}, {"admin", "reclaim", "retry"}, {"admin", "nodes"},
		{"storage", "thaw"}, {"storage", "status"}, {"storage", "uploads", "abort"},
	} {
		command, remaining, err := rootCmd.Find(path)
		if err != nil || len(remaining) != 0 || command.Name() != path[len(path)-1] {
			t.Fatalf("command path %v: %v", path, err)
		}
	}
}

func TestVersionFlag(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-v"}, "strata "},
		{[]string{"--version", "-o", "json"}, `"go_version"`},
	} {
		out := &bytes.Buffer{}
		rootCmd.SetOut(out)
		rootCmd.SetArgs(tc.args)
		err := rootCmd.Execute()
		rootCmd.SetOut(nil)
		rootCmd.SetArgs(nil)
		_ = rootCmd.Flags().Set("version", "false")
		_ = rootCmd.PersistentFlags().Set("output", "text")
		if err != nil || !strings.Contains(out.String(), tc.want) {
			t.Fatalf("%v: %v %q", tc.args, err, out)
		}
	}
}

func TestStorageHelpRemainsFlatAndShowsFullPathsAndInheritedFlags(t *testing.T) {
	for _, args := range [][]string{{"storage", "--help"}, {"storage", "uploads", "--help"}} {
		root := &cobra.Command{Use: "strata"}
		root.CompletionOptions.DisableDefaultCmd = true
		root.AddGroup(&cobra.Group{ID: systemGroup, Title: "管理命令："})
		root.SetHelpCommandGroupID(systemGroup)
		root.SetHelpTemplate(commandHelpTemplate)
		root.SetUsageTemplate(commandUsageTemplate)
		root.PersistentFlags().String("config", "", "配置文件路径")
		root.AddCommand(newStorageCommand(storageDependencies{}))
		out := &bytes.Buffer{}
		root.SetOut(out)
		root.SetErr(out)
		root.SetArgs(args)
		if err := root.Execute(); err != nil {
			t.Fatal(err)
		}
		help := out.String()
		if !strings.Contains(help, "可用命令：") || strings.Contains(help, "查看与检查：") || strings.Contains(help, "配置与清理：") || strings.Contains(help, "管理命令：") {
			t.Fatal(help)
		}
		if !strings.Contains(help, "使用方法：strata "+strings.Join(args[:len(args)-1], " ")+" [命令] [选项]") || !strings.Contains(help, "--config") {
			t.Fatal(help)
		}
		names := []string{"apply", "check", "reconcile", "status", "uploads"}
		if len(args) == 3 {
			names = []string{"abort", "list"}
		}
		for _, name := range names {
			if !strings.Contains(help, "\n  "+name+" ") {
				t.Fatalf("missing %s: %s", name, help)
			}
		}
	}
}
