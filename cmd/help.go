package cmd

import (
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

func init() {
	cobra.AddTemplateFunc("helpAccent", func(cmd *cobra.Command, text string) string { return styledHelp(cmd, output.Heading(text), text) })
	cobra.AddTemplateFunc("helpBrand", func(cmd *cobra.Command) string { return styledHelp(cmd, output.Brand(), "strata") })
	cobra.AddTemplateFunc("helpSubtitle", func(cmd *cobra.Command, text string) string { return styledHelp(cmd, output.Muted(text), text) })
	cobra.AddTemplateFunc("helpCommand", func(cmd *cobra.Command, text string) string { return styledHelp(cmd, output.SourceName(text), text) })
	cobra.AddTemplateFunc("helpFlags", func(cmd *cobra.Command, text string) string {
		return styledHelp(cmd, output.FormatFlagUsages(text), text)
	})
	cobra.AddTemplateFunc("helpHint", func(cmd *cobra.Command) string {
		snippet := cmd.CommandPath() + " [命令] --help"
		return styledHelp(cmd, output.CommandHint("使用 ", snippet)+output.Muted(" 查看命令详细信息"), "使用 "+snippet+" 查看命令详细信息")
	})
}

func styledHelp(cmd *cobra.Command, styled, plain string) string {
	asJSON := jsonOutput(cmd)
	if asJSON || !output.ColorEnabled(cmd.OutOrStdout()) {
		return plain
	}
	return output.Styled(cmd.OutOrStdout(), styled)
}

// The same command listing supports grouped root help and flat subcommand help.
const commandUsageTemplate = `{{helpAccent . "使用方法："}}{{if .HasAvailableSubCommands}}{{.CommandPath}} [命令] [选项]{{else}}{{.UseLine}}{{end}}
{{if .HasAvailableSubCommands}}{{$parent := .}}{{if .Groups}}
{{range .Groups}}{{$group := .}}{{helpAccent $parent .Title}}
{{range $parent.Commands}}{{if and .IsAvailableCommand (eq .GroupID $group.ID)}}  {{helpCommand $parent (rpad .Name $parent.NamePadding)}} {{.Short}}
{{end}}{{end}}
{{end}}{{else}}
{{helpAccent . "可用命令："}}
{{range .Commands}}{{if .IsAvailableCommand}}  {{helpCommand $parent (rpad .Name .NamePadding)}} {{.Short}}
{{end}}{{end}}{{end}}{{end}}{{if .HasAvailableLocalFlags}}
{{helpAccent . "选项："}}
{{helpFlags . (.LocalFlags.FlagUsages | trimRightSpace)}}
{{end}}{{if .HasAvailableInheritedFlags}}
{{helpAccent . "全局选项："}}
{{helpFlags . (.InheritedFlags.FlagUsages | trimRightSpace)}}
{{end}}`

const commandHelpTemplate = `{{if not .HasParent}}{{helpBrand .}}  {{helpSubtitle . .Short}}

{{else if .Long}}{{.Long}}

{{else if .Short}}{{.Short}}

{{end}}` + commandUsageTemplate + `{{if .HasAvailableSubCommands}}
{{helpHint .}}
{{end}}`
