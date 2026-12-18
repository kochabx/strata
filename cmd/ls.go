package cmd

import (
	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

// lsCmd 代表 ls 命令，用于列出在线文件和归档元数据
var lsCmd = &cobra.Command{
	GroupID: fileGroup,
	Use:     "ls",
	Short:   "列出在线文件和归档元数据",
	RunE: func(cmd *cobra.Command, args []string) error {
		filter, err := ApplyFilterOverridesToModel(cmd)
		if err != nil {
			return err
		}
		scope, err := cmd.Flags().GetString(flagScope)
		if err != nil {
			return err
		}
		return listFiles(cmd, *filter, scope)

	},
}

func listFiles(cmd *cobra.Command, filter strata.Query, scope string) error {
	parsed, err := strata.ParseScope(scope)
	if err != nil {
		return err
	}
	if scope == "" {
		parsed = ""
	}
	return withReadRuntime(cmd, func(runtime *app.ReadRuntime) error {
		noTruncate, _ := cmd.Flags().GetBool(flagNoTruncate)
		asJSON := jsonOutput(cmd)
		options := output.Options{NoTruncate: noTruncate, Width: output.TerminalWidth(cmd.OutOrStdout())}
		req := app.FilesRequest{Scope: parsed, Filter: filter.Filter, Limit: filter.Limit, Cursor: filter.Cursor}
		result, err := runtime.Reader.Files(cmd.Context(), req)
		if err != nil {
			return err
		}
		for _, w := range result.Warnings {
			_ = output.Warn(cmd.ErrOrStderr(), "节点 %s 未响应：%s", w.MachineID, w.Error)
		}
		if asJSON {
			return newResultEncoder(cmd).Encode(result)
		}
		if len(result.Files) == 0 {
			return output.Notice(cmd.OutOrStdout(), "暂无匹配文件")
		}
		if err := output.Text(cmd.OutOrStdout(), output.FileInfos(result.Files, options)); err != nil {
			return err
		}
		if result.NextCursor != "" {
			return cursorHint(cmd, "下一页：", result.NextCursor)
		}
		return nil
	})
}

func init() {
	rootCmd.AddCommand(lsCmd)
	lsCmd.Flags().String(flagScope, "", "范围：archived / all / local（默认取决于运行模式）")
	addRemoteFlags(lsCmd)
	// Define flags
	AddFilterFlags(lsCmd)
	AddLsFlags(lsCmd)
}
