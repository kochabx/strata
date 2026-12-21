package cmd

import (
	"errors"
	"fmt"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

// pullCmd 代表 pull 命令，用于恢复归档文件，支持最新归档或显式合并
var pullCmd = &cobra.Command{
	GroupID: fileGroup,
	Use:     "pull [标志]",
	Short:   "恢复归档文件，支持最新归档或显式合并",
	RunE: func(cmd *cobra.Command, args []string) error {
		mode, err := cmd.Flags().GetString(flagMode)
		if err != nil {
			return err
		}
		if mode != "" && app.PullMode(mode) != app.PullModeLatest && app.PullMode(mode) != app.PullModeMerge {
			return fmt.Errorf("mode must be latest or merge")
		}
		filter, err := ApplyFilterOverridesToModel(cmd)
		if err != nil {
			return err
		}
		if !filter.HasCriteria() {
			return errors.New("需要至少一个过滤条件")
		}
		return withPullRuntime(cmd, func(runtime *app.PullRuntime) error {
			encoder := newResultEncoder(cmd)
			request := &app.PullCommand{
				Criteria: filter.Filter,
				Mode:     app.PullMode(mode),
				OnFile: func(file app.PullFileResult) error {
					return writeRestoreFile(cmd, encoder, file)
				},
			}
			if cmd.Flags().Changed(flagDecompress) {
				value, _ := cmd.Flags().GetBool(flagDecompress)
				request.Decompress = &value
			}
			summary, err := runtime.Service.RestoreWithResult(cmd.Context(), request)
			return finishRestore(cmd, encoder, summary, err)
		})
	},
}

func init() {
	rootCmd.AddCommand(pullCmd)
	// Define flags
	AddFilterFlags(pullCmd)
	pullCmd.Flags().String(flagMode, "", "恢复方式：latest / merge，默认使用配置")
	pullCmd.Flags().Bool(flagDecompress, true, "解压 zstd 内容；显式指定时覆盖配置")
}

func writeRestoreResult(cmd *cobra.Command, encoder *output.ResultEncoder, summary app.PullResult) error {
	if jsonOutput(cmd) {
		return encoder.Encode(summary)
	}
	if summary.Restored == 0 && summary.Skipped == 0 {
		return writeSuccess(cmd, "未匹配到可恢复的归档文件")
	}
	return output.RestoreSummary(cmd.OutOrStdout(), summary.Output, summary.Restored, summary.Skipped, summary.ElapsedMS, true)
}

func writeRestoreFile(cmd *cobra.Command, encoder *output.ResultEncoder, file app.PullFileResult) error {
	if jsonOutput(cmd) {
		return encoder.Encode(file)
	}
	if file.Outcome == app.PullFileSkipped {
		return output.Skip(cmd.OutOrStdout(), "跳过： %s（文件已存在）", file.Path)
	}
	return output.Success(cmd.OutOrStdout(), "已恢复： %s", file.Path)
}

func finishRestore(cmd *cobra.Command, encoder *output.ResultEncoder, summary app.PullResult, restoreErr error) error {
	if restoreErr == nil {
		return writeRestoreResult(cmd, encoder, summary)
	}
	var outputErr error
	if jsonOutput(cmd) {
		outputErr = encoder.Encode(struct {
			app.PullResult
			Complete bool   `json:"complete"`
			Error    string `json:"error"`
		}{
			PullResult: summary,
			Complete:   false,
			Error:      restoreErr.Error(),
		})
	} else {
		outputErr = output.RestoreSummary(cmd.OutOrStdout(), summary.Output, summary.Restored, summary.Skipped, summary.ElapsedMS, false)
	}
	return errors.Join(restoreErr, outputErr)
}
