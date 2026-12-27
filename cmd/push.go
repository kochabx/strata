package cmd

import (
	"errors"
	"fmt"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

// pushCmd 代表 push 命令，用于按来源规则归档文件，支持预览
var pushCmd = &cobra.Command{
	GroupID: fileGroup,
	Use:     "push [标志] [路径...]",
	Short:   "按来源规则归档文件，支持预览",
	RunE: func(cmd *cobra.Command, args []string) error {
		source, _ := cmd.Flags().GetString("source")
		if len(args) == 0 && source == "" {
			return fmt.Errorf("请指定 --source 或文件、目录路径")
		}

		dryRun, _ := cmd.Flags().GetBool("dry-run")
		if dryRun {
			path := configPath(cmd)
			encoder := newResultEncoder(cmd)
			return encoder.Finish(
				app.PreviewPush(
					cmd.Context(),
					path,
					&app.PushCommand{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: args, SourceName: source},
					func(entry app.PreviewEntry) error { return encoder.Encode(entry) },
				),
			)
		}

		return withPushRuntime(cmd, func(runtime *app.PushRuntime) error {
			summary, err := runtime.Service.Run(cmd.Context(), &app.PushCommand{
				Trigger:    strata.TriggerManual,
				Policy:     strata.ManualPolicy(),
				Paths:      args,
				SourceName: source,
			})
			if summary != nil {
				asJSON := jsonOutput(cmd)
				if asJSON {
					if writeErr := newResultEncoder(cmd).Encode(summary); writeErr != nil {
						return errors.Join(err, writeErr)
					}
				} else {
					return errors.Join(err, output.Text(cmd.OutOrStdout(), output.ArchiveSummary(*summary)))
				}
			}
			return err
		})
	},
}

func init() {
	rootCmd.AddCommand(pushCmd)

	// 定义 flags
	AddPushFlags(pushCmd)
}
