package cmd

import (
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

func newProbeCommand() *cobra.Command {
	command := &cobra.Command{
		Use:   "probe",
		Short: "探测匹配归档的远端存在性并保存观测状态",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			filter, err := ApplyFilterOverridesToModel(cmd)
			if err != nil {
				return err
			}
			if !filter.HasCriteria() {
				return fmt.Errorf("请指定过滤条件，例如 --source default")
			}
			encoder := newResultEncoder(cmd)
			timeout, err := cmd.Flags().GetDuration("timeout")
			if err != nil {
				return err
			}
			ctx, cancel, err := storageContext(cmd.Context(), timeout)
			if err != nil {
				return err
			}
			defer cancel()
			emit := func(result app.VerifyResult) error { return encoder.Encode(result) }
			return encoder.Finish(app.Verify(ctx, configPath(cmd), filter.Filter, emit))
		},
	}
	command.Flags().Duration("timeout", 2*time.Minute, "操作超时（0 表示不限制）")
	AddFilterFlags(command)
	return command
}
