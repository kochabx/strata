package cmd

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

type thawRunner func(context.Context, string, app.ThawCommand, func(app.ThawResult) error) error

func newThawCommand(run thawRunner) *cobra.Command {
	var days, workers int
	var tier, mode string
	var status bool
	command := &cobra.Command{
		Use:   "thaw",
		Short: "申请冷存储解冻或查询解冻状态",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			filter, err := ApplyFilterOverridesToModel(cmd)
			if err != nil {
				return err
			}
			if workers < 1 || workers > 64 {
				return fmt.Errorf("workers must be between 1 and 64")
			}
			if days <= 0 || int64(days) > math.MaxInt32 {
				return fmt.Errorf("days must be between 1 and %d", math.MaxInt32)
			}
			request := app.ThawCommand{
				Criteria:   filter.Filter,
				Mode:       app.PullMode(mode),
				StatusOnly: status,
				Workers:    workers,
				Options:    strata.ThawOptions{Days: int32(days), Tier: tier},
			}
			if err := request.Validate(); err != nil {
				return err
			}
			timeout := 2 * time.Minute
			if cmd.Flags().Lookup("timeout") != nil {
				var err error
				timeout, err = cmd.Flags().GetDuration("timeout")
				if err != nil {
					return err
				}
			}
			ctx, cancel, err := storageContext(cmd.Context(), timeout)
			if err != nil {
				return err
			}
			defer cancel()
			encoder := newResultEncoder(cmd)
			return encoder.Finish(run(ctx, configPath(cmd), request, func(result app.ThawResult) error { return encoder.Encode(result) }))
		},
	}
	AddFilterFlags(command)
	command.Flags().IntVar(&workers, "workers", 4, "并发请求数（1–64）")
	command.Flags().IntVar(&days, "days", 3, "解冻副本保留天数（不会延长已有副本）")
	command.Flags().StringVar(&tier, "tier", "Standard", "检索速度：Standard / Bulk / Expedited")
	command.Flags().StringVar(&mode, "mode", "", "选择范围：latest / merge；默认使用 restore.mode")
	command.Flags().BoolVar(&status, "status", false, "只查询状态，不申请解冻")
	return command
}
