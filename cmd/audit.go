package cmd

import (
	"errors"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/app"
	"github.com/spf13/cobra"
)

func newJobsCommand() *cobra.Command {
	root := &cobra.Command{
		Use:   "jobs",
		Short: "查询归档任务或清理历史审计",
	}
	var machine string
	var limit int
	list := &cobra.Command{
		Use:   "list",
		Short: "列出最近归档任务",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return app.WithAuditRepository(cmd.Context(), configPath(cmd), func(store app.AuditStore) error {
				rows, err := store.ListJobs(cmd.Context(), machine, limit)
				if err != nil {
					return err
				}
				return newResultEncoder(cmd).Encode(rows)
			})
		},
	}
	list.Flags().StringVar(&machine, "machine", "", "按生产者机器筛选，默认汇总所有机器")
	list.Flags().IntVar(&limit, "limit", 100, "条数（1–1000）")
	show := &cobra.Command{
		Use:   "show <任务ID>",
		Short: "查询任务摘要",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return app.WithAuditRepository(cmd.Context(), configPath(cmd), func(store app.AuditStore) error {
				row, err := store.LoadJob(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return newResultEncoder(cmd).Encode(row)
			})
		},
	}
	var older time.Duration
	prune := &cobra.Command{
		Use:   "prune",
		Short: "删除旧的已结束审计记录，保留待重试回收记录",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if older < 24*time.Hour {
				return fmt.Errorf("--older-than must be at least 24h")
			}
			return app.WithAuditRepository(cmd.Context(), configPath(cmd), func(store app.AuditStore) error {
				if err := store.PruneAudit(cmd.Context(), time.Now().Add(-older)); err != nil {
					return err
				}
				return writeSuccess(cmd, "历史审计清理完成")
			})
		},
	}
	prune.Flags().DurationVar(&older, "older-than", 30*24*time.Hour, "保留时长，最少 24h")
	root.AddCommand(list, show, prune)
	return root
}

func newReclaimCommand() *cobra.Command {
	root := &cobra.Command{
		Use:   "reclaim",
		Short: "查询本地空间回收记录或重试回收",
	}
	var machine string
	var limit int
	var retryable bool
	list := &cobra.Command{
		Use:   "list",
		Short: "查询本地空间回收记录",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return app.WithAuditRepository(cmd.Context(), configPath(cmd), func(store app.AuditStore) error {
				rows, err := store.ListReclaim(cmd.Context(), machine, retryable, limit)
				if err != nil {
					return err
				}
				return newResultEncoder(cmd).Encode(rows)
			})
		},
	}
	list.Flags().StringVar(&machine, "machine", "", "生产者机器标识")
	list.Flags().IntVar(&limit, "limit", 100, "条数（1–1000）")
	list.Flags().BoolVar(&retryable, "retryable", false, "仅列出已到重试时间且未被占用的记录")
	var id string
	var batch int
	var preview bool
	retry := &cobra.Command{
		Use:   "retry",
		Short: "在原机器按当前规则重新验证并回收源文件",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if batch < 1 || batch > 1000 {
				return fmt.Errorf("--limit must be between 1 and 1000")
			}
			rows, err := app.RetryableReclaims(cmd.Context(), configPath(cmd), id, batch)
			if err != nil {
				return err
			}
			if preview || len(rows) == 0 {
				return newResultEncoder(cmd).Encode(rows)
			}
			return withPushRuntime(cmd, func(runtime *app.PushRuntime) error {
				var failures int
				encoder := newResultEncoder(cmd)
				for _, row := range rows {
					if err := cmd.Context().Err(); err != nil {
						return err
					}
					result, err := runtime.Service.RetryReclaim(cmd.Context(), row.ID)
					if err != nil {
						failures++
					}
					if result == nil {
						result = &row
						result.Error = fmt.Sprint(err)
					}
					if err := encoder.Encode(result); err != nil {
						return err
					}
				}
				if failures > 0 {
					return errors.New("some reclaim retries failed; see results")
				}
				return nil
			})
		},
	}
	retry.Flags().StringVar(&id, "id", "", "指定回收记录 ID；仍遵守机器归属、退避和租约")
	retry.Flags().IntVar(&batch, "limit", 100, "本批最大条数（1–1000）")
	retry.Flags().BoolVar(&preview, "dry-run", false, "仅列出候选记录，不删除文件")
	root.AddCommand(list, retry)
	return root
}
