package cmd

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/spf13/cobra"
)

type storageAdmin = app.StorageAdmin

type storageDependencies struct {
	admin           func(context.Context, string) (storageAdmin, error)
	reconcile       func(context.Context, string, string) (*app.ReconcileReport, error)
	reconcileStream func(context.Context, string, string, func(app.ReconcileEvent) error, ...app.ReconcileOptions) (*app.ReconcileReport, error)
}

func newStorageCommand(deps storageDependencies) *cobra.Command {
	var timeout time.Duration
	root := &cobra.Command{
		Use:     "storage",
		Short:   "管理对象存储生命周期、分片上传、核对探测与解冻",
		GroupID: systemGroup,
	}
	root.PersistentFlags().DurationVar(&timeout, "timeout", 2*time.Minute, "操作超时（0 表示不限制）")
	withAdmin := func(cmd *cobra.Command, run func(context.Context, storageAdmin) error) error {
		ctx, cancel, err := storageContext(cmd.Context(), timeout)
		if err != nil {
			return err
		}
		defer cancel()
		admin, err := deps.admin(ctx, configPath(cmd))
		if err != nil {
			return err
		}
		return run(ctx, admin)
	}
	root.AddCommand(newStorageLifecycleCommands(withAdmin)...)
	root.AddCommand(
		newStorageUploadsCommand(withAdmin),
		newStorageReconcileCommand(deps, &timeout),
		newProbeCommand(),
	)
	return root
}

func newStorageLifecycleCommands(withAdmin func(*cobra.Command, func(context.Context, storageAdmin) error) error) []*cobra.Command {
	status := &cobra.Command{
		Use:   "status",
		Short: "查看桶生命周期及本地配置是否一致",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withAdmin(cmd, func(ctx context.Context, m storageAdmin) error {
				status, err := m.Status(ctx)
				if err != nil {
					return err
				}
				return writeStorageJSON(cmd, status)
			})
		},
	}
	check := &cobra.Command{
		Use:   "check",
		Short: "检查桶访问和生命周期读取权限",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withAdmin(cmd, func(ctx context.Context, m storageAdmin) error {
				checks, err := m.Check(ctx)
				return errors.Join(err, writeStorageJSON(cmd, checks))
			})
		},
	}
	var dryRun bool
	apply := &cobra.Command{
		Use:   "apply",
		Short: "应用配置文件中的桶生命周期规则",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withAdmin(cmd, func(ctx context.Context, m storageAdmin) error {
				plan, err := m.Apply(ctx, dryRun)
				if err != nil {
					return err
				}
				if dryRun {
					return writeStorageJSON(cmd, plan)
				}
				switch plan.Action {
				case "unmanaged":
					return writeSuccess(cmd, "expirationDays 为 0，未修改桶生命周期；现有规则保持不变")
				case "unchanged":
					return writeSuccess(cmd, "桶生命周期已与配置一致，无需修改")
				default:
					return writeSuccess(cmd, "桶生命周期规则已更新")
				}
			})
		},
	}
	apply.Flags().BoolVar(&dryRun, "dry-run", false, "仅预览规则变更，不写入存储桶")
	return []*cobra.Command{status, check, apply}
}

func newStorageUploadsCommand(withAdmin func(*cobra.Command, func(context.Context, storageAdmin) error) error) *cobra.Command {
	uploads := &cobra.Command{
		Use:   "uploads",
		Short: "查看和清理未完成的分片上传",
	}
	var listPrefix string
	var listAge time.Duration
	list := &cobra.Command{
		Use:   "list",
		Short: "列出未完成的分片上传",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			filter, err := uploadFilter(listPrefix, listAge, time.Now())
			if err != nil {
				return err
			}
			return withAdmin(cmd, func(ctx context.Context, m storageAdmin) error {
				uploads, err := m.Uploads(ctx, filter)
				if err != nil {
					return err
				}
				return writeStorageJSON(cmd, uploads)
			})
		},
	}
	list.Flags().StringVar(&listPrefix, "prefix", "", "对象键前缀")
	list.Flags().DurationVar(&listAge, "older-than", 0, "仅列出早于指定时长的上传，例如 24h")
	var key, id, abortPrefix string
	var abortAge time.Duration
	var abortDryRun bool
	abort := &cobra.Command{
		Use:   "abort",
		Short: "终止指定上传或超过指定时长的上传",
		Args:  cobra.NoArgs,
		Long:  "终止后无法继续该分片上传。批量模式可能包含其他应用的上传，建议先使用 --dry-run 和 --prefix 查看范围。",
		RunE: func(cmd *cobra.Command, _ []string) error {
			explicit := key != "" || id != ""
			if explicit && (key == "" || id == "") {
				return fmt.Errorf("--key 和 --upload-id 必须同时指定")
			}
			if explicit && (cmd.Flags().Changed("older-than") || cmd.Flags().Changed("prefix")) {
				return fmt.Errorf("指定上传模式不能与 --older-than 或 --prefix 混用")
			}
			if !explicit && abortAge <= 0 {
				return fmt.Errorf("请指定 --key 和 --upload-id，或正数 --older-than")
			}
			filter, err := uploadFilter(abortPrefix, abortAge, time.Now())
			if err != nil {
				return err
			}
			return withAdmin(cmd, func(ctx context.Context, m storageAdmin) error {
				selected := []app.Upload{{
					Key: key,
					ID:  id,
				}}
				if !explicit {
					var err error
					selected, err = m.Uploads(ctx, filter)
					if err != nil {
						return err
					}
				}
				results, err := m.AbortUploads(ctx, selected, abortDryRun)
				return errors.Join(err, writeStorageJSON(cmd, results))
			})
		},
	}
	abort.Flags().StringVar(&key, "key", "", "指定对象键")
	abort.Flags().StringVar(&id, "upload-id", "", "指定分片上传 ID")
	abort.Flags().StringVar(&abortPrefix, "prefix", "", "批量清理的对象键前缀")
	abort.Flags().DurationVar(&abortAge, "older-than", 0, "批量清理早于指定时长的上传，例如 24h")
	abort.Flags().BoolVar(&abortDryRun, "dry-run", false, "仅预览待终止的上传")
	uploads.AddCommand(list, abort)
	return uploads
}

func newStorageReconcileCommand(deps storageDependencies, timeout *time.Duration) *cobra.Command {
	var reconcilePrefix string
	reconcileOptions := app.DefaultReconcileOptions()
	reconcile := &cobra.Command{
		Use:   "reconcile",
		Short: "核对数据库和远端对象，仅报告差异",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel, err := storageContext(cmd.Context(), *timeout)
			if err != nil {
				return err
			}
			defer cancel()
			if reconcileOptions.MinFreeBytes < 0 || reconcileOptions.MaxTempBytes < 0 {
				return fmt.Errorf("临时空间限制不能为负数")
			}
			var report *app.ReconcileReport
			encoder := newResultEncoder(cmd)
			if deps.reconcileStream != nil {
				emit := func(event app.ReconcileEvent) error { return encoder.Encode(event) }
				report, err = deps.reconcileStream(ctx, configPath(cmd), reconcilePrefix, emit, reconcileOptions)
			} else {
				report, err = deps.reconcile(ctx, configPath(cmd), reconcilePrefix)
			}
			if report != nil {
				if deps.reconcileStream != nil {
					err = errors.Join(err, encoder.Encode(struct {
						Kind   string               `json:"kind"`
						Report *app.ReconcileReport `json:"report"`
					}{
						"summary",
						report,
					}))
				} else {
					err = errors.Join(err, writeStorageJSON(cmd, report))
				}
			}
			return err
		},
	}
	reconcile.Flags().StringVar(&reconcileOptions.TempDir, "temp-dir", "", "核对临时目录的父目录（默认使用系统临时目录）")
	reconcile.Flags().Int64Var(&reconcileOptions.MinFreeBytes, "min-free-bytes", reconcileOptions.MinFreeBytes, "临时磁盘最低剩余字节数（0 关闭）")
	reconcile.Flags().Int64Var(
		&reconcileOptions.MaxTempBytes,
		"max-temp-bytes",
		reconcileOptions.MaxTempBytes,
		"临时文件总字节数上限，包含归并输入和输出（0 关闭）",
	)
	reconcile.Flags().StringVar(&reconcilePrefix, "prefix", "", "仅核对指定对象键前缀")
	return reconcile
}

func storageContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc, error) {
	if timeout < 0 {
		return nil, nil, fmt.Errorf("--timeout 不能为负数")
	}
	if timeout == 0 {
		ctx, cancel := context.WithCancel(parent)
		return ctx, cancel, nil
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	return ctx, cancel, nil
}

func uploadFilter(prefix string, age time.Duration, now time.Time) (app.UploadFilter, error) {
	if age < 0 {
		return app.UploadFilter{}, fmt.Errorf("--older-than 不能为负数")
	}
	filter := app.UploadFilter{Prefix: prefix}
	if age > 0 {
		filter.Before = now.Add(-age)
	}
	return filter, nil
}

func writeStorageJSON(cmd *cobra.Command, value any) error {
	enc := newResultEncoder(cmd)
	if format, _ := cmd.Flags().GetString(flagOutput); format != output.FormatNDJSON {
		enc.SetIndent("", "  ")
	}
	return enc.Encode(value)
}

func init() {
	storage := newStorageCommand(storageDependencies{
		admin: func(ctx context.Context, path string) (storageAdmin, error) {
			return app.NewStorageAdmin(ctx, path)
		},
		reconcile:       app.ReconcileStorage,
		reconcileStream: app.ReconcileStorageStream,
	})
	// thaw keeps its own --timeout, which shadows the storage-wide flag.
	storage.AddCommand(newThawCommand(app.Thaw))
	rootCmd.AddCommand(storage)
}
