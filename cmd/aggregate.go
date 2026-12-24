package cmd

import (
	"fmt"
	"strings"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

func newAggregateCommand() *cobra.Command {
	var regex, raw, sample bool
	var groupBy []string
	var extractRegex, timeBucket, timeField, scope, cursor string
	var topN, maxGroups int
	command := &cobra.Command{
		GroupID: fileGroup,
		Use:     "aggregate [TEXT]",
		Short:   "在服务端对在线与已归档日志做分组统计与 Top-N 聚合",
		Long:    "按 --group-by（JSON 字段或 $source/$machine/$file）或 --extract-regex（RE2 命名捕获组）在服务端完成统计聚合，仅返回 Top-N 分组与计数；TEXT（或 -E 正则）为可选过滤条件。",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			filter, err := ApplyFilterOverridesToModel(cmd)
			if err != nil {
				return err
			}
			parsed, err := strata.ParseScope(scope)
			if err != nil {
				return err
			}
			req := app.AggregateRequest{
				Scope:  parsed,
				Filter: filter.Filter,
				Raw:    raw,
				Cursor: cursor,
				Spec: strata.AggregateSpec{
					GroupBy:       groupBy,
					ExtractRegex:  extractRegex,
					TimeBucket:    timeBucket,
					TimeField:     timeField,
					MaxGroups:     maxGroups,
					TopN:          topN,
					IncludeSample: sample,
				},
			}
			if len(args) == 1 {
				if regex {
					req.Regex = args[0]
				} else {
					req.Text = args[0]
				}
			}
			asJSON := jsonOutput(cmd)
			encoder := newResultEncoder(cmd)
			return withReadRuntime(cmd, func(runtime *app.ReadRuntime) error {
				res, err := runtime.Reader.Aggregate(cmd.Context(), req)
				if err != nil {
					return err
				}
				for _, w := range res.Warnings {
					_ = output.Warn(cmd.ErrOrStderr(), "节点 %s 未响应：%s", w.MachineID, w.Error)
				}
				if asJSON {
					return encoder.Encode(res)
				}
				if res.TotalMatched == 0 {
					return output.Notice(cmd.ErrOrStderr(), "未找到匹配内容")
				}
				var sb strings.Builder
				fmt.Fprintf(&sb, "共匹配 %d 条（扫描 %d 个文件，%d 个命中文件）\n",
					res.TotalMatched, res.Stats.ScannedFiles, res.Stats.MatchedFiles)
				for _, b := range res.Buckets {
					parts := make([]string, 0, len(res.Keys))
					for _, k := range res.Keys {
						parts = append(parts, fmt.Sprintf("%s=%s", k, b.Key[k]))
					}
					fmt.Fprintf(&sb, "%8d (%5.1f%%, %d files)  %s\n",
						b.Count, b.Share*100, b.Files, strings.Join(parts, " "))
				}
				if res.OtherCount > 0 {
					fmt.Fprintf(&sb, "  其他未展开分组：%d 条\n", res.OtherCount)
				}
				if err := output.Text(cmd.OutOrStdout(), sb.String()); err != nil {
					return err
				}
				if res.NextCursor != "" {
					return cursorHint(cmd, "继续：", res.NextCursor)
				}
				return nil
			})
		},
	}
	AddFilterFlags(command)
	addRemoteFlags(command)
	command.Flags().String("group", "", "已归档文件的展示分组")
	command.Flags().BoolVarP(&regex, "regex", "E", false, "将 TEXT 作为 RE2 正则表达式")
	command.Flags().StringSliceVar(&groupBy, "group-by", nil, "分组 JSON 字段路径或虚拟字段（$source/$machine/$file）")
	command.Flags().StringVar(&extractRegex, "extract-regex", "", "用于非 JSON 日志的 RE2 命名捕获正则 (?P<name>...)")
	command.Flags().StringVar(&timeBucket, "time-bucket", "", "时间分桶粒度（如 1m、5m、1h、1d）")
	command.Flags().StringVar(&timeField, "time-field", "", "时间字段名（默认自动识别 ts/timestamp/time 或行首时间戳）")
	command.Flags().IntVar(&topN, "top", strata.DefaultTopN, "返回的 Top-N 分组数")
	command.Flags().IntVar(&maxGroups, "max-groups", strata.DefaultMaxGroups, "单次聚合保留的最大分组数")
	command.Flags().BoolVar(&sample, "sample", false, "每个分组附带一条脱敏样例行")
	command.Flags().StringVar(&scope, "scope", "all", "检索范围：all / local / archived")
	command.Flags().StringVar(&cursor, "cursor", "", "从上次输出的游标继续")
	command.Flags().BoolVar(&raw, "raw", false, "跳过脱敏（仅本地配置模式）")
	return command
}
