package cmd

import (
	"fmt"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/output"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

func newSearchCommand() *cobra.Command {
	var regex, raw, once bool
	var before, after, context, maxMatches int
	var scope, cursor string
	var fields []string
	command := &cobra.Command{
		GroupID: fileGroup,
		Use:     "search TEXT",
		Short:   "检索在线与已归档文件内容",
		Long:    "按字面文本（或 -E 正则）逐行检索本地在线文件与已归档文件，默认自动跟进 next_cursor 直到扫完；查到归档时（--scope 为 all 或 archived）须给 --range/--start 或 -m 文件名正则；结果按服务端策略脱敏，--raw 可跳过（仅本地配置模式）。",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			filter, err := ApplyFilterOverridesToModel(cmd)
			if err != nil {
				return err
			}
			parsed, err := strata.ParseScope(scope)
			if err != nil {
				return err
			}
			if cmd.Flags().Changed("context") {
				if !cmd.Flags().Changed("before") {
					before = context
				}
				if !cmd.Flags().Changed("after") {
					after = context
				}
			}
			req := app.SearchRequest{
				Scope: parsed, Filter: filter.Filter, Fields: fields,
				Before: before, After: after, MaxMatches: maxMatches,
				Cursor: cursor, Raw: raw,
			}
			if regex {
				req.Regex = args[0]
			} else {
				req.Text = args[0]
			}
			asJSON := jsonOutput(cmd)
			encoder := newResultEncoder(cmd)
			highlighter := output.NewHighlighter(req.Text, req.Regex)
			return withReadRuntime(cmd, func(runtime *app.ReadRuntime) error {
				found := 0
				for {
					page, err := runtime.Reader.Search(cmd.Context(), req)
					if err != nil {
						return err
					}
					if once && asJSON {
						return encoder.Encode(page)
					}
					warnNodes(cmd, page.Warnings)
					for _, file := range page.Files {
						if file.Error != "" {
							_ = output.Warn(cmd.ErrOrStderr(), "%s：%s", output.FileLabel(file.FileInfo), file.Error)
						}
						if len(file.Matches) == 0 {
							continue
						}
						found += len(file.Matches)
						if asJSON {
							if err := encoder.Encode(file); err != nil {
								return err
							}
						} else {
							text := output.Matches(file.FileInfo, file.Matches, highlighter)
							if found > len(file.Matches) {
								text = "\n" + text
							}
							if err := output.Text(cmd.OutOrStdout(), text); err != nil {
								return err
							}
						}
					}
					if page.NextCursor == "" {
						break
					}
					if once {
						return cursorHint(cmd, "继续：", page.NextCursor)
					}
					req.Cursor = page.NextCursor
				}
				if found == 0 && !asJSON {
					return output.Notice(cmd.ErrOrStderr(), "未找到匹配内容")
				}
				return nil
			})
		},
	}
	AddFilterFlags(command)
	addRemoteFlags(command)
	command.Flags().String("group", "", "已归档文件的展示分组")
	command.Flags().BoolVarP(&regex, "regex", "E", false, "将 TEXT 作为 RE2 正则表达式")
	command.Flags().IntVarP(&before, "before", "B", 0, "每个匹配前的上下文行数（0–5）")
	command.Flags().IntVarP(&after, "after", "A", 0, "每个匹配后的上下文行数（0–5）")
	command.Flags().IntVarP(&context, "context", "C", 0, "同时设置 -B 与 -A")
	command.Flags().StringVar(&scope, "scope", "all", "检索范围：all / live / archived")
	maxMatchesUsage := fmt.Sprintf("每次请求返回的匹配总数（1–%d，不传时由服务端决定，默认 %d）",
		app.MaxMatchesLimit, app.DefaultMaxMatches)
	command.Flags().IntVar(&maxMatches, "max-matches", 0, maxMatchesUsage)
	command.Flags().StringSliceVar(&fields, "fields", nil, "仅保留 JSON 匹配行中的指定字段（逗号分隔或重复传入）")
	command.Flags().StringVar(&cursor, "cursor", "", "从上次输出的游标继续")
	command.Flags().BoolVar(&once, "once", false, "只执行一次请求，输出续扫游标")
	command.Flags().BoolVar(&raw, "raw", false, "跳过脱敏（仅本地配置模式）")
	return command
}

func init() {
	rootCmd.AddCommand(newSearchCommand(), newAggregateCommand(), newCatCommand())
}
