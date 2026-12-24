package cmd

import (
	"errors"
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
					for _, w := range page.Warnings {
						_ = output.Warn(cmd.ErrOrStderr(), "节点 %s 未响应：%s", w.MachineID, w.Error)
					}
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
	command.Flags().StringVar(&scope, "scope", "all", "检索范围：all / local / archived")
	maxMatchesUsage := fmt.Sprintf("每次请求返回的匹配总数（1–%d，不传时由服务端决定，默认 %d）",
		app.MaxMatchesLimit, app.DefaultMaxMatches)
	command.Flags().IntVar(&maxMatches, "max-matches", 0, maxMatchesUsage)
	command.Flags().StringSliceVar(&fields, "fields", nil, "仅保留 JSON 匹配行中的指定字段（逗号分隔或重复传入）")
	command.Flags().StringVar(&cursor, "cursor", "", "从上次输出的游标继续")
	command.Flags().BoolVar(&once, "once", false, "只执行一次请求，输出续扫游标")
	command.Flags().BoolVar(&raw, "raw", false, "跳过脱敏（仅本地配置模式）")
	return command
}

func newCatCommand() *cobra.Command {
	var id, from int64
	var lines, tail int
	var source, name, machine, location string
	var raw bool
	command := &cobra.Command{
		GroupID: fileGroup,
		Use:     "cat",
		Short:   "读取在线或已归档文件的行区间或末尾",
		Long:    "按归档 ID（--id）或来源与文件名（-a/-f）读取文件；未指定 --location 时优先读取在线文件，不存在则回退到最新归档。",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if id == 0 && (source == "" || name == "") {
				return errors.New("请指定 --id，或同时指定 -a/--source 与 -f/--file")
			}
			if tail < 0 || lines < 0 || from < 0 {
				return errors.New("--from、--lines 与 --tail 不能为负数")
			}
			req := app.ReadRequest{
				ArchiveID: id,
				Location:  strata.Location(location),
				MachineID: machine,
				Source:    source,
				Name:      name,
				Raw:       raw,
			}
			return withReadRuntime(cmd, func(runtime *app.ReadRuntime) error {
				asJSON := jsonOutput(cmd)
				encoder := newResultEncoder(cmd)
				emit := func(result strata.ReadResult) error {
					if asJSON {
						return encoder.Encode(result)
					}
					for _, line := range result.Lines {
						if _, err := fmt.Fprintln(cmd.OutOrStdout(), line.Text); err != nil {
							return err
						}
					}
					return nil
				}
				if tail > 0 {
					req.Tail = tail
					result, err := runtime.Reader.Read(cmd.Context(), req)
					if err != nil {
						return err
					}
					return emit(result)
				}
				// Page through the file; --lines 0 reads to the end.
				req.From = max(from, 1)
				remaining := lines
				for {
					req.Count = 1000
					if lines > 0 {
						req.Count = min(remaining, 1000)
					}
					result, err := runtime.Reader.Read(cmd.Context(), req)
					if err != nil {
						return err
					}
					if err := emit(result); err != nil {
						return err
					}
					if len(result.Lines) < req.Count {
						return nil
					}
					remaining -= len(result.Lines)
					if lines > 0 && remaining <= 0 {
						return nil
					}
					req.From += int64(len(result.Lines))
					// Keep reading the same file the first page resolved to.
					if req.ArchiveID == 0 && result.File.ID > 0 {
						req.ArchiveID = result.File.ID
					} else if result.File.Location == strata.LocationLocal {
						req.Location, req.MachineID = strata.LocationLocal, result.File.MachineID
					}
				}
			})
		},
	}
	command.Flags().Int64Var(&id, "id", 0, "归档 ID")
	command.Flags().StringVarP(&source, "source", "a", "", "来源名称")
	command.Flags().StringVarP(&name, "file", "f", "", "文件名（来源内相对路径）")
	command.Flags().StringVar(&machine, "machine", "", "机器 ID（多个节点提供同一来源时必填）")
	command.Flags().StringVar(&location, "location", "", "local（在线文件）或 archived（最新归档）")
	command.Flags().Int64Var(&from, "from", 1, "起始行号")
	command.Flags().IntVarP(&lines, "lines", "n", 0, "读取行数（0 表示读到末尾）")
	command.Flags().IntVar(&tail, "tail", 0, "只输出最后 N 行（最多 1000）")
	command.Flags().BoolVar(&raw, "raw", false, "跳过脱敏（仅本地配置模式）")
	addRemoteFlags(command)
	return command
}

func init() {
	rootCmd.AddCommand(newSearchCommand(), newAggregateCommand(), newCatCommand())
}
