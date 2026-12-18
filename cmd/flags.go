package cmd

import (
	"github.com/kochabx/strata/internal/input"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

// AddRootFlags 定义 root 命令使用的 flags
func AddRootFlags(cmd *cobra.Command) {
	cmd.PersistentFlags().StringP(flagConfig, "c", "", "配置文件路径")
	cmd.PersistentFlags().BoolP(flagDebug, "d", false, "启用调试模式")
}

// AddLsFlags 定义 ls 子命令使用的 flags
func AddLsFlags(cmd *cobra.Command) {
	cmd.Flags().Bool(flagNoTruncate, false, "禁用输出截断")
	cmd.Flags().String("group", "", "已归档文件的展示分组")
}

// AddPushFlags 定义 push 子命令使用的 flags
func AddPushFlags(cmd *cobra.Command) {
	cmd.Flags().StringP("source", "a", "", "来源名称")
	cmd.Flags().Bool("dry-run", false, "仅预览本地上传与清理计划，不连接数据库或对象存储")
}

// AddFilterFlags 定义 ls/pull/thaw 子命令使用的搜索/筛选 flags
func AddFilterFlags(cmd *cobra.Command) {
	cmd.Flags().StringP("source", "a", "", "来源名称")
	cmd.Flags().StringP("file", "f", "", "文件名")
	cmd.Flags().String("fingerprint", "", "文件内容指纹")
	cmd.Flags().StringP("contains", "k", "", "用于快速包含匹配路径的关键字")
	cmd.Flags().StringP("match", "m", "", "用于匹配路径的正则表达式")
	cmd.Flags().String("range", "", "时间范围（例如：1h, 1d, 7d）")
	cmd.Flags().String("start", "", "起始时间（具体时间）")
	cmd.Flags().String("end", "", "结束时间（具体时间）")
	cmd.Flags().String("machine", "", "按产生文件的机器 ID 筛选")
	if cmd.Name() == "ls" {
		cmd.Flags().Int("limit", strata.DefaultFileLimit, "每页文件数量")
		cmd.Flags().String(flagCursor, "", "下一页游标")
	}
}

// ApplyFilterOverridesToModel 从 flag 读取参数并构建 Filter 对象
func ApplyFilterOverridesToModel(cmd *cobra.Command) (*strata.Query, error) {
	filter := &strata.Query{}
	for _, entry := range []struct {
		name   string
		target *string
	}{
		{"group", &filter.DisplayGroup}, {"source", &filter.SourceName},
		{"file", &filter.Name}, {"fingerprint", &filter.Fingerprint},
		{"contains", &filter.Contains}, {"match", &filter.Pattern},
		{"machine", &filter.MachineID}, {flagCursor, &filter.Cursor},
	} {
		if cmd.Flags().Changed(entry.name) {
			value, err := cmd.Flags().GetString(entry.name)
			if err != nil {
				return nil, err
			}
			*entry.target = value
		}
	}
	var bounds [3]string
	for i, flag := range []string{"range", "start", "end"} {
		if cmd.Flags().Changed(flag) {
			value, err := cmd.Flags().GetString(flag)
			if err != nil {
				return nil, err
			}
			bounds[i] = value
		}
	}
	var err error
	filter.TimeRange, err = input.TimeRange(bounds[0], bounds[1], bounds[2], nil, nil)
	if err != nil {
		return nil, err
	}
	if cmd.Flags().Lookup("limit") != nil {
		filter.Limit, err = cmd.Flags().GetInt("limit")
		if err != nil {
			return nil, err
		}
	}
	if err := filter.Validate(); err != nil {
		return nil, err
	}
	return filter, nil
}
