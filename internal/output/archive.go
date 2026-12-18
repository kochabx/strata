package output

import (
	"fmt"
	"strings"

	lipgloss "charm.land/lipgloss/v2"
	"github.com/kochabx/strata/internal/strata"
)

func ArchiveSummary(summary strata.Summary) string {
	var out strings.Builder
	stats := summary.Stats
	reclaim := stats.Reclaim
	results := []string{
		summaryCount("上传", stats.Pushed, okStyle),
		summaryCount("失败", stats.Failed, errorStyle),
		summaryCount("跳过", stats.Skipped, mutedStyle),
		summaryCount("扫描错误", stats.ScanErrors, errorStyle),
	}
	reclaimed := []string{
		summaryCount("删除", reclaim.Deleted, warningStyle),
		summaryCount("保留", reclaim.Retained, mutedStyle),
		summaryCount("变化", reclaim.Changed, warningStyle),
		summaryCount("缺失", reclaim.Missing, mutedStyle),
		summaryCount("取消", reclaim.Canceled, warningStyle),
		summaryCount("失败", reclaim.Failed, errorStyle),
	}
	status := badge("OK", green)
	if stats.Failed+stats.ScanErrors+reclaim.Failed+reclaim.Canceled > 0 {
		status = badge("WARN", amber)
	}
	fmt.Fprintf(&out, "%s  %s\n  %s  %s    %s  %s\n", Name(summary.ID), status,
		Label("归档"), strings.Join(results, "  "), Label("回收"), strings.Join(reclaimed, "  "))
	for _, issue := range reclaim.Issues {
		fmt.Fprintf(&out, "  回收 %s [%s/%s]：%s", displayText(issue.SourcePath), displayText(string(issue.Outcome)), displayText(string(issue.Reason)), displayText(issue.Phase))
		if issue.Error != "" {
			fmt.Fprintf(&out, "：%s", displayText(issue.Error))
		}
		out.WriteByte('\n')
	}
	if reclaim.Omitted > 0 {
		fmt.Fprintf(&out, "  另有 %d 条回收异常，请按 task_id=%s 查询日志\n", reclaim.Omitted, displayText(summary.ID))
	}
	return out.String()
}

func summaryCount(label string, count int64, emphasis lipgloss.Style) string {
	if count == 0 {
		emphasis = mutedStyle
	}
	return Label(label) + " " + emphasis.Bold(false).Render(fmt.Sprint(count))
}
