package output

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/charmbracelet/x/ansi"
	"github.com/charmbracelet/x/term"
	"github.com/kochabx/strata/internal/strata"
)

// Keep integer and decimal text exact when decoding arbitrary records for display.
var exactNumbers = json.UnmarshalFromFunc(func(decoder *jsontext.Decoder, value *any) error {
	if decoder.PeekKind() != '0' {
		return errors.ErrUnsupported
	}
	number, err := decoder.ReadValue()
	if err != nil {
		return err
	}
	*value = number.Clone()
	return nil
})

const (
	FormatText   = "text"
	FormatJSON   = "json"
	FormatNDJSON = "ndjson"
)

// ResultEncoder preserves JSON for pipes and renders readable records on terminals.
// Each Encode writes immediately, so long-running commands retain streaming output.
type ResultEncoder struct {
	count int
	out   io.Writer
	json  *jsontext.Encoder
	text  bool
}

func NewResultEncoder(out io.Writer, format string) *ResultEncoder {
	file, terminal := out.(interface{ Fd() uintptr })
	text := format == FormatText || format == "" && terminal && term.IsTerminal(file.Fd())
	encoder := jsontext.NewEncoder(out)
	return &ResultEncoder{out: out, json: encoder, text: text}
}

func (e *ResultEncoder) SetIndent(prefix, indent string) {
	e.json.Reset(e.out, e.json.Options(), jsontext.WithIndentPrefix(prefix), jsontext.WithIndent(indent))
}

func (e *ResultEncoder) Encode(value any) error {
	e.count++
	if !e.text {
		return json.MarshalEncode(e.json, value)
	}
	switch value := value.(type) {
	case []strata.ReclaimRecord:
		if len(value) == 0 {
			return e.message("暂无回收记录")
		}
		for _, row := range value {
			if err := e.reclaim(row); err != nil {
				return err
			}
		}
		return nil
	case *strata.ReclaimRecord:
		if value == nil {
			return e.message("未找到回收记录")
		}
		return e.reclaim(*value)
	case []strata.JobRecord:
		if len(value) == 0 {
			return e.message("暂无归档任务")
		}
		for _, row := range value {
			if err := e.job(row); err != nil {
				return err
			}
		}
		return nil
	case *strata.JobRecord:
		if value == nil {
			return e.message("未找到任务")
		}
		return e.job(*value)
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var decoded any
	if err := json.Unmarshal(data, &decoded, json.WithUnmarshalers(exactNumbers)); err != nil {
		return err
	}
	if rows, ok := decoded.([]any); ok && len(rows) == 0 {
		return e.message("暂无记录")
	}
	var out strings.Builder
	if e.count > 1 {
		out.WriteByte('\n')
	}
	if _, ok := value.(strata.PreviewEntry); ok {
		if fields, ok := decoded.(map[string]any); ok {
			delete(fields, "size")
		}
	}
	renderResult(&out, decoded, "", 0, TerminalWidth(e.out))
	return Text(e.out, out.String())
}

func (e *ResultEncoder) message(s string) error { return Notice(e.out, "%s", s) }

func (e *ResultEncoder) job(row strata.JobRecord) error {
	job := row.Job
	status := strings.ToUpper(job.Status.String())
	switch job.Status {
	case strata.JobComplete:
		status = badge(status, green)
	case strata.JobFailed, strata.JobCanceled:
		status = badge(status, rose)
	default:
		status = badge(status, cyan)
	}
	var out strings.Builder
	fmt.Fprintf(&out, "%s  %s\n", Name(row.ID), status)
	fmt.Fprintf(&out, "  %s %s   %s %s\n", Label("机器"), Muted(row.MachineID), Label("更新"), Muted(row.UpdatedAt.Format("2006-01-02 15:04:05 -07:00")))
	fmt.Fprintf(&out, "  %s  %s  %d/%d · %s · %s · %s · %s\n",
		Label("进度"), progressBar(job.Completed, job.Total, 10), job.Completed, job.Total,
		summaryCount("上传", job.Stats.Pushed, okStyle), summaryCount("失败", job.Stats.Failed, errorStyle),
		summaryCount("跳过", job.Stats.Skipped, mutedStyle), summaryCount("扫描错误", job.Stats.ScanErrors, errorStyle))
	if job.Stale {
		fmt.Fprintln(&out, "  "+badge("WARN", amber)+" "+Muted("状态可能已过期"))
	}
	if job.Error != "" {
		writeResultField(&out, "错误", job.Error, 2, TerminalWidth(e.out))
	}
	out.WriteByte('\n')
	return Text(e.out, out.String())
}

func writeResultField(out *strings.Builder, key, value string, indent, width int) {
	writeAlignedResultField(out, key, value, indent, width, DisplayWidth(displayText(key)))
}

func writeAlignedResultField(out *strings.Builder, key, value string, indent, width, labelWidth int) {
	key = displayText(key)
	text := displayText(value)
	prefix := strings.Repeat(" ", min(indent, max(0, width-1)))
	label := key + ":" + Spaces(max(0, labelWidth-DisplayWidth(key))+2)
	available := width - DisplayWidth(prefix) - DisplayWidth(label)
	if available < 8 {
		// Keep values readable when labels leave too little room for a column.
		out.WriteString(ansi.Hardwrap(prefix+Label(key+":"), max(1, width), true))
		out.WriteByte('\n')
		prefix = strings.Repeat(" ", min(indent+2, max(0, width-1)))
		label = ""
		available = max(1, width-DisplayWidth(prefix))
	}
	lines := strings.Split(ansi.Hardwrap(text, available, true), "\n")
	for i, line := range lines {
		out.WriteString(prefix)
		if i == 0 {
			out.WriteString(Label(label))
		} else {
			out.WriteString(Spaces(DisplayWidth(label)))
		}
		out.WriteString(line)
		out.WriteByte('\n')
	}
}

func renderResult(out *strings.Builder, value any, key string, indent, width int) {
	switch value := value.(type) {
	case map[string]any:
		if key != "" {
			fmt.Fprintf(out, "%s%s\n", strings.Repeat(" ", indent), Label(displayText(key)))
			indent += 2
		}
		keys := make([]string, 0, len(value))
		for k := range value {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		labelWidth := 0
		for _, k := range keys {
			switch value[k].(type) {
			case map[string]any, []any:
			default:
				labelWidth = max(labelWidth, DisplayWidth(displayText(k)))
			}
		}
		// A single unusually long field must not consume the entire value column.
		labelWidth = min(labelWidth, max(0, (width-indent)/3))
		for _, k := range keys {
			switch v := value[k].(type) {
			case map[string]any, []any:
				renderResult(out, v, k, indent, width)
			default:
				text := "—"
				if v != nil {
					text = fmt.Sprint(v)
				}
				writeAlignedResultField(out, k, text, indent, width, labelWidth)
			}
		}
	case []any:
		if len(value) == 0 {
			writeResultField(out, key, "无记录", indent, width)
			return
		}
		for i, v := range value {
			renderResult(out, v, fmt.Sprintf("%s [%d]", key, i+1), indent, width)
			out.WriteByte('\n')
		}
	default:
		text := "—"
		if value != nil {
			text = fmt.Sprint(value)
		}
		writeResultField(out, key, text, indent, width)
	}
}

// Finish makes a successful empty stream visible without masking execution errors.
func (e *ResultEncoder) Finish(err error) error {
	if err != nil || e.count > 0 {
		return err
	}
	if e.text {
		return e.message("暂无匹配文件")
	}
	return e.Encode([]any{})
}

func (e *ResultEncoder) reclaim(row strata.ReclaimRecord) error {
	status := displayText(string(row.Outcome))
	switch row.Outcome {
	case strata.ReclaimFailed, strata.ReclaimCanceled:
		status = badge(status, rose)
	case strata.ReclaimDeleted:
		status = badge(status, green)
	default:
		status = badge(status, secondary)
	}
	var out strings.Builder
	fmt.Fprintf(&out, "%s  %s\n", SourceName(displayText(row.ID)), status)
	writeAlignedResultField(&out, "来源", row.SourceName, 2, TerminalWidth(e.out), 4)
	writeAlignedResultField(&out, "阶段", row.Phase, 2, TerminalWidth(e.out), 4)
	writeResultField(&out, "路径", row.Path, 2, TerminalWidth(e.out))
	writeAlignedResultField(&out, "原因", string(row.Reason), 2, TerminalWidth(e.out), 4)
	writeAlignedResultField(&out, "尝试", fmt.Sprint(row.Attempts), 2, TerminalWidth(e.out), 4)
	if row.Error != "" {
		writeResultField(&out, "错误", row.Error, 2, TerminalWidth(e.out))
	}
	out.WriteByte('\n')
	return Text(e.out, out.String())
}
