package output

import (
	"slices"
	"strings"

	lipgloss "charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/table"
	"github.com/charmbracelet/x/ansi"
	"github.com/kochabx/strata/internal/strata"
)

type Options struct {
	NoTruncate bool
	Width      int
}

func Files(files []*strata.File, opts Options) string {
	headers := []string{"来源", "分组", "路径", "大小", "远端"}
	rows := make([][]string, 0, len(files))
	for _, file := range files {
		if file != nil {
			rows = append(rows, []string{
				SourceName(file.SourceName), Name(file.DisplayGroup), formatPath(file.Name),
				Size(strata.FormatSize(file.Metadata.Size)), availabilityIndicator(file.Object.Availability),
			})
		}
	}
	return renderTable(headers, rows, opts, 2, 3)
}

func File(file *strata.File, opts Options) string {
	return strings.TrimSuffix(Files([]*strata.File{file}, opts), "\n")
}

// renderTable gives flexible text the space left by the observed fixed
// columns. Records switch to labelled blocks when the columns cannot fit.
func renderTable(headers []string, rows [][]string, opts Options, flex int, right ...int) string {
	if len(rows) == 0 {
		return ""
	}
	width := cmpWidth(opts.Width)
	widths := make([]int, len(headers))
	total := 2 * (len(headers) - 1)
	for i, h := range headers {
		widths[i] = DisplayWidth(h)
		for _, row := range rows {
			widths[i] = max(widths[i], DisplayWidth(row[i]))
		}
		total += widths[i]
	}
	available := widths[flex] + width - total
	if opts.NoTruncate || available < min(widths[flex], max(DisplayWidth(headers[flex]), 16)) {
		return stackedRows(headers, rows, width)
	}
	for _, row := range rows {
		row[flex] = ansi.Truncate(row[flex], available, "…")
	}
	return table.New().
		BorderTop(false).BorderBottom(false).BorderLeft(false).BorderRight(false).
		BorderColumn(false).BorderRow(false).BorderHeader(false).
		StyleFunc(func(row, col int) lipgloss.Style {
			style := lipgloss.NewStyle()
			if row == table.HeaderRow {
				style = headerStyle
			}
			if slices.Contains(right, col) {
				style = style.AlignHorizontal(lipgloss.Right)
			}
			if col < len(headers)-1 {
				style = style.PaddingRight(2)
			}
			return style
		}).Headers(headers...).Rows(rows...).String() + "\n"
}

func stackedRows(headers []string, rows [][]string, width int) string {
	var out strings.Builder
	indent := min(2, max(width-1, 0))
	for n, row := range rows {
		if n > 0 {
			out.WriteByte('\n')
		}
		for i, cell := range row {
			label := Label(headers[i] + ": ")
			labelWidth := DisplayWidth(label)
			available := width - indent - labelWidth
			if available < 4 {
				out.WriteString(ansi.Hardwrap(Spaces(indent)+label, width, true))
				out.WriteByte('\n')
				label, labelWidth = "", 0
				available = width - indent
			}
			for j, line := range strings.Split(ansi.Hardwrap(cell, available, true), "\n") {
				out.WriteString(Spaces(indent))
				if j == 0 {
					out.WriteString(label)
				} else {
					out.WriteString(Spaces(labelWidth))
				}
				out.WriteString(line)
				out.WriteByte('\n')
			}
		}
	}
	return out.String()
}

func availabilityIndicator(status strata.ObjectAvailability) string {
	switch status {
	case strata.ObjectAvailable:
		return badge("ok", green)
	case strata.ObjectMissing:
		return badge("missing", rose)
	case strata.ObjectExpired:
		return badge("expired", amber)
	default:
		return Muted("—")
	}
}
