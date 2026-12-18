package output

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func FileInfos(files []strata.FileInfo, opts Options) string {
	headers := []string{"位置", "机器", "来源", "路径", "大小", "ID"}
	rows := make([][]string, 0, len(files))
	for _, f := range files {
		id := Muted("—")
		if f.ID > 0 {
			id = Size("#" + strconv.FormatInt(f.ID, 10))
		}
		location := badge("LIVE", green)
		if f.Location == strata.LocationArchived {
			location = badge("ARCH", cyan)
		}
		rows = append(rows, []string{location, Muted(shortMachine(f.MachineID)), SourceName(f.Source),
			formatPath(f.Name), Size(strata.FormatSize(f.Size)), id})
	}
	return renderTable(headers, rows, opts, 3, 4, 5)
}

func cmpWidth(width int) int {
	if width <= 0 {
		return defaultWidth
	}
	return width
}

// shortMachine keeps ASCII machine IDs compact while preserving UTF-8.
func shortMachine(id string) string {
	for offset := range id {
		if offset >= 12 {
			return id[:offset]
		}
	}
	return id
}

// FileLabel identifies a file in diagnostic output.
func FileLabel(f strata.FileInfo) string {
	label := f.Source + "/" + f.Name
	if f.Location == strata.LocationArchived {
		return label + fmt.Sprintf(" #%d", f.ID)
	}
	if f.MachineID != "" {
		return label + " (live @" + shortMachine(f.MachineID) + ")"
	}
	return label + " (live)"
}

// Highlighter finds literal or regular expression ranges in returned log text.
type Highlighter struct{ pattern *regexp.Regexp }

func NewHighlighter(text, pattern string) Highlighter {
	if pattern == "" {
		pattern = regexp.QuoteMeta(text)
	}
	if pattern == "" {
		return Highlighter{}
	}
	compiled, _ := regexp.Compile(pattern) // The query router reports invalid patterns.
	return Highlighter{pattern: compiled}
}

func (h Highlighter) render(text string) string {
	if h.pattern == nil {
		return displayText(text)
	}
	var out strings.Builder
	start := 0
	for _, span := range h.pattern.FindAllStringIndex(text, -1) {
		if span[0] == span[1] {
			continue
		}
		out.WriteString(displayText(text[start:span[0]]))
		out.WriteString(hitStyle.Render(displayText(text[span[0]:span[1]])))
		start = span[1]
	}
	out.WriteString(displayText(text[start:]))
	return out.String()
}

// Matches prints each line once, preferring a hit over overlapping context.
func Matches(f strata.FileInfo, matches []strata.Match, highlight ...Highlighter) string {
	var highlighter Highlighter
	if len(highlight) > 0 {
		highlighter = highlight[0]
	}
	type resultLine struct {
		text string
		hit  bool
	}
	lines := make(map[int64]resultLine)
	for _, m := range matches {
		for _, context := range [][]strata.TextLine{m.Before, m.After} {
			for _, line := range context {
				if _, exists := lines[line.Number]; !exists {
					lines[line.Number] = resultLine{text: line.Text}
				}
			}
		}
		lines[m.Line] = resultLine{text: m.Text, hit: true}
	}
	numbers := make([]int64, 0, len(lines))
	for number := range lines {
		numbers = append(numbers, number)
	}
	slices.Sort(numbers)
	var out strings.Builder
	title := formatPath(f.Name)
	if f.Source != "" {
		title = formatPath(f.Source + "/" + f.Name)
	}
	sep := " " + dimStyle.Render("·") + " "
	if f.Location == strata.LocationArchived && f.ID > 0 {
		title += sep + Size(fmt.Sprintf("#%d", f.ID))
	}
	fmt.Fprintf(&out, "%s%s%s\n", title, sep, Muted(fmt.Sprintf("%d 处命中", len(matches))))
	var previous int64
	for i, number := range numbers {
		if i > 0 && number > previous+1 {
			out.WriteByte('\n')
		}
		line := lines[number]
		if line.hit {
			out.WriteString(highlighter.render(line.text))
		} else {
			out.WriteString(Muted(line.text))
		}
		out.WriteByte('\n')
		previous = number
	}
	return out.String()
}

// Nodes renders live agents and distinguishes discovery from database leases.
func Nodes(nodes []strata.NodeLease, now time.Time, options ...Options) string {
	opts := Options{}
	if len(options) > 0 {
		opts = options[0]
	}
	headers := []string{"状态", "机器", "地址", "版本", "租约", "来源"}
	rows := make([][]string, 0, len(nodes))
	dash := Muted("—")
	for _, n := range nodes {
		lease := Muted("static")
		if !n.LeaseUntil.IsZero() {
			lease = Muted(max(n.LeaseUntil.Sub(now).Round(time.Second), 0).String())
		}
		address, version, sources := dash, dash, dash
		if n.AdvertiseURL != "" {
			address = Name(n.AdvertiseURL)
		}
		if n.Version != "" {
			version = VersionBadge(n.Version)
		}
		if len(n.Sources) > 0 {
			sources = SourceName(strings.Join(n.Sources, ", "))
		}
		rows = append(rows, []string{badge("LIVE", green), Name(n.MachineID), address, version, lease, sources})
	}
	return renderTable(headers, rows, opts, 5)
}

func Check(name string, ok bool, detail string, width ...int) string {
	status := badge("PASS", green)
	if !ok {
		status = badge("FAIL", rose)
	}
	name = displayText(name)
	aligned := name
	if len(width) > 0 {
		aligned = PadOrTrunc(name, width[0], true)
	}
	if detail == "" {
		return status + "  " + Name(name) + "\n"
	}
	return status + "  " + Name(aligned) + "  " + Muted(detail) + "\n"
}
