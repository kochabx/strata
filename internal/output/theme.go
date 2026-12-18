package output

import (
	"fmt"
	"image/color"
	"regexp"
	"strings"
	"unicode"

	lipgloss "charm.land/lipgloss/v2"
)

var (
	// ANSI 16-color palette (adapts to the user's terminal theme).
	rose      = lipgloss.Color("1")
	green     = lipgloss.Color("2")
	amber     = lipgloss.Color("3")
	cyan      = lipgloss.Color("6")
	secondary = lipgloss.Color("8")

	headingStyle = lipgloss.NewStyle().Bold(true)
	headerStyle  = headingStyle.Underline(true)
	mutedStyle   = lipgloss.NewStyle().Faint(true)
	dimStyle     = lipgloss.NewStyle().Faint(true)
	labelStyle   = lipgloss.NewStyle().Faint(true)
	sourceStyle  = lipgloss.NewStyle().Foreground(cyan)
	nameStyle    = lipgloss.NewStyle().Bold(true)
	sizeStyle    = lipgloss.NewStyle()
	okStyle      = lipgloss.NewStyle().Foreground(green).Bold(true)
	errorStyle   = lipgloss.NewStyle().Foreground(rose).Bold(true)
	warningStyle = lipgloss.NewStyle().Foreground(amber)
	hitStyle     = lipgloss.NewStyle().Foreground(amber)
)

func badge(text string, fg color.Color) string {
	return lipgloss.NewStyle().Foreground(fg).Bold(true).Render(displayText(text))
}

func Brand() string { return headingStyle.Render("strata") }

func Heading(s string) string      { return headingStyle.Render(displayText(s)) }
func Label(s string) string        { return labelStyle.Render(displayText(s)) }
func SourceName(s string) string   { return sourceStyle.Render(displayText(s)) }
func Name(s string) string         { return nameStyle.Render(displayText(s)) }
func Size(s string) string         { return sizeStyle.Render(displayText(s)) }
func Muted(s string) string        { return mutedStyle.Render(displayText(s)) }
func VersionBadge(s string) string { return Muted(s) }

func formatPath(path string) string {
	slash := strings.LastIndexByte(path, '/')
	if slash < 0 {
		return Name(path)
	}
	return mutedStyle.Render(displayText(path[:slash+1])) + Name(path[slash+1:])
}

func progressBar(done, total int64, width int) string {
	if total <= 0 || width <= 0 {
		return Muted("—")
	}
	progress := float64(min(max(done, 0), total)) / float64(total)
	filled := int(progress * float64(width))
	return okStyle.Render(strings.Repeat("█", filled)) + dimStyle.Render(strings.Repeat("░", width-filled)) +
		" " + Size(fmt.Sprintf("%d%%", int(progress*100)))
}

func CommandHint(label, snippet string) string {
	return Muted(label) + sourceStyle.Bold(true).Render(displayText(snippet))
}

var flagLine = regexp.MustCompile(`^(\s*)((?:-[^\s,]+, )?--[^\s]+|-[^\s]+)(.*)$`)
var flagDefault = regexp.MustCompile(`\(default .*\)$`)

func FormatFlagUsages(usages string) string {
	var out strings.Builder
	for i, line := range strings.Split(usages, "\n") {
		if i > 0 {
			out.WriteByte('\n')
		}
		parts := flagLine.FindStringSubmatch(line)
		if parts == nil {
			out.WriteString(displayText(line))
			continue
		}
		out.WriteString(parts[1])
		out.WriteString(SourceName(parts[2]))
		rest := parts[3]
		if before, after, ok := strings.Cut(rest, "  "); ok {
			out.WriteString(Muted(before))
			out.WriteString("  ")
			rest = after
		}
		out.WriteString(flagDefault.ReplaceAllStringFunc(displayText(rest), func(s string) string { return Muted(s) }))
	}
	return out.String()
}

// Display stored controls visibly so a record cannot introduce terminal commands.
func displayText(text string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case '\n':
			return '↵'
		case '\r':
			return '␍'
		case '\t':
			return '⇥'
		}
		if unicode.IsControl(r) {
			return '�'
		}
		return r
	}, text)
}
