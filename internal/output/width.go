package output

import (
	"strings"

	"github.com/charmbracelet/x/ansi"
)

// DisplayWidth measures terminal cells, including grapheme clusters and ANSI styles.
func DisplayWidth(s string) int { return ansi.StringWidth(s) }

func PadOrTrunc(s string, width int, noTruncate bool) string {
	if width <= 0 {
		return s
	}
	if !noTruncate && DisplayWidth(s) > width {
		tail := "…"
		s = ansi.Truncate(s, width, tail)
	}
	return s + Spaces(width-DisplayWidth(s))
}

func Spaces(n int) string { return strings.Repeat(" ", max(n, 0)) }
