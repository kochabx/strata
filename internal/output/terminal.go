package output

import (
	"io"
	"os"
	"strconv"

	"github.com/charmbracelet/colorprofile"
	"github.com/charmbracelet/x/term"
)

const defaultWidth = 80

// TerminalWidth queries the actual output terminal, so font and window changes
// are reflected at the next render. COLUMNS and 80 are fallbacks for non-TTY output.
func TerminalWidth(w io.Writer) int {
	if file, ok := w.(interface{ Fd() uintptr }); ok {
		if width, _, err := term.GetSize(file.Fd()); err == nil && width > 0 {
			return width
		}
	}
	if width, err := strconv.Atoi(os.Getenv("COLUMNS")); err == nil && width > 0 && width <= 4096 {
		return width
	}
	return defaultWidth
}

// ColorEnabled reports whether this stream can receive color.
func ColorEnabled(w io.Writer) bool {
	return terminalProfile(w) >= colorprofile.ANSI
}

func terminalProfile(w io.Writer) colorprofile.Profile {
	if os.Getenv("NO_COLOR") != "" || os.Getenv("TERM") == "dumb" {
		return colorprofile.NoTTY
	}
	if forced := os.Getenv("FORCE_COLOR"); forced != "" {
		switch forced {
		case "0":
			return colorprofile.NoTTY
		case "1":
			return colorprofile.ANSI
		case "2":
			return colorprofile.ANSI256
		case "3":
			return colorprofile.TrueColor
		}
		return max(colorprofile.ANSI, colorprofile.Detect(w, os.Environ()))
	}
	file, ok := w.(interface{ Fd() uintptr })
	if !ok || !term.IsTerminal(file.Fd()) {
		return colorprofile.NoTTY
	}
	profile := colorprofile.Detect(w, os.Environ())
	if profile < colorprofile.ANSI {
		return colorprofile.NoTTY
	}
	return profile
}
