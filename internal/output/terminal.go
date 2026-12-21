package output

import (
	"io"
	"os"
	"strconv"
	"sync"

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

type profileCacheKey struct {
	fd         uintptr
	noColor    string
	forceColor string
	termEnv    string
}

var profileCache sync.Map

func terminalProfile(w io.Writer) colorprofile.Profile {
	noColor := os.Getenv("NO_COLOR")
	termEnv := os.Getenv("TERM")
	if noColor != "" || termEnv == "dumb" {
		return colorprofile.NoTTY
	}
	forceColor := os.Getenv("FORCE_COLOR")
	if forceColor != "" {
		switch forceColor {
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
	if !ok {
		return colorprofile.NoTTY
	}
	fd := file.Fd()
	key := profileCacheKey{fd: fd, noColor: noColor, forceColor: forceColor, termEnv: termEnv}
	if cached, ok := profileCache.Load(key); ok {
		return cached.(colorprofile.Profile)
	}
	var profile colorprofile.Profile
	if !term.IsTerminal(fd) {
		profile = colorprofile.NoTTY
	} else {
		profile = colorprofile.Detect(w, os.Environ())
		if profile < colorprofile.ANSI {
			profile = colorprofile.NoTTY
		}
	}
	profileCache.Store(key, profile)
	return profile
}
