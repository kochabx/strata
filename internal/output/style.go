package output

import (
	"fmt"
	"io"
	"strings"

	"github.com/charmbracelet/colorprofile"
	"github.com/charmbracelet/x/ansi"
)

func Success(w io.Writer, format string, args ...any) error {
	return Text(w, badge("OK", green)+" "+displayText(fmt.Sprintf(format, args...))+"\n")
}

func Warn(w io.Writer, format string, args ...any) error {
	return Text(w, badge("WARN", amber)+" "+displayText(fmt.Sprintf(format, args...))+"\n")
}

func Error(w io.Writer, format string, args ...any) {
	_ = Text(w, badge("ERROR", rose)+" "+displayText(fmt.Sprintf(format, args...))+"\n")
}

func Skip(w io.Writer, format string, args ...any) error {
	return Text(w, badge("SKIP", secondary)+" "+displayText(fmt.Sprintf(format, args...))+"\n")
}

func Notice(w io.Writer, format string, args ...any) error {
	return Text(w, Muted(fmt.Sprintf(format, args...))+"\n")
}

// Text adapts rendered ANSI styles and propagates write failures.
func Text(w io.Writer, text string) error {
	profile := terminalProfile(w)
	if profile == colorprofile.NoTTY {
		text = ansi.Strip(text)
	}
	if profile == colorprofile.NoTTY || profile == colorprofile.TrueColor {
		_, err := io.WriteString(w, text)
		return err
	}
	writer := colorprofile.Writer{Forward: w, Profile: profile}
	_, err := writer.WriteString(text)
	return err
}

// Styled returns text adapted to the writer, for callers that own the write.
func Styled(w io.Writer, text string) string {
	var out strings.Builder
	if profile := terminalProfile(w); profile == colorprofile.TrueColor {
		return text
	} else if profile == colorprofile.NoTTY {
		return ansi.Strip(text)
	} else {
		writer := colorprofile.Writer{Forward: &out, Profile: profile}
		_, _ = writer.WriteString(text)
		return out.String()
	}
}

// RestoreSummary displays the result of a streamed restore.
func RestoreSummary(w io.Writer, dir string, restored, skipped, elapsed int64, complete bool) error {
	status, lead := badge("OK", green), "恢复完成：恢复 "
	if !complete {
		status, lead = badge("WARN", amber), "恢复未完成：已恢复 "
	}
	return Text(w, status+" "+lead+Size(fmt.Sprint(restored))+" 个文件，跳过 "+Size(fmt.Sprint(skipped))+
		" 个文件；输出目录："+formatPath(dir)+"；耗时："+Size(fmt.Sprint(elapsed))+" ms\n")
}
