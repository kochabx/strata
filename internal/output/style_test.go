package output

import (
	"bytes"
	"io"
	"strings"
	"testing"

	lipgloss "charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
)

func TestError(t *testing.T) {
	var buf bytes.Buffer
	Error(&buf, "connection refused")
	got := buf.String()
	if !strings.Contains(got, "ERROR") {
		t.Fatalf("error output = %q, want prefix", got)
	}
	if !strings.Contains(got, "connection refused") {
		t.Fatalf("error output = %q, want message", got)
	}
}

func TestErrorWriter(t *testing.T) {
	var buf bytes.Buffer
	Error(&buf, "node=%s metrics 检查失败: %s", "10-103-0-10", "connect: no route to host")
	got := buf.String()
	if !strings.Contains(got, "ERROR") {
		t.Fatalf("error output = %q, want prefix", got)
	}
	if !strings.Contains(got, "node=10-103-0-10 metrics 检查失败: connect: no route to host") {
		t.Fatalf("error output = %q, want message", got)
	}
}

func TestSuccessWriter(t *testing.T) {
	var buf bytes.Buffer
	Success(&buf, "Consul 可访问: %s", "https://consul.example.com")
	got := buf.String()
	if !strings.Contains(got, "OK") {
		t.Fatalf("success output = %q, want prefix", got)
	}
	if !strings.Contains(got, "Consul 可访问: https://consul.example.com") {
		t.Fatalf("success output = %q, want message", got)
	}
}

func TestOutputPropagatesWriteErrors(t *testing.T) {
	for _, write := range []func() error{
		func() error { return Text(failingOutput{}, "result") },
		func() error { return Notice(failingOutput{}, "暂无匹配文件") },
		func() error { return Success(failingOutput{}, "完成") },
	} {
		if err := write(); err == nil {
			t.Fatal("write failure ignored")
		}
	}
}

type failingOutput struct{}

func (failingOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestTerminalColorProfiles(t *testing.T) {
	t.Setenv("TERM", "xterm-256color")
	for _, tc := range []struct {
		name, force, noColor string
		ansi, trueColor      bool
	}{
		{"pipe", "", "", false, false},
		{"disabled", "0", "", false, false},
		{"basic", "1", "", true, false},
		{"256", "2", "", true, false},
		{"truecolor", "3", "", true, true},
		{"no-color wins", "3", "1", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FORCE_COLOR", tc.force)
			t.Setenv("NO_COLOR", tc.noColor)
			var out bytes.Buffer
			if err := Warn(&out, "cannot reach %s", "node"); err != nil {
				t.Fatal(err)
			}
			got := out.String()
			if ColorEnabled(&out) != tc.ansi || strings.Contains(got, "\x1b[") != tc.ansi ||
				!strings.Contains(ansi.Strip(got), "cannot reach node") {
				t.Fatalf("unexpected profile output: %q", got)
			}
			var trueColorOut bytes.Buffer
			sample := lipgloss.NewStyle().Foreground(lipgloss.Color("#123456")).Render("x")
			if err := Text(&trueColorOut, sample); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(trueColorOut.String(), ";2;") != tc.trueColor {
				t.Fatalf("unexpected truecolor output: %q", trueColorOut.String())
			}
		})
	}
	t.Setenv("TERM", "dumb")
	t.Setenv("FORCE_COLOR", "3")
	if ColorEnabled(&bytes.Buffer{}) {
		t.Fatal("dumb terminal enabled color")
	}
}

func TestFlagUsagesAndCommandHintKeepCopyableText(t *testing.T) {
	text := "  -c, --config string  config file (default \"config.yaml\")\n      --debug          debug logs"
	styled := FormatFlagUsages(text)
	if got := ansi.Strip(styled); got != text || got == styled {
		t.Fatalf("flag formatting=%q", styled)
	}
	if got := ansi.Strip(CommandHint("下一页：", "--cursor token")); got != "下一页：--cursor token" {
		t.Fatal(got)
	}
}
