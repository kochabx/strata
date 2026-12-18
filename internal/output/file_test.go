package output

import (
	"bytes"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/kochabx/strata/internal/strata"
)

func layoutFiles() []*strata.File {
	return []*strata.File{
		{
			SourceName:   "default",
			DisplayGroup: "default",
			Name:         "6.txt",
			Metadata:     strata.FileMetadata{Size: 2},
		},
		{
			SourceName:   "中文来源",
			DisplayGroup: "中文分组",
			Name:         "报告/备份.txt",
			Metadata:     strata.FileMetadata{Size: 2048},
		},
	}
}

func TestFilesUseContentWidthsAndAlignUnicodeColumns(t *testing.T) {
	rendered := ansi.Strip(Files(layoutFiles(), Options{Width: 140}))
	lines := strings.Split(strings.TrimSuffix(rendered, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("unexpected layout:\n%s", rendered)
	}
	first := DisplayWidth(lines[1][:strings.Index(lines[1], "6.txt")])
	second := DisplayWidth(lines[2][:strings.Index(lines[2], "报告/")])
	if first != second || first > 30 {
		t.Fatalf("paths misaligned or excessive padding (%d/%d):\n%s", first, second, rendered)
	}
	for _, line := range lines {
		if DisplayWidth(line) > 70 {
			t.Fatalf("short values expanded to window width: %q", line)
		}
	}
}

func TestFilesFitTerminalWidths(t *testing.T) {
	files := append(layoutFiles(), &strata.File{
		SourceName:   "来源很长的生产环境",
		DisplayGroup: "👨‍👩‍👧‍👦家庭分组",
		Name:         strings.Repeat("目录/", 30) + "archive-👩🏽‍💻.bin",
	})
	for _, width := range []int{12, 20, 40, 60, 80, 120, 180} {
		for _, full := range []bool{false, true} {
			rendered := Files(files, Options{Width: width, NoTruncate: full})
			for line := range strings.SplitSeq(rendered, "\n") {
				if DisplayWidth(line) > width {
					t.Fatalf("width=%d full=%v line width=%d: %q", width, full, DisplayWidth(line), line)
				}
			}
			if full {
				normalized := strings.ReplaceAll(strings.ReplaceAll(ansi.Strip(rendered), "\n", ""), " ", "")
				if !strings.Contains(normalized, files[2].Name) {
					t.Fatalf("full filename lost: width=%d\n%s", width, rendered)
				}
			}
		}
	}
}

func TestFilesEscapeTerminalControls(t *testing.T) {
	rendered := ansi.Strip(Files([]*strata.File{{SourceName: "files", Name: "a\nb\t\x1b[31m.txt"}}, Options{Width: 120}))
	if strings.Count(rendered, "\n") != 2 || !strings.Contains(rendered, "a↵b⇥�[31m.txt") {
		t.Fatalf("unsafe layout: %q", rendered)
	}
}

func TestDisplayWidthAndTruncationUseGraphemes(t *testing.T) {
	for _, text := range []string{"中", "👨‍👩‍👧‍👦", "👩🏽‍💻", "🇨🇳"} {
		if width := DisplayWidth(text); width != 2 {
			t.Fatalf("width(%q)=%d", text, width)
		}
		if got := PadOrTrunc(text+"abc", 3, false); got != text+"…" {
			t.Fatalf("truncated cluster: %q", got)
		}
	}
	if DisplayWidth("\x1b[31m中文\x1b[0m") != 4 {
		t.Fatal("ANSI counted as text")
	}
	if got := PadOrTrunc("hello", 1, false); DisplayWidth(got) > 1 {
		t.Fatalf("narrow truncation overflow: %q", got)
	}
}

func TestTerminalWidthFallbacks(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want int
	}{
		{"120", 120},
		{"", 80},
		{"bad", 80},
		{"-1", 80},
		{"999999", 80},
	} {
		t.Setenv("COLUMNS", tc.env)
		if width := TerminalWidth(&bytes.Buffer{}); width != tc.want {
			t.Fatalf("COLUMNS=%q width=%d", tc.env, width)
		}
	}
}

func TestEmptyFilesHaveNoHeader(t *testing.T) {
	if got := Files([]*strata.File{nil}, Options{}); got != "" {
		t.Fatalf("got %q", got)
	}
}

func TestRemoteAvailabilityIndicators(t *testing.T) {
	for _, tc := range []struct {
		status strata.ObjectAvailability
		label  string
	}{
		{"", "—"},
		{strata.ObjectUnknown, "—"},
		{strata.ObjectAvailable, "ok"},
		{strata.ObjectMissing, "missing"},
		{strata.ObjectExpired, "expired"},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			file := &strata.File{SourceName: "logs", Name: "1.txt", Object: strata.ArchivedObject{Availability: tc.status}}
			got := ansi.Strip(Files([]*strata.File{file}, Options{Width: 120}))
			if !strings.Contains(got, tc.label) {
				t.Fatalf("missing label %q: %s", tc.label, got)
			}
			if strings.Contains(got, "尚未检查") {
				t.Fatalf("unexpected hint: %s", got)
			}
			if file.Object.Availability != tc.status {
				t.Fatal("rendering changed stored availability")
			}
		})
	}
}
