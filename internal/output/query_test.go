package output

import (
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/x/ansi"
	"github.com/kochabx/strata/internal/strata"
)

func TestMatchesHighlightAndPreserveOverlappingHits(t *testing.T) {
	hits := []strata.Match{
		{Line: 104, Text: "ERROR timeout", Before: []strata.TextLine{{Number: 103, Text: "start"}}, After: []strata.TextLine{{Number: 105, Text: "retry timeout"}}},
		{Line: 105, Text: "retry timeout\t\x1b[2J"},
		{Line: 218, Text: "ERROR timed out"},
	}
	for _, match := range []Highlighter{NewHighlighter("timeout", ""), NewHighlighter("", "time(?:out|d out)")} {
		rendered := Matches(strata.FileInfo{Source: "logs", Name: "app/error.log", Location: strata.LocationArchived, ID: 42}, hits, match)
		plain := ansi.Strip(rendered)
		wantPlain := "logs/app/error.log · #42 · 3 处命中\nstart\nERROR timeout\nretry timeout⇥\ufffd[2J\n\nERROR timed out\n"
		if plain != wantPlain {
			t.Fatalf("plain = %q, want %q", plain, wantPlain)
		}
		if strings.Count(rendered, hitStyle.Render("timeout")) != 2 || strings.Contains(rendered, "\x1b[2J") ||
			!strings.Contains(rendered, formatPath("logs/app/error.log")) || !strings.Contains(rendered, Muted("start")) ||
			strings.ContainsAny(plain, "╭╮╰╯│┃─┄┼") {
			t.Fatalf("unexpected highlighting %q", rendered)
		}
	}
}

func TestNodesAlignCJKAndShowStaticDiscovery(t *testing.T) {
	now := time.Now()
	raw := Nodes([]strata.NodeLease{
		{MachineID: "node-01", AdvertiseURL: "host:9090", Version: "v1", Sources: []string{"应用"}},
		{MachineID: "节点二", AdvertiseURL: "other:9090", Version: "v2", LeaseUntil: now.Add(10 * time.Second), Sources: []string{"logs"}},
	}, now, Options{Width: 110})
	lines := strings.Split(strings.TrimSpace(ansi.Strip(raw)), "\n")
	if len(lines) != 3 {
		t.Fatalf("layout=%q", raw)
	}
	offsets := []int{}
	for i, cell := range []string{"地址", "host:9090", "other:9090"} {
		offsets = append(offsets, DisplayWidth(lines[i][:strings.Index(lines[i], cell)]))
	}
	if offsets[0] != offsets[1] || offsets[1] != offsets[2] ||
		!strings.Contains(lines[1], "static") || !strings.Contains(lines[2], "10s") ||
		strings.ContainsAny(ansi.Strip(raw), "╭╮╰╯│┃─┄┼") {
		t.Fatalf("layout=%q offsets=%v", raw, offsets)
	}
}
