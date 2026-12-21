package mcp

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type testHotStore struct{ *fs.HotFiles }

func (s testHotStore) Open(ctx context.Context, source, name string) (query.HotFile, error) {
	return s.HotFiles.Open(ctx, source, name)
}

func TestFileToolsWithRealOnlineLogs(t *testing.T) {
	dir := t.TempDir()
	for i := range 12 {
		name := fmt.Sprintf("file-%02d-%s.log", i, strings.Repeat("n", 80))
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	const name = "service.log"
	if err := os.WriteFile(filepath.Join(dir, name), []byte(strings.Repeat(strings.Repeat("x", 180)+"\n", 8)+"needle\n"), 0600); err != nil {
		t.Fatal(err)
	}
	store := fs.NewHotFiles([]strata.SourceConfig{{Name: "api", Path: dir}}, 0)
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewLocalNodes(query.NewLocal("m1", testHotStore{store})),
	})
	session := connect(t, New(router, Options{OnlineOnly: true, MaxResultBytes: 1100}))
	args := map[string]any{"source": "api", "scope": "local", "filename_contains": "file-"}
	seen := make(map[string]bool)
	for page := 0; ; page++ {
		if page >= 12 {
			t.Fatal("listing cursor did not finish")
		}
		var result listFilesResult
		wire := paginationFields(t, call(t, session, "list_files", args, &result).StructuredContent)
		if value, ok := wire["cursor"]; !ok || (value == nil) != (result.Cursor == nil) {
			t.Fatalf("unexpected listing cursor: %v", wire)
		}
		if result.Coverage != coverageComplete {
			t.Fatalf("gap-free page coverage = %q", result.Coverage)
		}
		if len(result.Files) == 0 {
			t.Fatalf("empty listing: %+v", result)
		}
		for _, file := range result.Files {
			if file.Size != 0 || seen[file.Name] {
				t.Fatalf("unexpected file: %+v", file)
			}
			seen[file.Name] = true
		}
		if result.Cursor == nil {
			if result.Coverage != coverageComplete || len(seen) != 12 {
				t.Fatalf("incomplete listing: %d, %+v", len(seen), result)
			}
			break
		}
		args["cursor"] = *result.Cursor
	}
	read := map[string]any{"source": "api", "name": name, "location": "local", "count": 9}
	var first readFileResult
	wire := paginationFields(t, call(t, session, "read_file", read, &first).StructuredContent)
	if _, ok := wire["cursor"]; ok || wire["next_from"] == nil {
		t.Fatalf("unexpected read continuation: %v", wire)
	}
	if len(first.Lines) == 0 || first.NextFrom != int64(len(first.Lines)+1) {
		t.Fatalf("missing read continuation: %+v", first)
	}
	read["from"] = first.NextFrom
	var second readFileResult
	call(t, session, "read_file", read, &second)
	if len(second.Lines) == 0 || second.Lines[0].Number != first.NextFrom {
		t.Fatalf("wrong read continuation: %+v", second)
	}
	var search SearchContentResult
	wire = paginationFields(t, call(t, session, "search_content", map[string]any{"source": "api", "text": "needle", "name": name}, &search).StructuredContent)
	if value, ok := wire["cursor"]; !ok || value != nil || search.Coverage != coverageComplete {
		t.Fatalf("unexpected final search page: %v", wire)
	}
	if len(search.Files) != 1 || len(search.Files[0].Matches) != 1 || search.Files[0].Name != name || search.Files[0].Matches[0].Line == 0 {
		t.Fatalf("unexpected search: %+v", search)
	}
}

func paginationFields(t *testing.T, content any) map[string]any {
	t.Helper()
	data, err := json.Marshal(content)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, legacy := range []string{"has_more", "next_cursor"} {
		if _, ok := fields[legacy]; ok {
			t.Fatalf("legacy pagination field %q in %s", legacy, data)
		}
	}
	return fields
}

func TestReadFileTailRespectsMaxResultBytes(t *testing.T) {
	dir := t.TempDir()
	var lines []string
	for i := range 10 {
		lines = append(lines, fmt.Sprintf("line-%02d-%s", i, strings.Repeat("a", 160)))
	}
	lines = append(lines, "line-last")
	if err := os.WriteFile(filepath.Join(dir, "tail.log"), []byte(strings.Join(lines, "\n")+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	longLast := "last-" + strings.Repeat("z", 1200)
	if err := os.WriteFile(filepath.Join(dir, "long-tail.log"), []byte("first-line\n"+longLast+"\n"), 0600); err != nil {
		t.Fatal(err)
	}

	store := fs.NewHotFiles([]strata.SourceConfig{{Name: "api", Path: dir}}, 0)
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewLocalNodes(query.NewLocal("m1", testHotStore{store})),
	})
	session := connect(t, New(router, Options{OnlineOnly: true, MaxResultBytes: 1100}))

	var tailed readFileResult
	rawTailed := call(t, session, "read_file", map[string]any{
		"source": "api", "name": "tail.log", "location": "local", "tail": 10,
	}, &tailed).StructuredContent
	wire := paginationFields(t, rawTailed)
	if _, ok := wire["next_from"]; ok || tailed.NextFrom != 0 {
		t.Fatalf("unexpected next_from on tail: %v, %+v", wire, tailed)
	}
	if wireJSON, err := json.Marshal(rawTailed); err != nil || strings.Contains(string(wireJSON), `"line"`) {
		t.Fatalf("expected tail wire JSON to omit line numbers, got %s (err=%v)", wireJSON, err)
	}
	if len(tailed.Lines) == 0 || len(tailed.Lines) >= 10 {
		t.Fatalf("expected trimmed tail lines, got %d", len(tailed.Lines))
	}
	if got := tailed.Lines[len(tailed.Lines)-1].Text; got != "line-last" {
		t.Fatalf("expected last line to be preserved, got %q", got)
	}
	wantFirst := lines[len(lines)-len(tailed.Lines)]
	if got := tailed.Lines[0].Text; got != wantFirst {
		t.Fatalf("expected trailing window starting at %q, got %q", wantFirst, got)
	}

	var longTailed readFileResult
	call(t, session, "read_file", map[string]any{
		"source": "api", "name": "long-tail.log", "location": "local", "tail": 2,
	}, &longTailed)
	if len(longTailed.Lines) != 1 || !longTailed.Lines[0].Truncated {
		t.Fatalf("expected 1 truncated line, got %+v", longTailed.Lines)
	}
	if !strings.HasPrefix(longTailed.Lines[0].Text, "last-") {
		t.Fatalf("expected last line to be truncated and returned, got %q", longTailed.Lines[0].Text)
	}
}

func TestFitReadResultTailOmitsLineNumbersEvenWhenPresent(t *testing.T) {
	tool := &tools{opts: Options{MaxResultBytes: defaultMaxResultBytes}}
	sample := readFileResult{
		ReadResult: strata.ReadResult{
			File: strata.FileInfo{Source: "api", Name: "arch.log", Location: strata.LocationArchived, ID: 9},
			Lines: []strata.TextLine{
				{Number: 99, Text: "older"},
				{Number: 100, Text: "newest"},
			},
		},
	}

	tailed, err := tool.fitReadResult(sample, readFileArgs{Tail: 2})
	if err != nil {
		t.Fatal(err)
	}
	tailJSON, err := json.Marshal(tailed)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(tailJSON), `"line"`) {
		t.Fatalf("expected tail JSON to omit line numbers, got %s", tailJSON)
	}

	ranged, err := tool.fitReadResult(sample, readFileArgs{From: 99, Count: 2})
	if err != nil {
		t.Fatal(err)
	}
	rangeJSON, err := json.Marshal(ranged)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rangeJSON), `"line":99`) || !strings.Contains(string(rangeJSON), `"line":100`) {
		t.Fatalf("expected ranged JSON to include line numbers, got %s", rangeJSON)
	}
}
