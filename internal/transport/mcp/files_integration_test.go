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
