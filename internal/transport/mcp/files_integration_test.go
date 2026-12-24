package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type testHotStore struct{ *fs.HotFiles }

func (s testHotStore) Open(ctx context.Context, source, name string) (query.HotFile, error) {
	return s.HotFiles.Open(ctx, source, name)
}

func (s testHotStore) OpenLeased(ctx context.Context, source, name, identity string) (query.HotFile, error) {
	return s.HotFiles.OpenLeased(ctx, source, name, identity)
}

type countingFileReader struct {
	*query.Router
	fileCalls atomic.Int64
}

func (r *countingFileReader) Files(ctx context.Context, req query.FilesRequest) (query.FilesResult, error) {
	r.fileCalls.Add(1)
	return r.Router.Files(ctx, req)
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
	reader := &countingFileReader{Router: router}
	session := connect(t, New(reader, Options{OnlineOnly: true, MaxResultBytes: 1100}))
	args := map[string]any{"source": "api", "scope": "local", "filename_contains": "file-"}
	seen := make(map[string]bool)
	for page := 0; ; page++ {
		if page >= 12 {
			t.Fatal("listing cursor did not finish")
		}
		var result listFilesResult
		wire := paginationFields(t, call(t, session, "list_files", args, &result).StructuredContent)
		if count := reader.fileCalls.Load(); count != int64(page+1) {
			t.Fatalf("page %d: %d logical file queries", page+1, count)
		}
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
		File: ListedFile{Source: "api", Name: "arch.log", Location: strata.LocationArchived, ArchiveID: 9},
		Lines: []strata.TextLine{
			{Number: 99, Text: "older"},
			{Number: 100, Text: "newest"},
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

func TestFilesOnlyAcrossChunksAndResponsePages(t *testing.T) {
	dir := t.TempDir()
	expected := make(map[string]bool)
	for i := range 10 {
		name := fmt.Sprintf("service-%02d-%s.log", i, strings.Repeat("n", 100))
		expected[name] = true
		if err := os.WriteFile(filepath.Join(dir, name), []byte("needle\nmiss\nneedle\nmiss\nneedle\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	store := fs.NewHotFiles([]strata.SourceConfig{{Name: "api", Path: dir}}, 0)
	t.Cleanup(func() { _ = store.Close() })
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline, ScanChunkBytes: 8, SearchConcurrency: 4}, query.Deps{
		Nodes: query.NewLocalNodes(query.NewLocal("m1", testHotStore{store})),
	})
	const budget = 1100
	session := connect(t, New(router, Options{OnlineOnly: true, MaxResultBytes: budget}))
	args := map[string]any{"source": "api", "text": "needle", "output_mode": "files_only", "max_matches": 50}
	for page := 1; ; page++ {
		if page > 10 {
			t.Fatal("response cursor did not advance")
		}
		var result SearchContentResult
		if response := call(t, session, "search_content", args, &result); response.IsError {
			t.Fatalf("page %d: %s", page, errorText(response))
		}
		encoded, err := json.Marshal(result)
		if err != nil || len(encoded) > budget || len(result.Files) == 0 || result.Coverage != coverageComplete {
			t.Fatalf("page %d: size=%d result=%+v err=%v", page, len(encoded), result, err)
		}
		for _, file := range result.Files {
			if !expected[file.Name] || file.MatchCount != 3 || file.FirstLine != 1 || file.LastLine != 5 || len(file.Matches) != 0 {
				t.Fatalf("unexpected summary: %+v", file)
			}
			delete(expected, file.Name)
		}
		if result.Cursor == nil {
			if len(expected) != 0 || page == 1 {
				t.Fatalf("expected response pagination with no missing files, page=%d missing=%v", page, expected)
			}
			break
		}
		args["cursor"] = *result.Cursor
	}
}

func BenchmarkMCPOnlineSearch(b *testing.B) {
	dir := b.TempDir()
	const files = 96
	for i := range files {
		body := strings.Repeat("INFO request processed\n", 100) + "rare marker\n"
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("service-%03d.log", i)), []byte(body), 0600); err != nil {
			b.Fatal(err)
		}
	}
	store := fs.NewHotFiles([]strata.SourceConfig{{Name: "api", Path: dir}}, 0)
	b.Cleanup(func() { _ = store.Close() })
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline, SearchConcurrency: 4}, query.Deps{
		Nodes: query.NewLocalNodes(query.NewLocal("m1", testHotStore{store})),
	})
	for _, term := range []string{"rare marker", "INFO"} {
		b.Run(term, func(b *testing.B) {
			session := connect(b, New(router, Options{OnlineOnly: true}))
			var durations []time.Duration
			var calls, size int64
			for b.Loop() {
				start := time.Now()
				args := map[string]any{"source": "api", "text": term, "output_mode": "files_only", "max_matches": 1000}
				for {
					var page SearchContentResult
					result := call(b, session, "search_content", args, &page)
					if result.IsError || page.Coverage != coverageComplete {
						b.Fatal("incomplete search", result)
					}
					data, err := json.Marshal(result.StructuredContent)
					if err != nil {
						b.Fatal(err)
					}
					calls++
					size += int64(len(data))
					if page.Cursor == nil {
						break
					}
					args["cursor"] = *page.Cursor
				}
				durations = append(durations, time.Since(start))
			}
			slices.Sort(durations)
			p95 := durations[(len(durations)*95+99)/100-1]
			b.ReportMetric(float64(p95.Nanoseconds()), "p95-ns/op")
			b.ReportMetric(float64(calls)/float64(b.N), "tool-calls/op")
			b.ReportMetric(float64(size)/float64(b.N), "response-B/op")
		})
	}
}

func TestLiveSearchContinuesAfterRotation(t *testing.T) {
	for _, mode := range []string{"content", "files_only"} {
		for _, leased := range []bool{true, false} {
			for _, replacement := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/leased=%t/replacement=%t", mode, leased, replacement), func(t *testing.T) {
					dir := t.TempDir()
					original := filepath.Join(dir, "a.log")
					for _, name := range []string{original, filepath.Join(dir, "b.log")} {
						if err := os.WriteFile(name, []byte("needle first\nneedle second\n"), 0600); err != nil {
							t.Fatal(err)
						}
					}
					store := fs.NewHotFiles([]strata.SourceConfig{{Name: "api", Path: dir}}, 0)
					t.Cleanup(func() { _ = store.Close() })
					router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
						Nodes: query.NewLocalNodes(query.NewLocal("m1", testHotStore{store})),
					})
					session := connect(t, New(router, Options{OnlineOnly: true}))
					args := map[string]any{"source": "api", "text": "needle", "output_mode": mode, "max_matches": 1}
					var first SearchContentResult
					if response := call(t, session, "search_content", args, &first); response.IsError ||
						first.Cursor == nil || first.Coverage != coverageComplete || len(first.Files) != 1 || first.Files[0].Name != "a.log" {
						t.Fatalf("first page: %+v, %s", first, errorText(response))
					}
					if err := os.Rename(original, filepath.Join(t.TempDir(), "rotated.log")); err != nil {
						t.Fatal(err)
					}
					if replacement {
						if err := os.WriteFile(original, []byte("needle replacement\nneedle replacement again\n"), 0600); err != nil {
							t.Fatal(err)
						}
					}
					if !leased {
						// Simulate lease loss/expiry across pages (e.g. agent restart).
						_ = store.Close()
					}
					args["cursor"] = *first.Cursor
					var second SearchContentResult
					response := call(t, session, "search_content", args, &second)
					if response.IsError || second.Cursor == nil {
						t.Fatalf("page after rotation: %+v, %s", second, errorText(response))
					}
					if leased {
						if second.Coverage != coverageComplete || len(second.Issues) != 0 ||
							len(second.Files) != 1 || second.Files[0].Name != "a.log" {
							t.Fatalf("leased page after rotation: %+v", second)
						}
						args["cursor"] = *second.Cursor
						var third SearchContentResult
						if response := call(t, session, "search_content", args, &third); response.IsError ||
							third.Coverage != coverageComplete || len(third.Issues) != 0 ||
							len(third.Files) != 1 || third.Files[0].Name != "b.log" {
							t.Fatalf("leased last page: %+v, %s", third, errorText(response))
						}
						return
					}
					if second.Coverage != coveragePartial || len(second.Issues) != 1 ||
						second.Issues[0].File != "a.log" || len(second.Files) != 1 || second.Files[0].Name != "b.log" {
						t.Fatalf("unleased page after rotation: %+v", second)
					}
					args["cursor"] = *second.Cursor
					var third SearchContentResult
					if response := call(t, session, "search_content", args, &third); response.IsError ||
						third.Coverage != coveragePartial || len(third.Issues) != 1 || third.Issues[0].Code != "previous_page_incomplete" ||
						len(third.Files) != 1 || third.Files[0].Name != "b.log" {
						t.Fatalf("unleased last page: %+v, %s", third, errorText(response))
					}
				})
			}
		}
	}
}

func TestLiveSearchLegacyCursorWithoutIdentityReportsPartial(t *testing.T) {
	dir := t.TempDir()
	original := filepath.Join(dir, "a.log")
	for _, name := range []string{original, filepath.Join(dir, "b.log")} {
		if err := os.WriteFile(name, []byte("needle first\nneedle second\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	store := fs.NewHotFiles([]strata.SourceConfig{{Name: "api", Path: dir}}, 0)
	t.Cleanup(func() { _ = store.Close() })
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{
		Nodes: query.NewLocalNodes(query.NewLocal("m1", testHotStore{store})),
	})
	session := connect(t, New(router, Options{OnlineOnly: true}))
	args := map[string]any{"source": "api", "text": "needle", "max_matches": 1}
	var first SearchContentResult
	if response := call(t, session, "search_content", args, &first); response.IsError || first.Cursor == nil {
		t.Fatalf("first page: %+v, %s", first, errorText(response))
	}

	token, err := decodeToolCursor(*first.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	data, err := base64.RawURLEncoding.DecodeString(token.Position)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]jsontext.Value
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	delete(fields, "fi")
	data, err = json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	token.Position = base64.RawURLEncoding.EncodeToString(data)
	args["cursor"] = token.encode()

	if err := os.Rename(original, filepath.Join(t.TempDir(), "rotated.log")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(original, []byte("needle replacement\nneedle replacement again\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var second SearchContentResult
	if response := call(t, session, "search_content", args, &second); response.IsError ||
		second.Coverage != coveragePartial || len(second.Issues) != 1 || second.Issues[0].File != "a.log" ||
		!strings.Contains(second.Issues[0].Message, "without its identity") ||
		len(second.Files) != 1 || second.Files[0].Name != "b.log" {
		t.Fatalf("legacy continuation: %+v, %s", second, errorText(response))
	}
}
