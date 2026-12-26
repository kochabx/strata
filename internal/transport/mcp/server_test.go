package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/prometheus/client_golang/prometheus"
)

type fakeReader struct {
	search query.SearchRequest
}

func (f *fakeReader) Files(_ context.Context, req query.FilesRequest) (query.FilesResult, error) {
	return query.FilesResult{Files: []strata.FileInfo{{Source: req.Filter.SourceName, Name: req.Filter.Contains, Location: strata.LocationLive}}}, nil
}

func (f *fakeReader) Read(_ context.Context, req query.ReadRequest) (strata.ReadResult, error) {
	return strata.ReadResult{File: strata.FileInfo{Source: req.Source, Name: req.Name, ID: req.ArchiveID}}, nil
}

func (f *fakeReader) Aggregate(_ context.Context, req query.AggregateRequest) (query.AggregateResult, error) {
	return query.AggregateResult{
		Window:       query.SearchWindow{Start: req.Filter.TimeRange.Start, End: req.Filter.TimeRange.End},
		Keys:         req.Spec.GroupBy,
		Buckets:      []strata.AggregateBucket{{Key: map[string]string{"errno": "500"}, Count: 3, Files: 1, Share: 1}},
		TotalMatched: 3,
		Stats:        strata.QueryStats{ScannedFiles: 1, MatchedFiles: 1, ReturnedMatches: 3, StopReason: string(query.PageStopComplete)},
	}, nil
}

func (f *fakeReader) Search(_ context.Context, req query.SearchRequest) (query.SearchResult, error) {
	f.search = req
	if _, err := (strataMatcher{req}).check(); err != nil {
		return query.SearchResult{}, err
	}
	hits := make([]strata.Match, 3)
	for i := range hits {
		hits[i] = strata.Match{Line: int64(3 + i), Text: strings.Repeat("x", 100), Before: []strata.TextLine{{Number: int64(2 + i), Text: "ctx"}}}
	}
	return query.SearchResult{
		Window: query.SearchWindow{Start: req.Filter.TimeRange.Start, End: req.Filter.TimeRange.End},
		Files: []query.SearchedFile{{
			Location: strata.LocationArchived, ID: 7, Source: req.Filter.SourceName,
			Matches: hits, Resume: fileResume,
		}},
		NextCursor: "next",
		Warnings:   []strata.NodeWarning{{MachineID: "m2", Error: "timeout"}},
	}, nil
}

// fileResume is a router cursor that restarts archive 7.
var fileResume = base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"p":"archived","f":"7"}`))

// routerCursor unwraps the router cursor from a tool cursor.
func routerCursor(t *testing.T, cursor *string) string {
	t.Helper()
	if cursor == nil {
		t.Fatal("no cursor")
	}
	token, err := decodeToolCursor(*cursor)
	if err != nil {
		t.Fatal(err)
	}
	return token.Position
}

type strataMatcher struct{ req query.SearchRequest }

func (m strataMatcher) check() (bool, error) {
	if m.req.Text == "" && m.req.Regex == "" {
		return false, strata.ErrInvalidInput
	}
	return true, nil
}

func (f *fakeReader) ListNodes(context.Context) ([]strata.NodeLease, error) {
	return []strata.NodeLease{{MachineID: "m1", Sources: []string{"api", "secret"}}, {MachineID: "m2", Sources: []string{"secret"}}}, nil
}

func connect(t testing.TB, server *mcpsdk.Server) *mcpsdk.ClientSession {
	t.Helper()
	serverTransport, clientTransport := mcpsdk.NewInMemoryTransports()
	if _, err := server.Connect(t.Context(), serverTransport, nil); err != nil {
		t.Fatal(err)
	}
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test"}, nil)
	session, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

func call(
	t testing.TB,
	session *mcpsdk.ClientSession,
	name string,
	args map[string]any,
	out any,
) *mcpsdk.CallToolResult {
	t.Helper()
	result, err := session.CallTool(t.Context(), &mcpsdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	if out != nil && !result.IsError {
		data, _ := json.Marshal(result.StructuredContent)
		if err := json.Unmarshal(data, out); err != nil {
			t.Fatal(err)
		}
	}
	return result
}

func errorText(result *mcpsdk.CallToolResult) string {
	if !result.IsError || len(result.Content) == 0 {
		return ""
	}
	return result.Content[0].(*mcpsdk.TextContent).Text
}

func TestToolSetIsReadOnlyByDefault(t *testing.T) {
	session := connect(t, New(&fakeReader{}, Options{}))
	tools, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range tools.Tools {
		names = append(names, tool.Name)
		if !tool.Annotations.ReadOnlyHint {
			t.Errorf("%s is not read-only", tool.Name)
		}
	}
	// Status and thaw are CLI operations, never agent tools.
	if got := strings.Join(names, ","); got != "aggregate_content,inspect_schema,list_files,list_sources,read_file,search_content" {
		t.Fatalf("tools=%s", got)
	}
}

func TestSearchContentSupersedesSearchArchived(t *testing.T) {
	reader := &fakeReader{}
	session := connect(t, New(reader, Options{}))
	var result SearchContentResult
	call(t, session, "search_content", map[string]any{
		"text": "ERROR", "scope": "archived", "source": "api", "machine_id": "m1", "filename_contains": "app",
		"since": "2026-12-03T20:00:00+08:00", "before_lines": 2, "after_lines": 3, "max_matches": 4,
	}, &result)
	req := reader.search
	if req.Scope != strata.ScopeArchived || req.Filter.SourceName != "api" || req.Filter.MachineID != "m1" || req.Filter.Contains != "app" ||
		req.Filter.TimeRange.Start != 1796299200 || req.Before != 2 || req.After != 3 || req.MaxMatches != 4 || req.Cursor != "" {
		t.Fatalf("request=%+v", req)
	}
	if result.Window.Since != "2026-12-03T12:00:00Z" || result.Window.Until != "" {
		t.Fatalf("window=%+v", result.Window)
	}
	if result.Cursor == nil || result.Coverage != "partial" || len(result.Issues) != 1 || result.Files[0].ArchiveID != 7 || len(result.Files[0].Matches[0].Before) != 1 {
		t.Fatalf("result=%+v", result)
	}
	if text := errorText(call(t, session, "search_content", map[string]any{"source": "api", "scope": "nowhere", "text": "x", "since": "1h"}, nil)); !strings.Contains(text, "scope") {
		t.Fatalf("bad scope accepted: %q", text)
	}
}

// Filters follow the CLI flags; the time window is since/until, as a
// lookback or a time.
func TestFilterArgsMatchCLI(t *testing.T) {
	reader := &fakeReader{}
	session := connect(t, New(reader, Options{}))
	var result SearchContentResult
	call(t, session, "search_content", map[string]any{
		"text": "x", "source": "api", "filename_pattern": "app-1", "fingerprint": "fp", "since": "7d", "until": "1h",
	}, &result)
	req := reader.search
	week := time.Now().Add(-7 * 24 * time.Hour).Unix()
	if req.Filter.Pattern != "app-1" || req.Filter.Fingerprint != "fp" ||
		req.Filter.TimeRange.Start < week-5 || req.Filter.TimeRange.Start > week ||
		req.Filter.TimeRange.End-req.Filter.TimeRange.Start != 6*24*3600+23*3600 {
		t.Fatalf("request=%+v", req)
	}
	if result.Window.Since == "" || result.Window.Until == "" {
		t.Fatalf("window=%+v", result.Window)
	}
	for name, args := range map[string]map[string]any{
		"no since":         {"text": "x", "source": "api"},
		"empty since":      {"text": "x", "source": "api", "since": " "},
		"bare number":      {"text": "x", "source": "api", "since": "1764763200"},
		"bad since":        {"text": "x", "source": "api", "since": "soon"},
		"until before":     {"text": "x", "source": "api", "since": "1h", "until": "2h"},
		"long pattern":     {"text": "x", "source": "api", "since": "1h", "filename_pattern": strings.Repeat("a", strata.MaxPatternBytes+1)},
		"removed argument": {"text": "x", "source": "api", "since": "1h", "start_unix": 5},
	} {
		if text := errorText(call(t, session, "search_content", args, nil)); text == "" {
			t.Errorf("%s accepted", name)
		}
	}
	if text := errorText(call(t, session, "search_content", map[string]any{"text": "x", "source": "api", "since": "12"}, nil)); !strings.Contains(text, "needs a unit") {
		t.Errorf("bare number error: %q", text)
	}
}

// since is required in the tool schema, so clients send it on the first call.
func TestSearchSchemaRequiresSince(t *testing.T) {
	session := connect(t, New(&fakeReader{}, Options{}))
	tools, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range tools.Tools {
		if tool.Name != "search_content" {
			continue
		}
		data, _ := json.Marshal(tool.InputSchema)
		var schema struct {
			Required   []string       `json:"required"`
			Properties map[string]any `json:"properties"`
		}
		if err := json.Unmarshal(data, &schema); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(schema.Required, []string{"since"}) {
			t.Fatalf("required=%v", schema.Required)
		}
		for _, gone := range []string{"range", "start_unix", "end_unix", "file_limit"} {
			if _, ok := schema.Properties[gone]; ok {
				t.Errorf("schema still has %s", gone)
			}
		}
		return
	}
	t.Fatal("search_content not listed")
}

// A page cut by the output budget resumes after the last returned match by
// rescanning its file; no page state is kept on the server.
func TestOutputBudgetResumesAfterLastReturnedMatch(t *testing.T) {
	reader := &fakeReader{}
	session := connect(t, New(reader, Options{MaxResultBytes: 600}))
	var page SearchContentResult
	if result := call(t, session, "search_content", map[string]any{"text": "x", "source": "api", "since": "1h"}, &page); result.IsError {
		t.Fatal(errorText(result))
	}
	if len(page.Files) != 1 || len(page.Files[0].Matches) != 1 || len(page.Files[0].Matches[0].Before) != 1 || page.Cursor == nil || page.Coverage != "partial" {
		t.Fatalf("page: %+v", page)
	}
	want, err := query.ResumeAfter(fileResume, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got := routerCursor(t, page.Cursor); got != want {
		t.Fatalf("cursor=%q want %q", got, want)
	}
	call(t, session, "search_content", map[string]any{"text": "x", "source": "api", "since": "1h", "cursor": *page.Cursor}, &page)
	if reader.search.Cursor != want {
		t.Fatalf("router cursor=%q", reader.search.Cursor)
	}
}

func TestAllowedSourcesApplyToSearch(t *testing.T) {
	session := connect(t, New(&fakeReader{}, Options{Principal: &strata.Principal{AllowedSources: []string{"api"}}}))
	if text := errorText(call(t, session, "search_content", map[string]any{"source": "secret", "text": "x", "since": "1h"}, nil)); !strings.Contains(text, "not allowed") {
		t.Fatalf("search_content: %q", text)
	}
	resource, err := session.ReadResource(t.Context(), &mcpsdk.ReadResourceParams{URI: "strata://sources"})
	if err != nil {
		t.Fatal(err)
	}
	var overview SourcesOverview
	if err := json.Unmarshal([]byte(resource.Contents[0].Text), &overview); err != nil {
		t.Fatal(err)
	}
	if strings.Join(overview.Sources, ",") != "api" || len(overview.Nodes) != 1 || strings.Join(overview.Nodes[0].Sources, ",") != "api" {
		t.Fatalf("overview=%+v", overview)
	}
}

func TestInvestigatePrompt(t *testing.T) {
	session := connect(t, New(&fakeReader{}, Options{}))
	prompt, err := session.GetPrompt(t.Context(), &mcpsdk.GetPromptParams{Name: "investigate-logs", Arguments: map[string]string{"symptom": "HTTP 502", "source": "api"}})
	if err != nil {
		t.Fatal(err)
	}
	text := prompt.Messages[0].Content.(*mcpsdk.TextContent).Text
	for _, want := range []string{"HTTP 502", `source "api"`, "search_content"} {
		if !strings.Contains(text, want) {
			t.Errorf("prompt lacks %q", want)
		}
	}
}

func TestHTTPHandlerUsesCallerPrincipal(t *testing.T) {
	handler := HTTPHandler(New(&fakeReader{}, Options{}))
	const body = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"}},"name":"search_content","arguments":{"source":"secret","text":"x","since":"1h"}}}`
	post := func(ctx context.Context) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Authorization", "Bearer checked-upstream")
		req.Header.Set("MCP-Protocol-Version", "2026-07-28")
		req.Header.Set("Mcp-Method", "tools/call")
		req.Header.Set("Mcp-Name", "search_content")
		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)
		return resp
	}
	if resp := post(t.Context()); resp.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated request status=%d", resp.Code)
	}
	ctx := strata.WithPrincipal(t.Context(), &strata.Principal{AllowedSources: []string{"api"}})
	resp := post(ctx)
	if resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "not allowed") {
		t.Fatalf("status=%d body=%s", resp.Code, resp.Body)
	}
}

func TestHTTPNegotiatesMCPVersions(t *testing.T) {
	handler := HTTPHandler(New(&fakeReader{}, Options{}))
	ctx := strata.WithPrincipal(t.Context(), &strata.Principal{Name: "test"})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/mcp", strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`,
	))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", "Bearer checked-upstream")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), `"protocolVersion":"2025-11-25"`) {
		t.Fatalf("status=%d body=%s", resp.Code, resp.Body)
	}
}

func TestDiscoverSendsInstructions(t *testing.T) {
	session := connect(t, New(&fakeReader{}, Options{}))
	result, err := session.Discover(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"list_files", "read_file", "search_content", "source permissions", "redact"} {
		if !strings.Contains(result.Instructions, want) {
			t.Fatalf("instructions missing %q:\n%s", want, result.Instructions)
		}
	}
}

func TestSearchCoverageAfterEarlierGap(t *testing.T) {
	tool := &tools{opts: Options{MaxResultBytes: defaultMaxResultBytes}}
	first, err := tool.renderSearchPage(query.SearchResult{
		NextCursor: "next",
		Warnings:   []strata.NodeWarning{{MachineID: "m2", Error: "timeout"}},
	}, false)
	if err != nil || first.Cursor == nil || first.Coverage != "partial" {
		t.Fatalf("first page: %+v", first)
	}
	priorGap := first.Coverage == "partial"
	last, err := tool.renderSearchPage(query.SearchResult{}, priorGap)
	if err != nil || last.Cursor != nil || last.Coverage != "partial" || len(last.Files) != 0 {
		t.Fatalf("last page: %+v", last)
	}
}

func TestSearchCursorCarriesRouterCursorAndGap(t *testing.T) {
	reader := &fakeReader{}
	session := connect(t, New(reader, Options{}))
	args := map[string]any{"regex": `code=11111`, "since": "6h"}
	var first SearchContentResult
	call(t, session, "search_content", args, &first)
	if reader.search.Before != 0 || reader.search.After != 0 || routerCursor(t, first.Cursor) != "next" {
		t.Fatalf("first page: %+v, request: %+v", first, reader.search)
	}
	if token, _ := decodeToolCursor(*first.Cursor); !token.Partial {
		t.Fatal("an unreachable node must mark later pages partial")
	}
	args["cursor"] = *first.Cursor
	call(t, session, "search_content", args, &SearchContentResult{})
	if reader.search.Cursor != "next" {
		t.Fatalf("router cursor: %q", reader.search.Cursor)
	}
	args["cursor"] = "not-a-cursor"
	if got := errorText(call(t, session, "search_content", args, nil)); !strings.Contains(got, "invalid cursor") {
		t.Fatalf("bad cursor: %q", got)
	}
}

// max_matches passes through; the router alone owns its default.
func TestMaxMatchesPassesThrough(t *testing.T) {
	reader := &fakeReader{}
	session := connect(t, New(reader, Options{}))
	call(t, session, "search_content", map[string]any{"text": "x", "source": "api", "since": "1h"}, nil)
	if reader.search.MaxMatches != 0 {
		t.Fatalf("default max_matches=%d", reader.search.MaxMatches)
	}
	call(t, session, "search_content", map[string]any{"text": "x", "source": "api", "since": "1h", "max_matches": 100}, nil)
	if reader.search.MaxMatches != 100 {
		t.Fatalf("max_matches=%d", reader.search.MaxMatches)
	}
	if text := errorText(call(t, session, "search_content", map[string]any{"text": "x", "source": "api", "since": "1h", "file_limit": 3}, nil)); text == "" {
		t.Fatal("file_limit argument accepted")
	}
}

func TestStatelessMCP20260728(t *testing.T) {
	handler := HTTPHandler(New(&fakeReader{}, Options{}))
	for _, tc := range []struct {
		method, name, params, want string
	}{
		{"server/discover", "", `{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"probe","version":"1"}}}`, `"supportedVersions":["2026-07-28"`},
		{"tools/list", "", `{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"probe","version":"1"}}}`, `"search_content"`},
		{"tools/call", "search_content", `{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"probe","version":"1"}},"name":"search_content","arguments":{"text":"x","since":"1h"}}`, `"structuredContent"`},
	} {
		body := `{"jsonrpc":"2.0","id":1,"method":"` + tc.method + `","params":` + tc.params + `}`
		ctx := strata.WithPrincipal(t.Context(), &strata.Principal{Name: "test"})
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer test-token")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("MCP-Protocol-Version", "2026-07-28")
		req.Header.Set("Mcp-Method", tc.method)
		if tc.name != "" {
			req.Header.Set("Mcp-Name", tc.name)
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != http.StatusOK || res.Header().Get("Mcp-Session-Id") != "" || !strings.Contains(res.Body.String(), tc.want) {
			t.Fatalf("%s: status=%d body=%s", tc.method, res.Code, res.Body)
		}
	}
}

func TestOnlineToolSearchWithoutTimeWindow(t *testing.T) {
	reader := &fakeReader{}
	session := connect(t, New(reader, Options{OnlineOnly: true}))
	result := call(t, session, "search_content", map[string]any{"text": "hello"}, nil)
	if result.IsError || reader.search.Filter.TimeRange.Start != 0 || reader.search.Text != "hello" {
		t.Fatalf("search=%+v error=%s", reader.search, errorText(result))
	}
}

func TestFileTools(t *testing.T) {
	session := connect(t, New(&fakeReader{}, Options{Principal: &strata.Principal{AllowedSources: []string{"api"}}}))
	var files query.FilesResult
	call(t, session, "list_files", map[string]any{"source": "api", "filename_contains": "empty.log"}, &files)
	if len(files.Files) != 1 || files.Files[0].Name != "empty.log" || files.Files[0].Size != 0 {
		t.Fatalf("files = %+v", files)
	}
	var read strata.ReadResult
	call(t, session, "read_file", map[string]any{"source": "api", "name": "empty.log", "tail": 10}, &read)
	if read.File.Name != "empty.log" || len(read.Lines) != 0 {
		t.Fatalf("read = %+v", read)
	}
	if text := errorText(call(t, session, "read_file", map[string]any{"archive_id": 7, "source": "secret"}, nil)); !strings.Contains(text, "not allowed") {
		t.Fatalf("read_file: %s", text)
	}
}

func TestSearchCoverageCompleteWithContinuation(t *testing.T) {
	tool := &tools{opts: Options{MaxResultBytes: defaultMaxResultBytes}}
	result, err := tool.renderSearchPage(query.SearchResult{NextCursor: "next"}, false)
	if err != nil || result.Coverage != coverageComplete || result.Cursor == nil {
		t.Fatalf("gap-free page with a continuation: %+v, %v", result, err)
	}
}

func TestRenderSearchPageZeroMatchesExceedingBudgetDoesNotPanic(t *testing.T) {
	tool := &tools{opts: Options{MaxResultBytes: 128}}
	_, err := tool.renderSearchPage(query.SearchResult{
		Warnings: []strata.NodeWarning{
			{MachineID: "m1", Error: strings.Repeat("warning-", 30)},
		},
	}, false)
	if !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
}

func TestRenderSearchPageDropsContextBeforeTruncatingText(t *testing.T) {
	tool := &tools{opts: Options{MaxResultBytes: 400}}
	for _, matchText := range []string{"short-match", ""} {
		result, err := tool.renderSearchPage(query.SearchResult{
			Files: []query.SearchedFile{{
				FileInfo: strata.FileInfo{
					Source:    "api",
					MachineID: "m1",
					Name:      "app.log",
					Location:  strata.LocationLive,
				},
				Matches: []strata.Match{{
					Line:   42,
					Text:   matchText,
					Before: []strata.TextLine{{Text: strings.Repeat("b", 300)}},
					After:  []strata.TextLine{{Text: strings.Repeat("a", 300)}},
				}},
			}},
		}, false)
		if err != nil {
			t.Fatalf("matchText=%q: unexpected error: %v", matchText, err)
		}
		if len(result.Files) != 1 || len(result.Files[0].Matches) != 1 {
			t.Fatalf("matchText=%q: unexpected files: %+v", matchText, result.Files)
		}
		m := result.Files[0].Matches[0]
		if m.Truncated || m.Text != matchText || len(m.Before) != 0 || len(m.After) != 0 {
			t.Fatalf("matchText=%q: got %+v", matchText, m)
		}
	}
}

func TestReadFileSchemaBoundsMatchMaxReadLines(t *testing.T) {
	session := connect(t, New(&fakeReader{}, Options{}))
	list, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var readTool *mcpsdk.Tool
	for _, tool := range list.Tools {
		if tool.Name == "read_file" {
			readTool = tool
			break
		}
	}
	if readTool == nil {
		t.Fatal("read_file tool not found")
	}
	raw, err := json.Marshal(readTool.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Properties map[string]struct {
			Description string  `json:"description"`
			Maximum     float64 `json:"maximum"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"count", "tail"} {
		prop := schema.Properties[field]
		if prop.Maximum != float64(query.MaxReadLines) {
			t.Fatalf("%s maximum = %v, want %d", field, prop.Maximum, query.MaxReadLines)
		}
		if strings.Contains(prop.Description, "10000") || !strings.Contains(prop.Description, "1000") {
			t.Fatalf("%s description = %q, want 1000 instead of 10000", field, prop.Description)
		}
	}
}

type captureReader struct {
	fakeReader
	filesReq query.FilesRequest
	readReq  query.ReadRequest
	readRes  strata.ReadResult
	searchFn func(query.SearchRequest) query.SearchResult
}

func (c *captureReader) Files(ctx context.Context, req query.FilesRequest) (query.FilesResult, error) {
	c.filesReq = req
	return c.fakeReader.Files(ctx, req)
}

func (c *captureReader) Read(_ context.Context, req query.ReadRequest) (strata.ReadResult, error) {
	c.readReq = req
	if c.readRes.File.Name != "" {
		return c.readRes, nil
	}
	return strata.ReadResult{File: strata.FileInfo{Source: req.Source, Name: req.Name, ID: req.ArchiveID}}, nil
}

func (c *captureReader) Search(ctx context.Context, req query.SearchRequest) (query.SearchResult, error) {
	c.search = req
	if c.searchFn != nil {
		return c.searchFn(req), nil
	}
	return c.fakeReader.Search(ctx, req)
}

func TestDefaultLimitsAndBudget(t *testing.T) {
	if defaultMaxResultBytes != 128<<10 {
		t.Fatalf("defaultMaxResultBytes=%d, want %d", defaultMaxResultBytes, 128<<10)
	}
	reader := &captureReader{}
	session := connect(t, New(reader, Options{}))
	call(t, session, "list_files", map[string]any{"source": "api"}, nil)
	if reader.filesReq.Limit != 200 {
		t.Fatalf("default list_files limit=%d, want 200", reader.filesReq.Limit)
	}
	call(t, session, "read_file", map[string]any{"source": "api", "name": "app.log"}, nil)
	if reader.readReq.Count != 201 { // 200 + 1 lookahead
		t.Fatalf("default read_file count=%d, want 201", reader.readReq.Count)
	}
}

func TestSearchFilesOnlyMode(t *testing.T) {
	resume1 := base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"p":"live","f":"m1:api:a.log"}`))
	resume2 := base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"p":"live","f":"m1:api:b.log"}`))
	reader := &captureReader{
		searchFn: func(req query.SearchRequest) query.SearchResult {
			if req.OnProgress != nil {
				req.OnProgress(2, 3)
			}
			return query.SearchResult{
				Files: []query.SearchedFile{
					{
						FileInfo: strata.FileInfo{Location: strata.LocationLive, MachineID: "m1", Source: "api", Name: "a.log"},
						Summary:  &strata.ScanSummary{Count: 2, FirstLine: 10, LastLine: 25},
						Resume:   resume1,
					},
					{
						FileInfo: strata.FileInfo{Location: strata.LocationLive, MachineID: "m1", Source: "api", Name: "a.log"},
						Summary:  &strata.ScanSummary{Count: 1, FirstLine: 40, LastLine: 40},
						Resume:   resume1,
					},
					{
						FileInfo: strata.FileInfo{Location: strata.LocationLive, MachineID: "m1", Source: "api", Name: "b.log"},
						Summary:  &strata.ScanSummary{Count: 1, FirstLine: 5, LastLine: 5},
						Resume:   resume2,
					},
				},
			}
		},
	}
	session := connect(t, New(reader, Options{MaxResultBytes: 128 << 10}))
	var result SearchContentResult
	raw := call(t, session, "search_content", map[string]any{
		"source": "api", "text": "err", "since": "1h",
		"output_mode": "files_only", "before_lines": 3, "after_lines": 3,
	}, &result).StructuredContent

	if !reader.search.SummaryOnly || reader.search.Before != 0 || reader.search.After != 0 || reader.search.MaxBytes != 0 {
		t.Fatalf("files_only must force before/after/maxBytes=0, got %+v", reader.search)
	}
	if len(result.Files) != 2 {
		t.Fatalf("expected 2 aggregated files, got %+v", result.Files)
	}
	if result.Files[0].MatchCount != 3 || result.Files[0].FirstLine != 10 || result.Files[0].LastLine != 40 {
		t.Fatalf("unexpected aggregated summary for a.log: %+v", result.Files[0])
	}
	wire, _ := json.Marshal(raw)
	if strings.Contains(string(wire), `"matches"`) || strings.Contains(string(wire), `"more_matches"`) {
		t.Fatalf("files_only output leaked matches/more_matches: %s", wire)
	}
}

func TestReadFileReturnsLeanMetadata(t *testing.T) {
	reader := &captureReader{
		readRes: strata.ReadResult{
			File: strata.FileInfo{
				Location:    strata.LocationArchived,
				MachineID:   "m1",
				Source:      "api",
				Name:        "app.log",
				ID:          42,
				Fingerprint: "fp-secret",
				ObjectKey:   "s3://bucket/internal/key",
				ObjectSize:  999,
			},
			Lines: []strata.TextLine{{Number: 1, Text: "hello"}},
		},
	}
	session := connect(t, New(reader, Options{}))
	var res readFileResult
	raw := call(t, session, "read_file", map[string]any{"archive_id": 42}, &res).StructuredContent
	if res.File.ArchiveID != 42 || res.File.Name != "app.log" {
		t.Fatalf("unexpected lean file: %+v", res.File)
	}
	wire, _ := json.Marshal(raw)
	for _, hidden := range []string{"object_key", "object_size", "fingerprint", "seekable", "storage_class"} {
		if strings.Contains(string(wire), hidden) {
			t.Fatalf("read_file leaked internal field %q in %s", hidden, wire)
		}
	}
}

func TestHTTPHandlerUsesSSEAndSendsProgress(t *testing.T) {
	reader := &captureReader{
		searchFn: func(req query.SearchRequest) query.SearchResult {
			if req.OnProgress != nil {
				for i := 1; i <= 5; i++ {
					req.OnProgress(i, i)
				}
			}
			return query.SearchResult{
				Files: []query.SearchedFile{{
					FileInfo: strata.FileInfo{Location: strata.LocationLive, MachineID: "m1", Source: "api", Name: "app.log"},
					Matches:  []strata.Match{{Line: 1, Text: "hit"}},
				}},
			}
		},
	}
	handler := HTTPHandler(New(reader, Options{}))
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"_meta":{"progressToken":"tok-1","io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"}},"name":"search_content","arguments":{"source":"api","text":"hit","since":"1h"}}}`
	ctx := strata.WithPrincipal(t.Context(), &strata.Principal{Name: "test"})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", "Bearer test-token")
	req.Header.Set("MCP-Protocol-Version", "2026-07-28")
	req.Header.Set("Mcp-Method", "tools/call")
	req.Header.Set("Mcp-Name", "search_content")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.Code, resp.Body)
	}
	if ct := resp.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("Content-Type=%q, want text/event-stream", ct)
	}
	out := resp.Body.String()
	if !strings.Contains(out, `"notifications/progress"`) || !strings.Contains(out, `"tok-1"`) {
		t.Fatalf("expected progress notification in SSE stream, got:\n%s", out)
	}
	if got := strings.Count(out, `"notifications/progress"`); got != 1 {
		t.Fatalf("expected throttled 1 progress notification within 500ms, got %d:\n%s", got, out)
	}
}

func TestToolMetricsUseBoundedLabels(t *testing.T) {
	metrics := NewMetrics()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(metrics.Collectors()...)
	session := connect(t, New(&captureReader{searchFn: func(query.SearchRequest) query.SearchResult { return query.SearchResult{} }}, Options{OnlineOnly: true, Metrics: metrics}))
	var result SearchContentResult
	call(t, session, "search_content", map[string]any{"source": "api", "text": "unique-text"}, &result)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string]bool{
		"strata_mcp_tool_duration_seconds": true, "strata_mcp_response_bytes": true, "strata_mcp_page_stops_total": true,
	}
	for _, family := range families {
		delete(expected, family.GetName())
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetValue() != "search_content" && label.GetValue() != "complete" {
					t.Fatalf("unexpected label %s=%s", label.GetName(), label.GetValue())
				}
			}
		}
	}
	if len(expected) != 0 {
		t.Fatalf("missing metrics: %v", expected)
	}
}

func TestToolSchemasAndDescriptions(t *testing.T) {
	type propSchema struct {
		Description string `json:"description"`
		Enum        []any  `json:"enum"`
	}
	type toolSchema struct {
		Required   []string              `json:"required"`
		Properties map[string]propSchema `json:"properties"`
	}
	parseSchema := func(t *testing.T, tool *mcpsdk.Tool) toolSchema {
		t.Helper()
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		var s toolSchema
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	for _, onlineOnly := range []bool{false, true} {
		name := "full"
		if onlineOnly {
			name = "online_only"
		}
		t.Run(name, func(t *testing.T) {
			session := connect(t, New(&fakeReader{}, Options{OnlineOnly: onlineOnly}))
			list, err := session.ListTools(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			byName := make(map[string]*mcpsdk.Tool, len(list.Tools))
			for _, tool := range list.Tools {
				byName[tool.Name] = tool
				if len(tool.Description) > 250 {
					t.Errorf("%s description length = %d (> 250): %q", tool.Name, len(tool.Description), tool.Description)
				}
				if onlineOnly {
					lower := strings.ToLower(tool.Description)
					if strings.Contains(lower, "archived") || strings.Contains(lower, "archive_id") {
						t.Errorf("%s description mentions archives in OnlineOnly mode: %q", tool.Name, tool.Description)
					}
				}
			}
			if len(byName) != 6 {
				t.Fatalf("got %d tools, want 6", len(byName))
			}

			for _, filterTool := range []string{"list_files", "search_content", "aggregate_content"} {
				s := parseSchema(t, byName[filterTool])
				if onlineOnly {
					for _, hidden := range []string{"scope", "group", "filename_pattern", "fingerprint"} {
						if _, ok := s.Properties[hidden]; ok {
							t.Errorf("%s should omit %s in OnlineOnly mode", filterTool, hidden)
						}
					}
					if slices.Contains(s.Required, "since") {
						t.Errorf("%s should not require since in OnlineOnly mode", filterTool)
					}
				} else {
					for _, present := range []string{"scope", "group", "filename_pattern", "fingerprint"} {
						if _, ok := s.Properties[present]; !ok {
							t.Errorf("%s missing %s in full mode", filterTool, present)
						}
					}
					if !slices.Equal(s.Properties["scope"].Enum, []any{"all", "live", "archived"}) {
						t.Errorf("%s scope enum = %v, want [all live archived]", filterTool, s.Properties["scope"].Enum)
					}
					if filterTool != "list_files" && !slices.Contains(s.Required, "since") {
						t.Errorf("%s should require since in full mode", filterTool)
					}
				}
			}

			for _, locTool := range []string{"read_file", "inspect_schema"} {
				s := parseSchema(t, byName[locTool])
				if onlineOnly {
					for _, hidden := range []string{"location", "archive_id"} {
						if _, ok := s.Properties[hidden]; ok {
							t.Errorf("%s should omit %s in OnlineOnly mode", locTool, hidden)
						}
					}
				} else {
					for _, present := range []string{"location", "archive_id"} {
						if _, ok := s.Properties[present]; !ok {
							t.Errorf("%s missing %s in full mode", locTool, present)
						}
					}
					if !slices.Equal(s.Properties["location"].Enum, []any{"live", "archived"}) {
						t.Errorf("%s location enum = %v, want [live archived]", locTool, s.Properties["location"].Enum)
					}
				}
			}

			discover, err := session.Discover(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if onlineOnly && (strings.Contains(discover.Instructions, "archived") || strings.Contains(discover.Instructions, "thawing")) {
				t.Errorf("OnlineOnly instructions mention archives:\n%s", discover.Instructions)
			}

			prompt, err := session.GetPrompt(t.Context(), &mcpsdk.GetPromptParams{
				Name:      "investigate-logs",
				Arguments: map[string]string{"symptom": "HTTP 502"},
			})
			if err != nil {
				t.Fatal(err)
			}
			promptText := prompt.Messages[0].Content.(*mcpsdk.TextContent).Text
			if onlineOnly && strings.Contains(promptText, "archive_id") {
				t.Errorf("OnlineOnly prompt mentions archive_id:\n%s", promptText)
			}
		})
	}
}
