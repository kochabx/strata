package api

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/mcp"
)

type fileListOverride struct {
	stubFiles
	list func(context.Context, query.FilesRequest) (query.FilesResult, error)
}

func (f *fileListOverride) Files(ctx context.Context, req query.FilesRequest) (query.FilesResult, error) {
	return f.list(ctx, req)
}

func TestFilterFromQuery(t *testing.T) {
	req := httptest.NewRequest("GET", "/v1/files?source=api&name=server.log&contains=error&limit=20&start=2024-01-01&end=2024-01-02", nil)

	filter, err := filterFromQuery(req)
	if err != nil {
		t.Fatalf("filterFromQuery returned error: %v", err)
	}

	if filter.SourceName != "api" {
		t.Fatalf("SourceName = %q, want api", filter.SourceName)
	}
	if filter.Name != "server.log" {
		t.Fatalf("Name = %q, want server.log", filter.Name)
	}
	if filter.Contains != "error" {
		t.Fatalf("Contains = %q, want error", filter.Contains)
	}
	if filter.Limit != 20 {
		t.Fatalf("Limit = %d, want 20", filter.Limit)
	}
	if filter.TimeRange.Start == 0 || filter.TimeRange.End == 0 {
		t.Fatalf("Expected start and end to be parsed, got %+v", filter.TimeRange)
	}
	if filter.TimeRange.Start >= filter.TimeRange.End {
		t.Fatalf("Expected start before end, got %+v", filter.TimeRange)
	}
}

func TestOnlyCoreRoutes(t *testing.T) {
	handler := NewHTTPServer(Config{}, NewFileHandler(&stubFiles{})).Handler()
	for _, removed := range []struct{ method, path string }{
		{http.MethodGet, "/v1/archives"},
		{http.MethodGet, "/v1/archive-jobs/task-1"},
		{http.MethodPost, "/v1/files/read"},
	} {
		if response := do(handler, removed.method, removed.path, "", ""); response.Code != http.StatusNotFound && response.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: %d", removed.method, removed.path, response.Code)
		}
	}
}

func TestWriteErrorMapsDomainErrors(t *testing.T) {
	tests := []struct {
		err  error
		want int
	}{
		{err: strata.ErrInvalidInput, want: http.StatusBadRequest},
		{err: strata.ErrNotFound, want: http.StatusNotFound},
		{err: strata.ErrAlreadyExists, want: http.StatusConflict},
		{err: errors.New("unexpected"), want: http.StatusInternalServerError},
	}
	for _, test := range tests {
		recorder := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		writeError(recorder, req, test.err)
		if recorder.Code != test.want {
			t.Fatalf("error %v returned HTTP %d, want %d", test.err, recorder.Code, test.want)
		}
		var response struct {
			Status int `json:"status"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if response.Status != test.want {
			t.Fatalf("error %v mapped to %d, want %d", test.err, response.Status, test.want)
		}
	}
}

func TestFilterFromQueryDefaultLimit(t *testing.T) {
	req := httptest.NewRequest("GET", "/v1/files", nil)

	filter, err := filterFromQuery(req)
	if err != nil {
		t.Fatalf("filterFromQuery returned error: %v", err)
	}
	if filter.Limit != strata.DefaultFileLimit {
		t.Fatalf("Limit = %d, want %d", filter.Limit, strata.DefaultFileLimit)
	}
}

func TestFilterFromQueryRejectsMixedRangeAndStart(t *testing.T) {
	req := httptest.NewRequest("GET", "/v1/files?range=1h&start=2024-01-01", nil)

	if _, err := filterFromQuery(req); err == nil {
		t.Fatal("filterFromQuery accepted range with start")
	}
}

func TestHTTPQueryDeadlineCancelsWork(t *testing.T) {
	lister := &fileListOverride{list: func(ctx context.Context, _ query.FilesRequest) (query.FilesResult, error) {
		<-ctx.Done()
		return query.FilesResult{}, errors.New("driver query canceled")
	}}
	server := NewHTTPServer(Config{QueryTimeout: time.Millisecond}, NewFileHandler(lister))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/v1/files", nil))
	if response.Code != http.StatusGatewayTimeout {
		t.Fatalf("code=%d body=%s", response.Code, response.Body.String())
	}
}

func TestHTTPQueryRejectsOversizedFiltersBeforeCallingService(t *testing.T) {
	handler := NewFileHandler(&fileListOverride{list: func(context.Context, query.FilesRequest) (query.FilesResult, error) {
		t.Fatal("service called")
		return query.FilesResult{}, nil
	}})
	server := NewHTTPServer(Config{}, handler)
	for _, query := range []string{"pattern=" + strings.Repeat("a", 1025), "name=" + strings.Repeat("a", 4097)} {
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/v1/files?"+query, nil))
		if response.Code != http.StatusBadRequest {
			t.Fatalf("code=%d", response.Code)
		}
	}
}

func TestMonitoringListenerOnlyExposesSystemRoutes(t *testing.T) {
	handler := NewHTTPServer(Config{}, nil).Handler()
	for _, path := range []string{"/health", "/ready", "/metrics"} {
		if response := do(handler, http.MethodGet, path, "", ""); response.Code != http.StatusOK {
			t.Errorf("%s: %d", path, response.Code)
		}
	}
	for _, path := range []string{"/v1/archives", "/v1/files", "/v1/nodes", "/v1/status", "/mcp", "/openapi/"} {
		if response := do(handler, http.MethodGet, path, "", ""); response.Code != http.StatusNotFound {
			t.Errorf("%s: %d", path, response.Code)
		}
	}
}

func TestSearchBodyRejectsConflictingOrInvalidUnixBounds(t *testing.T) {
	handler, _ := newTestServer(AuthConfig{}, false)
	for _, body := range []string{
		`{"text":"x","range":"1h","start_unix":0}`,
		`{"text":"x","range":"1h","end_unix":10}`,
		`{"text":"x","start_unix":11,"end_unix":10}`,
		`{"text":"x","start_unix":-1}`,
	} {
		resp := do(handler, http.MethodPost, "/v1/files/search", "", body)
		if resp.Code != http.StatusBadRequest {
			t.Errorf("%s: status=%d body=%s", body, resp.Code, resp.Body)
		}
	}
}

type deadlineRead struct{ stubFiles }

func (*deadlineRead) Read(ctx context.Context, _ query.ReadRequest) (strata.ReadResult, error) {
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > time.Second {
		return strata.ReadResult{}, errors.New("read deadline exceeds configured query timeout")
	}
	<-ctx.Done()
	return strata.ReadResult{}, ctx.Err()
}

func TestHTTPReadUsesConfiguredQueryDeadline(t *testing.T) {
	handler := NewHTTPServer(Config{QueryTimeout: 20 * time.Millisecond}, NewFileHandler(&deadlineRead{})).Handler()
	response := do(handler, http.MethodGet, "/v1/files/read?source=api&name=a.log", "", "")
	if response.Code != http.StatusGatewayTimeout {
		t.Fatalf("code=%d body=%s", response.Code, response.Body.String())
	}
}

func TestFileListWarningFieldsByTransport(t *testing.T) {
	warning := strata.NodeWarning{MachineID: "m2", Error: "directory unreadable", IncompleteFileList: true}
	files := &fileListOverride{list: func(context.Context, query.FilesRequest) (query.FilesResult, error) {
		return query.FilesResult{Files: []strata.FileInfo{}, Warnings: []strata.NodeWarning{warning}}, nil
	}}
	handler := NewHTTPServer(Config{
		Auth:       AuthConfig{MCPCredentials: []Credential{{Token: shortcutToken, Principal: strata.Principal{Name: "mcp"}}}},
		MCPHandler: mcp.HTTPHandler(mcp.New(files, mcp.Options{})),
	}, NewFileHandler(files)).Handler()

	httpResponse := do(handler, http.MethodGet, "/v1/files", "", "")
	var httpBody struct {
		Data query.FilesResult `json:"data"`
	}
	if err := json.Unmarshal(httpResponse.Body.Bytes(), &httpBody); err != nil || httpResponse.Code != http.StatusOK ||
		len(httpBody.Data.Warnings) != 1 || httpBody.Data.Warnings[0] != warning {
		t.Fatalf("HTTP status=%d body=%s err=%v", httpResponse.Code, httpResponse.Body, err)
	}

	mcpResponse := doMCP(handler, "Bearer "+shortcutToken, "tools/call", "list_files", `,"name":"list_files","arguments":{}`)
	var payload []byte
	for line := range strings.SplitSeq(mcpResponse.Body.String(), "\n") {
		if after, ok := strings.CutPrefix(line, "data: "); ok {
			payload = []byte(after)
			break
		}
	}
	if len(payload) == 0 {
		payload = mcpResponse.Body.Bytes()
	}
	var mcpBody struct {
		Result struct {
			StructuredContent map[string]jsontext.Value `json:"structuredContent"`
		} `json:"result"`
	}
	if err := json.Unmarshal(payload, &mcpBody); err != nil || mcpResponse.Code != http.StatusOK {
		t.Fatalf("MCP status=%d body=%s err=%v", mcpResponse.Code, mcpResponse.Body, err)
	}
	content := mcpBody.Result.StructuredContent
	if _, exists := content["warnings"]; exists || string(content["coverage"]) != `"partial"` {
		t.Fatalf("unexpected MCP coverage fields: %s", mcpResponse.Body)
	}
	var issues []mcp.SearchIssue
	if err := json.Unmarshal(content["issues"], &issues); err != nil || len(issues) != 1 ||
		issues[0].Code != "file_list_incomplete" || issues[0].MachineID != warning.MachineID || issues[0].Message != warning.Error {
		t.Fatalf("unexpected MCP issues: %+v err=%v", issues, err)
	}
}
