package api

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	kitlog "github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/mcp"
)

const (
	adminToken    = "test-only-admin-0123456789abcdef0123456789"
	apiToken      = "test-only-api-0123456789abcdef0123456789ab"
	shortcutToken = "test-only-0123456789abcdef0123456789abcdef"
)

// stubFiles answers the unified read path with fixed data.
type stubFiles struct{ search query.SearchRequest }

func (s *stubFiles) List(context.Context, strata.Query) (strata.Page, error) {
	return strata.Page{Files: []*strata.File{{ID: 1, SourceName: "api", Name: "a.log"}}}, nil
}

func (s *stubFiles) Files(_ context.Context, req query.FilesRequest) (query.FilesResult, error) {
	return query.FilesResult{Files: []strata.FileInfo{{Location: strata.LocationLocal, MachineID: "m1", Source: req.Filter.SourceName, Name: "live.log"}}}, nil
}

func (s *stubFiles) Search(_ context.Context, req query.SearchRequest) (query.SearchResult, error) {
	s.search = req
	return query.SearchResult{Files: []query.SearchedFile{{Source: req.Filter.SourceName, Matches: []strata.Match{{Line: 4, Text: "ERROR"}}}}, NextCursor: "n"}, nil
}

func (s *stubFiles) Aggregate(_ context.Context, req query.AggregateRequest) (query.AggregateResult, error) {
	return query.AggregateResult{
		Keys:         req.Spec.GroupBy,
		Buckets:      []strata.AggregateBucket{{Key: map[string]string{"errno": "500"}, Count: 4, Files: 1, Share: 1}},
		TotalMatched: 4,
		Stats:        strata.QueryStats{ScannedFiles: 1, MatchedFiles: 1, ReturnedMatches: 4, StopReason: "complete"},
	}, nil
}

func (s *stubFiles) Read(_ context.Context, req query.ReadRequest) (strata.ReadResult, error) {
	source := req.Source
	if req.ArchiveID == 9 {
		source = "secret"
	}
	return strata.ReadResult{File: strata.FileInfo{Source: source}, Lines: []strata.TextLine{{Number: 1, Text: "hello"}}}, nil
}

func (s *stubFiles) ListNodes(context.Context) ([]strata.NodeLease, error) {
	return []strata.NodeLease{
		{MachineID: "m1", Sources: []string{"api", "secret"}},
		{MachineID: "private-node", Sources: []string{"secret"}, AdvertiseURL: "private.example:9090"},
	}, nil
}

func (s *stubFiles) CheckStatus(context.Context, query.StatusRequest) (query.StatusResult, error) {
	return query.StatusResult{}, nil
}

func newTestServer(auth AuthConfig, withMCP bool) (http.Handler, *stubFiles) {
	files := &stubFiles{}
	cfg := Config{OpenAPIEnabled: true, Auth: auth}
	if withMCP {
		cfg.MCPHandler = mcp.HTTPHandler(mcp.New(files, mcp.Options{}))
	}
	return NewHTTPServer(cfg, NewFileHandler(files)).Handler(), files
}

func do(handler http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
	}
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}

func doMCP(handler http.Handler, token, method, name, params string) *httptest.ResponseRecorder {
	const meta = `"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"}}`
	body := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":{` + meta + params + `}}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", token)
	req.Header.Set("MCP-Protocol-Version", "2026-07-28")
	req.Header.Set("Mcp-Method", method)
	if name != "" {
		req.Header.Set("Mcp-Name", name)
	}
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}

func TestMCPRouteSharesServerWhenEnabled(t *testing.T) {
	shortcut := AuthConfig{MCPCredentials: []Credential{{Token: shortcutToken, Principal: strata.Principal{Name: "mcp"}}}}
	for _, enabled := range []bool{false, true} {
		handler, _ := newTestServer(shortcut, enabled)
		resp := doMCP(handler, "Bearer "+shortcutToken, "tools/list", "", "")
		if enabled {
			if resp.Code != http.StatusOK || resp.Header().Get("WWW-Authenticate") != "" || !strings.Contains(resp.Body.String(), "search_content") {
				t.Fatalf("MCP tools/list status=%d body=%s", resp.Code, resp.Body)
			}
			for _, auth := range []string{"", "Bearer wrong", "Basic " + shortcutToken} {
				resp := doMCP(handler, auth, "tools/list", "", "")
				if resp.Code != http.StatusUnauthorized || resp.Header().Get("WWW-Authenticate") == "" {
					t.Fatalf("expected bearer challenge, got status=%d body=%s", resp.Code, resp.Body)
				}
			}
		} else if resp.Code != http.StatusNotFound {
			t.Fatalf("disabled MCP status=%d body=%s", resp.Code, resp.Body)
		}
		if resp := do(handler, http.MethodGet, "/health", "", ""); resp.Code != http.StatusOK {
			t.Fatalf("health endpoint status=%d", resp.Code)
		}
	}
}

func TestUnifiedAuthAndRBAC(t *testing.T) {
	auth := AuthConfig{
		Enabled: true,
		Credentials: []Credential{
			{Token: adminToken, Principal: strata.Principal{Name: "admin"}},
			{Token: apiToken, Principal: strata.Principal{Name: "api-team", AllowedSources: []string{"api"}}},
		},
		// The app layer passes the tokens scoped for mcp; admin is api-only here.
		MCPCredentials: []Credential{
			{Token: apiToken, Principal: strata.Principal{Name: "api-team", AllowedSources: []string{"api"}}},
		},
	}
	handler, _ := newTestServer(auth, true)
	// Public endpoints stay open.
	for _, path := range []string{"/health", "/metrics", "/openapi.json"} {
		if resp := do(handler, http.MethodGet, path, "", ""); resp.Code != http.StatusOK {
			t.Errorf("%s status=%d", path, resp.Code)
		}
	}
	// Every /v1 route requires a token and answers with the envelope and a challenge.
	for _, path := range []string{"/v1/files?source=api", "/v1/nodes", "/v1/status?job_id=x"} {
		resp := do(handler, http.MethodGet, path, "", "")
		if resp.Code != http.StatusUnauthorized || !strings.Contains(resp.Header().Get("WWW-Authenticate"), "Bearer") || !strings.Contains(resp.Body.String(), `"status":401`) {
			t.Errorf("%s status=%d body=%s", path, resp.Code, resp.Body)
		}
	}
	if resp := do(handler, http.MethodGet, "/v1/files", "Bearer "+adminToken, ""); resp.Code != http.StatusOK {
		t.Fatalf("admin status=%d", resp.Code)
	}
	// A restricted token must name an allowed source.
	for path, want := range map[string]int{
		"/v1/files":                            http.StatusForbidden,
		"/v1/status?job_id=x":                  http.StatusForbidden,
		"/v1/status?job_id=x&archive_id=1":     http.StatusForbidden,
		"/v1/files?source=secret":              http.StatusForbidden,
		"/v1/files?source=api":                 http.StatusOK,
		"/v1/files/read?source=api&name=a.log": http.StatusOK,
		"/v1/files/read?archive_id=9":          http.StatusNotFound,
	} {
		if resp := do(handler, http.MethodGet, path, "Bearer "+apiToken, ""); resp.Code != want {
			t.Errorf("%s status=%d, want %d: %s", path, resp.Code, want, resp.Body)
		}
	}
	resp := do(handler, http.MethodGet, "/v1/nodes", "Bearer "+apiToken, "")
	if !strings.Contains(resp.Body.String(), `"sources":["api"]`) || strings.Contains(resp.Body.String(), "private-node") || strings.Contains(resp.Body.String(), "private.example") {
		t.Fatalf("nodes leak other sources: %s", resp.Body)
	}
	// /mcp accepts only its own credentials, with the same source policy.
	if resp := do(handler, http.MethodPost, "/mcp", "Bearer "+adminToken, `{}`); resp.Code != http.StatusUnauthorized {
		t.Fatalf("api-only token on /mcp status=%d", resp.Code)
	}
	resp = doMCP(handler, "Bearer "+apiToken, "tools/call", "search_content",
		`,"name":"search_content","arguments":{"source":"secret","text":"x","since":"1h"}`)
	if resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "not allowed") {
		t.Fatalf("mcp status=%d body=%s", resp.Code, resp.Body)
	}
}

func TestFileEndpoints(t *testing.T) {
	handler, files := newTestServer(AuthConfig{}, false)
	resp := do(handler, http.MethodPost, "/v1/files/search", "",
		`{"text":"ERROR","scope":"local","source":"api","machine_id":"m1","before_lines":2,"after_lines":1,"range":"1h","cursor":"c"}`)
	if resp.Code != http.StatusOK {
		t.Fatalf("search status=%d body=%s", resp.Code, resp.Body)
	}
	req := files.search
	if req.Scope != strata.ScopeLocal || req.Filter.MachineID != "m1" || req.Before != 2 || req.After != 1 || req.Cursor != "c" || req.Filter.TimeRange.Start == 0 {
		t.Fatalf("request=%+v", req)
	}
	var envelope struct {
		Code string             `json:"code"`
		Data query.SearchResult `json:"data"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &envelope); err != nil || envelope.Code != "OK" || envelope.Data.NextCursor != "n" || envelope.Data.Files[0].Matches[0].Line != 4 {
		t.Fatalf("envelope=%+v err=%v", envelope, err)
	}
	// Filters match the CLI: filename pattern and fingerprint pass through.
	if resp := do(handler, http.MethodPost, "/v1/files/search", "", `{"text":"x","source":"api","pattern":"app-1","fingerprint":"fp"}`); resp.Code != http.StatusOK ||
		files.search.Filter.Pattern != "app-1" || files.search.Filter.Fingerprint != "fp" {
		t.Fatalf("pattern search: %d %+v", resp.Code, files.search)
	}
	if resp := do(handler, http.MethodPost, "/v1/files/search", "", `{"text":"x","source":"api","range":"1h","start":"2026-01-01"}`); resp.Code != http.StatusBadRequest {
		t.Fatalf("range with start: %d %s", resp.Code, resp.Body)
	}
	if resp := do(handler, http.MethodPost, "/v1/files/search", "", `{"text":"x","scope":"bogus","source":"api"}`); resp.Code != http.StatusBadRequest || !strings.Contains(resp.Body.String(), "scope") {
		t.Fatalf("bad scope: %d %s", resp.Code, resp.Body)
	}
	if resp := do(handler, http.MethodGet, "/v1/files/read?source=api&name=a.log&tail=-1", "", ""); resp.Code != http.StatusBadRequest {
		t.Fatalf("negative tail: %d", resp.Code)
	}
	if resp := do(handler, http.MethodGet, "/v1/nodes", "", ""); !strings.Contains(resp.Body.String(), `"lease_remaining_seconds"`) {
		t.Fatalf("nodes body=%s", resp.Body)
	}
}

func TestAccessLogSkipsProbeAndMetricsPaths(t *testing.T) {
	var buf bytes.Buffer
	prev := kitlog.Default()
	kitlog.SetDefault(kitlog.New(kitlog.WithWriter(&buf), kitlog.WithNoColor(true)))
	defer kitlog.SetDefault(prev)

	handler, _ := newTestServer(AuthConfig{}, false)
	for _, path := range []string{"/health", "/ready", "/metrics"} {
		if resp := do(handler, http.MethodGet, path, "", ""); resp.Code != http.StatusOK {
			t.Fatalf("%s status=%d", path, resp.Code)
		}
	}
	if got := buf.String(); got != "" {
		t.Fatalf("expected no access logs for probe/metrics paths, got: %s", got)
	}

	if resp := do(handler, http.MethodGet, "/v1/nodes", "", ""); resp.Code != http.StatusOK {
		t.Fatalf("/v1/nodes status=%d", resp.Code)
	}
	got := buf.String()
	if !strings.Contains(got, "http request") || !strings.Contains(got, "path=/v1/nodes") {
		t.Fatalf("expected access log for /v1/nodes, got: %s", got)
	}
}

type blockingFiles struct {
	stubFiles
	started chan struct{}
	release chan struct{}
}

func (b *blockingFiles) Search(ctx context.Context, req query.SearchRequest) (query.SearchResult, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	select {
	case <-b.release:
		return b.stubFiles.Search(ctx, req)
	case <-ctx.Done():
		return query.SearchResult{}, ctx.Err()
	}
}

func TestV1ConcurrencyWaitRespectsQueryTimeout(t *testing.T) {
	files := &blockingFiles{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	defer close(files.release)

	handler := NewHTTPServer(Config{
		QueryTimeout:          80 * time.Millisecond,
		MaxConcurrentRequests: 1,
	}, NewFileHandler(files)).Handler()

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- do(handler, http.MethodPost, "/v1/files/search", "", `{"text":"x","source":"api"}`)
	}()

	<-files.started
	second := do(handler, http.MethodPost, "/v1/files/search", "", `{"text":"x","source":"api"}`)
	if second.Code != http.StatusGatewayTimeout {
		t.Fatalf("queued request status = %d, want 504 (body=%s)", second.Code, second.Body)
	}
	<-firstDone
}

func TestAggregateAndSearchFieldsEndpoints(t *testing.T) {
	handler, files := newTestServer(AuthConfig{}, false)

	resp := do(handler, http.MethodPost, "/v1/files/search", "", `{"text":"x","source":"api","fields":["url","errno"]}`)
	if resp.Code != http.StatusOK || len(files.search.Fields) != 2 || files.search.Fields[0] != "url" {
		t.Fatalf("search fields: code=%d fields=%v body=%s", resp.Code, files.search.Fields, resp.Body)
	}

	aggResp := do(handler, http.MethodPost, "/v1/files/aggregate", "", `{"source":"api","group_by":["errno"],"top_n":10}`)
	if aggResp.Code != http.StatusOK || !strings.Contains(aggResp.Body.String(), `"total_matched":4`) {
		t.Fatalf("aggregate: code=%d body=%s", aggResp.Code, aggResp.Body)
	}
}
