package api

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/kit/fault"
	"github.com/kochabx/strata/internal/input"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

// FileReader is the unified read path: live files on agents and committed archives.
type FileReader interface {
	Files(context.Context, query.FilesRequest) (query.FilesResult, error)
	Search(context.Context, query.SearchRequest) (query.SearchResult, error)
	Aggregate(context.Context, query.AggregateRequest) (query.AggregateResult, error)
	Read(context.Context, query.ReadRequest) (strata.ReadResult, error)
	ListNodes(context.Context) ([]strata.NodeLease, error)
	CheckStatus(context.Context, query.StatusRequest) (query.StatusResult, error)
}

type FileHandler struct {
	files FileReader
}

// NewFileHandler returns nil when the role has no query router; a nil handler
// registers no routes.
func NewFileHandler(files FileReader) *FileHandler {
	if files == nil {
		return nil
	}
	return &FileHandler{files: files}
}

func (h *FileHandler) RegisterRoutes(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	if h == nil {
		return
	}
	handle := func(pattern string, fn http.HandlerFunc) {
		if wrap != nil {
			mux.Handle(pattern, wrap(fn))
		} else {
			mux.HandleFunc(pattern, fn)
		}
	}
	handle("GET "+FilesPath, h.List)
	handle("POST "+SearchPath, h.Search)
	handle("POST "+AggregatePath, h.Aggregate)
	handle("GET "+ReadPath, h.Read)
	handle("GET "+NodesPath, h.Nodes)
	handle("GET "+StatusPath, h.Status)
}

func (h *FileHandler) List(w http.ResponseWriter, r *http.Request) {
	filter, err := filterFromQuery(r)
	if err != nil {
		writeFault(w, r, fault.BadRequest(err.Error()))
		return
	}
	scope, err := strata.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeDetailed(w, r, err)
		return
	}
	if err := strata.PrincipalFrom(r.Context()).CheckSource(filter.SourceName); err != nil {
		writeError(w, r, err)
		return
	}
	req := query.FilesRequest{Scope: scope, Filter: filter.Filter, Limit: filter.Limit, Cursor: filter.Cursor}
	result, err := h.files.Files(r.Context(), req)
	if err != nil {
		writeRequestError(w, r, err)
		return
	}
	writeOK(w, result)
}

// SearchBody is the POST /v1/files/search request.
type SearchBody struct {
	Text        string   `json:"text,omitzero"`
	Regex       string   `json:"regex,omitzero"`
	Fields      []string `json:"fields,omitzero"`
	Scope       string   `json:"scope,omitzero"`
	MachineID   string   `json:"machine_id,omitzero"`
	Source      string   `json:"source,omitzero"`
	Group       string   `json:"group,omitzero"`
	Name        string   `json:"name,omitzero"`
	Contains    string   `json:"contains,omitzero"`
	Pattern     string   `json:"pattern,omitzero"`
	Fingerprint string   `json:"fingerprint,omitzero"`
	Range       string   `json:"range,omitzero"`
	Start       string   `json:"start,omitzero"`
	End         string   `json:"end,omitzero"`
	StartUnix   *int64   `json:"start_unix,omitzero"`
	EndUnix     *int64   `json:"end_unix,omitzero"`
	BeforeLines int      `json:"before_lines,omitzero"`
	AfterLines  int      `json:"after_lines,omitzero"`
	MaxMatches  int      `json:"max_matches,omitzero"`
	Cursor      string   `json:"cursor,omitzero"`
}

// AggregateBody is the POST /v1/files/aggregate request.
type AggregateBody struct {
	Text          string   `json:"text,omitzero"`
	Regex         string   `json:"regex,omitzero"`
	GroupBy       []string `json:"group_by,omitzero"`
	ExtractRegex  string   `json:"extract_regex,omitzero"`
	TimeBucket    string   `json:"time_bucket,omitzero"`
	TimeField     string   `json:"time_field,omitzero"`
	MaxGroups     int      `json:"max_groups,omitzero"`
	TopN          int      `json:"top_n,omitzero"`
	IncludeSample bool     `json:"include_sample,omitzero"`
	Scope         string   `json:"scope,omitzero"`
	MachineID     string   `json:"machine_id,omitzero"`
	Source        string   `json:"source,omitzero"`
	Group         string   `json:"group,omitzero"`
	Name          string   `json:"name,omitzero"`
	Contains      string   `json:"contains,omitzero"`
	Pattern       string   `json:"pattern,omitzero"`
	Fingerprint   string   `json:"fingerprint,omitzero"`
	Range         string   `json:"range,omitzero"`
	Start         string   `json:"start,omitzero"`
	End           string   `json:"end,omitzero"`
	StartUnix     *int64   `json:"start_unix,omitzero"`
	EndUnix       *int64   `json:"end_unix,omitzero"`
	Cursor        string   `json:"cursor,omitzero"`
}

const (
	maxSearchBody        = 64 << 10
	maxHTTPSearchBytes   = 16 << 20
)

func (b SearchBody) request() (query.SearchRequest, error) {
	for _, field := range []struct {
		name, value string
		limit       int
	}{
		{"scope", b.Scope, 4096},
		{"machine_id", b.MachineID, 4096},
		{"source", b.Source, 4096},
		{"group", b.Group, 4096},
		{"name", b.Name, 4096},
		{"fingerprint", b.Fingerprint, 4096},
		{"contains", b.Contains, 4096},
		{"pattern", b.Pattern, 1024},
		{"range", b.Range, 4096},
		{"start", b.Start, 4096},
		{"end", b.End, 4096},
		{"text", b.Text, 4096},
		{"regex", b.Regex, 4096},
		{"cursor", b.Cursor, 4096},
	} {
		if len(field.value) > field.limit {
			return query.SearchRequest{}, fmt.Errorf("%w: %s exceeds %d bytes", strata.ErrInvalidInput, field.name, field.limit)
		}
	}
	scope, err := strata.ParseScope(b.Scope)
	if err != nil {
		return query.SearchRequest{}, err
	}
	window, err := input.TimeRange(b.Range, b.Start, b.End, b.StartUnix, b.EndUnix)
	if err != nil {
		return query.SearchRequest{}, fmt.Errorf("%w: %v", strata.ErrInvalidInput, err)
	}
	filter := strata.Filter{
		MachineID: b.MachineID, SourceName: b.Source, DisplayGroup: b.Group,
		Name: b.Name, Fingerprint: b.Fingerprint, Contains: b.Contains, Pattern: b.Pattern,
		TimeRange: window,
	}
	if err := filter.Validate(); err != nil {
		return query.SearchRequest{}, err
	}
	return query.SearchRequest{Scope: scope, Filter: filter,
		Text: b.Text, Regex: b.Regex, Fields: b.Fields,
		Before: b.BeforeLines, After: b.AfterLines,
		MaxMatches: b.MaxMatches,
		MaxBytes:   maxHTTPSearchBytes,
		Cursor:     b.Cursor,
	}, nil
}

func (b AggregateBody) request() (query.AggregateRequest, error) {
	if len(b.ExtractRegex) > 4096 || len(b.TimeBucket) > 64 || len(b.TimeField) > 128 {
		return query.AggregateRequest{}, fmt.Errorf("%w: aggregate parameter exceeds size limit", strata.ErrInvalidInput)
	}
	base := SearchBody{
		Text: b.Text, Regex: b.Regex, Scope: b.Scope, MachineID: b.MachineID,
		Source: b.Source, Group: b.Group, Name: b.Name, Contains: b.Contains,
		Pattern: b.Pattern, Fingerprint: b.Fingerprint, Range: b.Range,
		Start: b.Start, End: b.End, StartUnix: b.StartUnix, EndUnix: b.EndUnix,
		Cursor: b.Cursor,
	}
	req, err := base.request()
	if err != nil {
		return query.AggregateRequest{}, err
	}
	return query.AggregateRequest{
		Scope:  req.Scope,
		Filter: req.Filter,
		Text:   b.Text,
		Regex:  b.Regex,
		Spec: strata.AggregateSpec{
			GroupBy:       b.GroupBy,
			ExtractRegex:  b.ExtractRegex,
			TimeBucket:    b.TimeBucket,
			TimeField:     b.TimeField,
			MaxGroups:     b.MaxGroups,
			TopN:          b.TopN,
			IncludeSample: b.IncludeSample,
		},
		Cursor: b.Cursor,
	}, nil
}

func (h *FileHandler) Aggregate(w http.ResponseWriter, r *http.Request) {
	var body AggregateBody
	if err := json.UnmarshalRead(http.MaxBytesReader(w, r.Body, maxSearchBody), &body); err != nil {
		writeFault(w, r, fault.BadRequest("invalid aggregate body").WithCause(err))
		return
	}
	req, err := body.request()
	if err != nil {
		writeDetailed(w, r, err)
		return
	}
	if err := strata.PrincipalFrom(r.Context()).CheckSource(req.Filter.SourceName); err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.files.Aggregate(r.Context(), req)
	if err != nil {
		writeRequestError(w, r, err)
		return
	}
	writeOK(w, result)
}

func (h *FileHandler) Search(w http.ResponseWriter, r *http.Request) {
	var body SearchBody
	if err := json.UnmarshalRead(http.MaxBytesReader(w, r.Body, maxSearchBody), &body); err != nil {
		writeFault(w, r, fault.BadRequest("invalid search body").WithCause(err))
		return
	}
	req, err := body.request()
	if err != nil {
		writeDetailed(w, r, err)
		return
	}
	if err := strata.PrincipalFrom(r.Context()).CheckSource(req.Filter.SourceName); err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.files.Search(r.Context(), req)
	if err != nil {
		writeRequestError(w, r, err)
		return
	}
	writeOK(w, result)
}

func intParam(r *http.Request, key string) (int64, error) {
	value := strings.TrimSpace(r.URL.Query().Get(key))
	if value == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: %s must be a non-negative integer", strata.ErrInvalidInput, key)
	}
	return n, nil
}

func (h *FileHandler) Read(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	req := query.ReadRequest{
		Location:  strata.Location(q.Get("location")),
		MachineID: q.Get("machine_id"),
		Source:    q.Get("source"),
		Name:      q.Get("name"),
	}
	var values [4]int64
	for i, key := range []string{"archive_id", "from", "count", "tail"} {
		n, err := intParam(r, key)
		if err != nil {
			writeDetailed(w, r, err)
			return
		}
		values[i] = n
	}
	req.ArchiveID, req.From, req.Count, req.Tail = values[0], values[1], int(values[2]), int(values[3])
	switch req.Location {
	case "", strata.LocationLocal, strata.LocationArchived:
	default:
		writeFault(w, r, fault.BadRequest("location must be local or archived"))
		return
	}
	principal := strata.PrincipalFrom(r.Context())
	if req.ArchiveID == 0 {
		if err := principal.CheckSource(req.Source); err != nil {
			writeError(w, r, err)
			return
		}
	}
	result, err := h.files.Read(r.Context(), req)
	if err == nil && principal.CheckSource(result.File.Source) != nil {
		err = fmt.Errorf("%w: archive %d", strata.ErrNotFound, req.ArchiveID)
	}
	if err != nil {
		writeRequestError(w, r, err)
		return
	}
	writeOK(w, result)
}

// NodeResponse is one live agent.
type NodeResponse struct {
	strata.NodeLease
	LeaseRemainingSeconds int64 `json:"lease_remaining_seconds"`
}

func (h *FileHandler) Nodes(w http.ResponseWriter, r *http.Request) {
	nodes, err := h.files.ListNodes(r.Context())
	if err != nil {
		writeRequestError(w, r, err)
		return
	}
	principal := strata.PrincipalFrom(r.Context())
	out := make([]NodeResponse, 0, len(nodes))
	for _, node := range nodes {
		node.Sources = principal.Sources(node.Sources)
		if len(node.Sources) == 0 {
			continue
		}
		remaining := int64(0)
		if !node.LeaseUntil.IsZero() {
			remaining = max(int64(time.Until(node.LeaseUntil).Seconds()), 0)
		}
		out = append(out, NodeResponse{NodeLease: node, LeaseRemainingSeconds: remaining})
	}
	writeOK(w, out)
}

func (h *FileHandler) Status(w http.ResponseWriter, r *http.Request) {
	id, err := intParam(r, "archive_id")
	if err != nil {
		writeDetailed(w, r, err)
		return
	}
	jobID := r.URL.Query().Get("job_id")
	principal := strata.PrincipalFrom(r.Context())
	if jobID != "" && principal != nil && len(principal.AllowedSources) > 0 {
		writeError(w, r, strata.ErrForbidden)
		return
	}
	result, err := h.files.CheckStatus(r.Context(), query.StatusRequest{JobID: jobID, ArchiveID: id})
	if err == nil && result.Archive != nil && principal.CheckSource(result.Archive.File.Source) != nil {
		err = fmt.Errorf("%w: archive %d", strata.ErrNotFound, id)
	}
	if err != nil {
		writeRequestError(w, r, err)
		return
	}
	writeOK(w, result)
}

func writeRequestError(w http.ResponseWriter, r *http.Request, err error) {
	if ctxErr := r.Context().Err(); ctxErr != nil {
		err = ctxErr
	}
	writeDetailed(w, r, err)
}

func filterFromQuery(r *http.Request) (strata.Query, error) {
	query := r.URL.Query()
	keys := []string{
		"source", "name", "fingerprint", "contains", "pattern", "cursor",
		"range", "start", "end", "limit", "group", "machine_id", "scope",
	}
	for _, key := range keys {
		limit := 4096
		if key == "pattern" {
			limit = 1024
		}
		if len(query.Get(key)) > limit {
			return strata.Query{}, fmt.Errorf("%s exceeds %d bytes", key, limit)
		}
	}
	filter := strata.Query{
		SourceName:   strings.TrimSpace(query.Get("source")),
		Name:         strings.TrimSpace(query.Get("name")),
		Fingerprint:  strings.TrimSpace(query.Get("fingerprint")),
		Contains:     strings.TrimSpace(query.Get("contains")),
		Pattern:      strings.TrimSpace(query.Get("pattern")),
		DisplayGroup: strings.TrimSpace(query.Get("group")),
		MachineID:    strings.TrimSpace(query.Get("machine_id")),
		Limit:        strata.DefaultFileLimit,
		Cursor:       strings.TrimSpace(query.Get("cursor")),
	}

	if value := strings.TrimSpace(query.Get("limit")); value != "" {
		limit, err := strconv.Atoi(value)
		if err != nil || limit <= 0 {
			return strata.Query{}, fmt.Errorf("limit must be a positive integer")
		}
		filter.Limit = limit
	}
	// Exact Unix bounds, as sent by the CLI in remote mode.
	var startUnix, endUnix *int64
	for key, target := range map[string]**int64{"start_unix": &startUnix, "end_unix": &endUnix} {
		if value := strings.TrimSpace(query.Get(key)); value != "" {
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n < 0 {
				return strata.Query{}, fmt.Errorf("%s must be Unix seconds", key)
			}
			*target = new(n)
		}
	}
	var err error
	filter.TimeRange, err = input.TimeRange(query.Get("range"), query.Get("start"), query.Get("end"), startUnix, endUnix)
	if err != nil {
		return strata.Query{}, err
	}
	if err := filter.Validate(); err != nil {
		return strata.Query{}, err
	}
	return filter, nil
}
