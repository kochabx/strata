package api

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kochabx/kit/fault"
	"github.com/kochabx/strata/internal/input"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

// FileReader is the unified read path: live files on agents and committed archives.
type FileReader interface {
	Files(context.Context, query.FilesRequest) (query.FilesResult, error)
	Search(context.Context, query.SearchRequest) (query.SearchResult, error)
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

func (h *FileHandler) RegisterRoutes(router gin.IRoutes) {
	if h == nil {
		return
	}
	router.GET(FilesPath, h.List)
	router.POST(SearchPath, h.Search)
	router.GET(ReadPath, h.Read)
	router.GET(NodesPath, h.Nodes)
	router.GET(StatusPath, h.Status)
}

func (h *FileHandler) List(c *gin.Context) {
	filter, err := filterFromQuery(c.Request)
	if err != nil {
		writeFault(c.Writer, fault.BadRequest(err.Error()))
		return
	}
	scope, err := strata.ParseScope(c.Query("scope"))
	if err != nil {
		writeDetailed(c.Writer, err)
		return
	}
	if err := strata.PrincipalFrom(c.Request.Context()).CheckSource(filter.SourceName); err != nil {
		writeError(c.Writer, err)
		return
	}
	req := query.FilesRequest{Scope: scope, Filter: filter.Filter, Limit: filter.Limit, Cursor: filter.Cursor}
	result, err := h.files.Files(c.Request.Context(), req)
	if err != nil {
		writeRequestError(c, err)
		return
	}
	writeOK(c.Writer, result)
}

// SearchBody is the POST /v1/files/search request.
type SearchBody struct {
	Text        string `json:"text,omitzero"`
	Regex       string `json:"regex,omitzero"`
	Scope       string `json:"scope,omitzero"`
	MachineID   string `json:"machine_id,omitzero"`
	Source      string `json:"source,omitzero"`
	Group       string `json:"group,omitzero"`
	Name        string `json:"name,omitzero"`
	Contains    string `json:"contains,omitzero"`
	Pattern     string `json:"pattern,omitzero"`
	Fingerprint string `json:"fingerprint,omitzero"`
	Range       string `json:"range,omitzero"`
	Start       string `json:"start,omitzero"`
	End         string `json:"end,omitzero"`
	StartUnix   *int64 `json:"start_unix,omitzero"`
	EndUnix     *int64 `json:"end_unix,omitzero"`
	BeforeLines int    `json:"before_lines,omitzero"`
	AfterLines  int    `json:"after_lines,omitzero"`
	MaxMatches  int    `json:"max_matches,omitzero"`
	Cursor      string `json:"cursor,omitzero"`
}

const maxSearchBody = 64 << 10

func (b SearchBody) request() (query.SearchRequest, error) {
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
		Text: b.Text, Regex: b.Regex,
		Before: b.BeforeLines, After: b.AfterLines,
		MaxMatches: b.MaxMatches,
		Cursor:     b.Cursor,
	}, nil
}

func (h *FileHandler) Search(c *gin.Context) {
	var body SearchBody
	if err := json.UnmarshalRead(http.MaxBytesReader(c.Writer, c.Request.Body, maxSearchBody), &body); err != nil {
		writeFault(c.Writer, fault.BadRequest("invalid search body").WithCause(err))
		return
	}
	req, err := body.request()
	if err != nil {
		writeDetailed(c.Writer, err)
		return
	}
	if err := strata.PrincipalFrom(c.Request.Context()).CheckSource(req.Filter.SourceName); err != nil {
		writeError(c.Writer, err)
		return
	}
	result, err := h.files.Search(c.Request.Context(), req)
	if err != nil {
		writeRequestError(c, err)
		return
	}
	writeOK(c.Writer, result)
}

func intParam(c *gin.Context, key string) (int64, error) {
	value := strings.TrimSpace(c.Query(key))
	if value == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: %s must be a non-negative integer", strata.ErrInvalidInput, key)
	}
	return n, nil
}

func (h *FileHandler) Read(c *gin.Context) {
	req := query.ReadRequest{
		Location:  strata.Location(c.Query("location")),
		MachineID: c.Query("machine_id"),
		Source:    c.Query("source"),
		Name:      c.Query("name"),
	}
	var values [4]int64
	for i, key := range []string{"archive_id", "from", "count", "tail"} {
		n, err := intParam(c, key)
		if err != nil {
			writeDetailed(c.Writer, err)
			return
		}
		values[i] = n
	}
	req.ArchiveID, req.From, req.Count, req.Tail = values[0], values[1], int(values[2]), int(values[3])
	switch req.Location {
	case "", strata.LocationLocal, strata.LocationArchived:
	default:
		writeFault(c.Writer, fault.BadRequest("location must be local or archived"))
		return
	}
	principal := strata.PrincipalFrom(c.Request.Context())
	if req.ArchiveID == 0 {
		if err := principal.CheckSource(req.Source); err != nil {
			writeError(c.Writer, err)
			return
		}
	}
	result, err := h.files.Read(c.Request.Context(), req)
	if err == nil {
		// Reads by archive ID learn the source only from the record.
		err = principal.CheckSource(result.File.Source)
	}
	if err != nil {
		writeRequestError(c, err)
		return
	}
	writeOK(c.Writer, result)
}

// NodeResponse is one live agent.
type NodeResponse struct {
	strata.NodeLease
	LeaseRemainingSeconds int64 `json:"lease_remaining_seconds"`
}

func (h *FileHandler) Nodes(c *gin.Context) {
	nodes, err := h.files.ListNodes(c.Request.Context())
	if err != nil {
		writeRequestError(c, err)
		return
	}
	principal := strata.PrincipalFrom(c.Request.Context())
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
	writeOK(c.Writer, out)
}

func (h *FileHandler) Status(c *gin.Context) {
	id, err := intParam(c, "archive_id")
	if err != nil {
		writeDetailed(c.Writer, err)
		return
	}
	jobID := c.Query("job_id")
	principal := strata.PrincipalFrom(c.Request.Context())
	if jobID != "" && principal != nil && len(principal.AllowedSources) > 0 {
		writeDetailed(c.Writer, fmt.Errorf("%w: job status requires unrestricted source access", strata.ErrForbidden))
		return
	}
	result, err := h.files.CheckStatus(c.Request.Context(), query.StatusRequest{JobID: jobID, ArchiveID: id})
	if err == nil && result.Archive != nil {
		err = strata.PrincipalFrom(c.Request.Context()).CheckSource(result.Archive.File.Source)
	}
	if err != nil {
		writeRequestError(c, err)
		return
	}
	writeOK(c.Writer, result)
}

func writeRequestError(c *gin.Context, err error) {
	if ctxErr := c.Request.Context().Err(); ctxErr != nil {
		err = ctxErr
	}
	writeDetailed(c.Writer, err)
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
