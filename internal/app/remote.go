package app

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	"github.com/kochabx/strata/internal/transport/api"
)

// Remote is the read path served by an `strata server` over its public API.
type Remote struct {
	base  *url.URL
	token string
	http  *http.Client
}

// NewRemote targets server (e.g. https://strata.example:8080) with an optional Bearer token.
func NewRemote(server, token string) (*Remote, error) {
	base, err := url.Parse(strings.TrimRight(server, "/"))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" {
		return nil, fmt.Errorf("%w: --server must be an http(s) URL", strata.ErrInvalidInput)
	}
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
	}
	return &Remote{base: base, token: token, http: &http.Client{Timeout: 90 * time.Second, Transport: transport}}, nil
}

type envelope[T any] struct {
	Code string `json:"code"`
	Data T      `json:"data"`
}

type problemResponse struct {
	Status int    `json:"status"`
	Title  string `json:"title"`
	Detail string `json:"detail"`
}

func (r *Remote) do(ctx context.Context, method, path string, params url.Values, body, out any) error {
	target := *r.base
	target.Path += path
	target.RawQuery = params.Encode()
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, target.String(), payload)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	limited := io.LimitReader(resp.Body, 64<<20)
	if resp.StatusCode != http.StatusOK {
		data, err := io.ReadAll(limited)
		if err != nil {
			return err
		}
		var problem problemResponse
		_ = json.Unmarshal(data, &problem)
		msg := problem.Detail
		if msg == "" {
			msg = problem.Title
		}
		if msg == "" {
			msg = resp.Status
		}
		switch resp.StatusCode {
		case http.StatusNotFound:
			return fmt.Errorf("%w: %s", strata.ErrNotFound, msg)
		case http.StatusBadRequest:
			return fmt.Errorf("%w: %s", strata.ErrInvalidInput, msg)
		case http.StatusUnauthorized, http.StatusForbidden:
			return fmt.Errorf("%w: %s (check STRATA_TOKEN)", strata.ErrForbidden, msg)
		}
		return errors.New("server: " + msg)
	}
	result := envelope[jsontext.Value]{}
	if err := json.UnmarshalRead(limited, &result); err != nil {
		return fmt.Errorf("server returned an invalid response: %w", err)
	}
	if len(result.Data) == 0 {
		return nil // the envelope omits empty data
	}
	return json.Unmarshal(result.Data, out)
}

func filterParams(f strata.Filter) url.Values {
	v := url.Values{}
	set := func(key, value string) {
		if value != "" {
			v.Set(key, value)
		}
	}
	set("source", f.SourceName)
	set("name", f.Name)
	set("fingerprint", f.Fingerprint)
	set("contains", f.Contains)
	set("pattern", f.Pattern)
	set("group", f.DisplayGroup)
	set("machine_id", f.MachineID)
	if f.TimeRange.Start != 0 {
		v.Set("start_unix", strconv.FormatInt(f.TimeRange.Start, 10))
	}
	if f.TimeRange.End != 0 {
		v.Set("end_unix", strconv.FormatInt(f.TimeRange.End, 10))
	}
	return v
}

func pageParams(v url.Values, limit int, cursor string) url.Values {
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	if cursor != "" {
		v.Set("cursor", cursor)
	}
	return v
}

func (r *Remote) Files(ctx context.Context, req query.FilesRequest) (query.FilesResult, error) {
	params := pageParams(filterParams(req.Filter), req.Limit, req.Cursor)
	if req.Scope != "" {
		params.Set("scope", string(req.Scope))
	}
	var result query.FilesResult
	err := r.do(ctx, http.MethodGet, api.FilesPath, params, nil, &result)
	return result, err
}

func (r *Remote) Search(ctx context.Context, req query.SearchRequest) (query.SearchResult, error) {
	if req.Raw {
		return query.SearchResult{}, fmt.Errorf("%w: --raw is only available with local configuration, not --server", strata.ErrInvalidInput)
	}
	body := api.SearchBody{
		Text: req.Text, Regex: req.Regex, Fields: req.Fields, Scope: string(req.Scope),
		MachineID: req.Filter.MachineID, Source: req.Filter.SourceName, Group: req.Filter.DisplayGroup,
		Name: req.Filter.Name, Fingerprint: req.Filter.Fingerprint,
		Contains: req.Filter.Contains, Pattern: req.Filter.Pattern,
		StartUnix: new(req.Filter.TimeRange.Start), EndUnix: new(req.Filter.TimeRange.End),
		BeforeLines: req.Before, AfterLines: req.After,
		MaxMatches: req.MaxMatches, Cursor: req.Cursor,
	}
	var result query.SearchResult
	err := r.do(ctx, http.MethodPost, api.SearchPath, nil, body, &result)
	return result, err
}

func (r *Remote) Aggregate(ctx context.Context, req query.AggregateRequest) (query.AggregateResult, error) {
	if req.Raw {
		return query.AggregateResult{}, fmt.Errorf("%w: --raw is only available with local configuration, not --server", strata.ErrInvalidInput)
	}
	body := api.AggregateBody{
		Text: req.Text, Regex: req.Regex,
		GroupBy: req.Spec.GroupBy, ExtractRegex: req.Spec.ExtractRegex,
		TimeBucket: req.Spec.TimeBucket, TimeField: req.Spec.TimeField,
		MaxGroups: req.Spec.MaxGroups, TopN: req.Spec.TopN,
		IncludeSample: req.Spec.IncludeSample,
		Scope:         string(req.Scope),
		MachineID:     req.Filter.MachineID, Source: req.Filter.SourceName, Group: req.Filter.DisplayGroup,
		Name: req.Filter.Name, Fingerprint: req.Filter.Fingerprint,
		Contains: req.Filter.Contains, Pattern: req.Filter.Pattern,
		StartUnix: new(req.Filter.TimeRange.Start), EndUnix: new(req.Filter.TimeRange.End),
		Cursor: req.Cursor,
	}
	var result query.AggregateResult
	err := r.do(ctx, http.MethodPost, api.AggregatePath, nil, body, &result)
	return result, err
}

func (r *Remote) Read(ctx context.Context, req query.ReadRequest) (strata.ReadResult, error) {
	if req.Raw {
		return strata.ReadResult{}, fmt.Errorf("%w: --raw is only available with local configuration, not --server", strata.ErrInvalidInput)
	}
	v := url.Values{}
	numbers := map[string]int64{
		"archive_id": req.ArchiveID,
		"from":       req.From,
		"count":      int64(req.Count),
		"tail":       int64(req.Tail),
	}
	for key, value := range numbers {
		if value != 0 {
			v.Set(key, strconv.FormatInt(value, 10))
		}
	}
	texts := map[string]string{
		"location":   string(req.Location),
		"machine_id": req.MachineID,
		"source":     req.Source,
		"name":       req.Name,
	}
	for key, value := range texts {
		if value != "" {
			v.Set(key, value)
		}
	}
	var result strata.ReadResult
	err := r.do(ctx, http.MethodGet, api.ReadPath, v, nil, &result)
	return result, err
}

func (r *Remote) ListNodes(ctx context.Context) ([]strata.NodeLease, error) {
	var nodes []api.NodeResponse
	if err := r.do(ctx, http.MethodGet, api.NodesPath, nil, nil, &nodes); err != nil {
		return nil, err
	}
	out := make([]strata.NodeLease, len(nodes))
	for i, n := range nodes {
		out[i] = n.NodeLease
	}
	return out, nil
}

func (r *Remote) CheckStatus(ctx context.Context, req query.StatusRequest) (query.StatusResult, error) {
	v := url.Values{}
	if req.JobID != "" {
		v.Set("job_id", req.JobID)
	}
	if req.ArchiveID > 0 {
		v.Set("archive_id", strconv.FormatInt(req.ArchiveID, 10))
	}
	var result query.StatusResult
	err := r.do(ctx, http.MethodGet, api.StatusPath, v, nil, &result)
	return result, err
}
