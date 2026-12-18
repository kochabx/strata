package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type observedJobs struct{}

func (observedJobs) ObservationSnapshot() (map[string]strata.SourceObservation, int64) {
	return map[string]strata.SourceObservation{"files": {Jobs: 2, Failures: 1, Scanned: 3, Uploaded: 2, LastSuccess: time.Unix(100, 0)}}, 1
}

func TestHealthReadinessAndMetricsAreIndependent(t *testing.T) {
	server := NewHTTPServer(Config{
		Observations: observedJobs{},
		Ready:        func(context.Context) error { return errors.New("database unavailable") },
		Gauges: func() map[string]float64 {
			return map[string]float64{"strata_pending_archives": 3}
		},
	}, nil)
	for _, tc := range []struct {
		path     string
		code     int
		contains string
	}{
		{"/health", http.StatusOK, ""},
		{"/ready", http.StatusServiceUnavailable, "not-ready"},
		{"/metrics", http.StatusOK, `strata_archive_jobs_total{source="files"} 2`},
	} {
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, httptest.NewRequest("GET", tc.path, nil))
		if response.Code != tc.code || !strings.Contains(response.Body.String(), tc.contains) {
			t.Fatalf("%s code=%d body=%s", tc.path, response.Code, response.Body.String())
		}
	}
}

func TestOpenAPIEndpoints(t *testing.T) {
	server := NewHTTPServer(Config{
		OpenAPIEnabled: true,
	}, nil)
	for _, tc := range []struct {
		path     string
		contains string
	}{
		{"/openapi/", "/openapi.json"},
		{"/openapi.json", `"openapi":`},
	} {
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), tc.contains) {
			t.Fatalf("%s code=%d body=%s", tc.path, response.Code, response.Body.String())
		}
	}
}
