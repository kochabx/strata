package mcp

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/kochabx/strata/internal/query"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics captures tool behavior with bounded tool and stop-reason labels.
type Metrics struct {
	duration  *prometheus.HistogramVec
	responses *prometheus.HistogramVec
	stops     *prometheus.CounterVec
	trims     *prometheus.CounterVec
}

func NewMetrics() *Metrics {
	return &Metrics{
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "strata_mcp_tool_duration_seconds", Help: "MCP tool duration.",
		}, []string{"tool"}),
		responses: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "strata_mcp_response_bytes", Help: "Encoded structured MCP result size.",
			Buckets: prometheus.ExponentialBuckets(256, 2, 12),
		}, []string{"tool"}),
		stops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "strata_mcp_page_stops_total", Help: "Search pages by final stop reason.",
		}, []string{"reason"}),
		trims: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "strata_mcp_response_trims_total", Help: "Responses entering byte-budget trimming.",
		}, []string{"tool"}),
	}
}

func (m *Metrics) Collectors() []prometheus.Collector {
	return []prometheus.Collector{m.duration, m.responses, m.stops, m.trims}
}

func (m *Metrics) middleware(next mcpsdk.MethodHandler) mcpsdk.MethodHandler {
	return func(ctx context.Context, method string, req mcpsdk.Request) (mcpsdk.Result, error) {
		tool, ok := req.(*mcpsdk.CallToolRequest)
		if method != "tools/call" || !ok || tool.Params == nil {
			return next(ctx, method, req)
		}
		name := tool.Params.Name
		switch name {
		case toolListSources, toolListFiles, toolReadFile, toolSearchContent, toolAggregateContent:
		default:
			return next(ctx, method, req)
		}
		start := time.Now()
		result, err := next(ctx, method, req)
		m.duration.WithLabelValues(name).Observe(time.Since(start).Seconds())
		if toolResult, ok := result.(*mcpsdk.CallToolResult); ok && toolResult != nil && !toolResult.IsError {
			if size := encodedResultBytes(toolResult); size > 0 {
				m.responses.WithLabelValues(name).Observe(float64(size))
			}
		}
		return result, err
	}
}

func encodedResultBytes(result *mcpsdk.CallToolResult) int {
	size := 0
	for _, item := range result.Content {
		if text, ok := item.(*mcpsdk.TextContent); ok {
			size += len(text.Text)
		}
	}
	if size > 0 || result.StructuredContent == nil {
		return size
	}
	if encoded, err := json.Marshal(result.StructuredContent); err == nil {
		return len(encoded)
	}
	return 0
}

func (m *Metrics) recordSearchStop(reason query.PageStopReason) {
	switch reason {
	case query.PageStopMatches, query.PageStopBytes, query.PageStopDeadline, query.PageStopChunk, query.PageStopComplete:
		m.stops.WithLabelValues(string(reason)).Inc()
	}
}
