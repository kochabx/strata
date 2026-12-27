package mcp

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type aggregateArgs struct {
	filterArgs
	Text          string   `json:"text,omitzero" jsonschema:"Optional case-sensitive literal substring filter before aggregation"`
	Regex         string   `json:"regex,omitzero" jsonschema:"Optional RE2 regular expression filter before aggregation"`
	GroupBy       []string `json:"group_by,omitzero" jsonschema:"JSON field paths (e.g. [\"url\", \"errno\", \"method\"]) or virtual fields ($source, $machine, $file) to group by. Supply either group_by or extract_regex"`
	ExtractRegex  string   `json:"extract_regex,omitzero" jsonschema:"RE2 regex with named capture groups (?P<name>...) for non-JSON text logs. Supply either extract_regex or group_by"`
	TimeBucket    string   `json:"time_bucket,omitzero" jsonschema:"Optional time bucket duration (e.g. 1m, 5m, 15m, 1h, 6h, 1d) to add $time_bucket dimension"`
	TimeField     string   `json:"time_field,omitzero" jsonschema:"JSON timestamp field path (or extract_regex named group) for time_bucket. Required when time_bucket is set unless configured on the source; use read_file to discover field names"`
	TopN          int      `json:"top_n,omitzero"`
	IncludeSample bool     `json:"include_sample,omitzero" jsonschema:"Include one redacted sample line per bucket"`
}

// AggregateContentResult is the aggregate_content tool output.
type AggregateContentResult struct {
	Window          SearchWindow             `json:"window"`
	Keys            []string                 `json:"keys"`
	Buckets         []strata.AggregateBucket `json:"buckets"`
	TotalMatched    int64                    `json:"total_matched"`
	OtherCount      int64                    `json:"other_count"`
	GroupsTruncated bool                     `json:"groups_truncated"`
	Stats           strata.QueryStats        `json:"stats"`
	Cursor          *string                  `json:"cursor"`
	Coverage        string                   `json:"coverage"`
	Issues          []SearchIssue            `json:"issues"`
}

func (t *tools) registerAggregateTool(server *mcpsdk.Server, onlineOnly bool) {
	schema, err := jsonschema.For[aggregateArgs](nil)
	if err != nil {
		panic(err)
	}
	sinceDesc := ""
	if onlineOnly {
		sinceDesc = "Optional start of the aggregation window: lookback (e.g. 24h, 7d) or RFC 3339 timestamp with timezone"
	}
	configureFilterSchema(schema, onlineOnly, true, sinceDesc)
	setIntBounds(schema, "top_n", 1, strata.MaxTopNLimit)
	if prop, ok := schema.Properties["top_n"]; ok {
		prop.Description = fmt.Sprintf("Maximum number of top groups to return by count, 1 to %d (default %d)", strata.MaxTopNLimit, strata.DefaultTopN)
	}
	desc := "Count and rank matching lines server-side across live and archived files (Top-N, distributions, time trends). Supports group_by (JSON fields or $source/$machine/$file), extract_regex, time_bucket, and include_sample."
	if onlineOnly {
		desc = "Count and rank matching lines server-side across live files (Top-N, distributions, time trends). Supports group_by (JSON fields or $source/$machine/$file), extract_regex, time_bucket, and include_sample."
	}
	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        toolAggregateContent,
		Description: desc,
		InputSchema: schema,
		Annotations: &mcpsdk.ToolAnnotations{
			ReadOnlyHint:   true,
			IdempotentHint: true,
			OpenWorldHint:  new(false),
		},
	}, func(ctx context.Context, req *mcpsdk.CallToolRequest, args aggregateArgs) (*mcpsdk.CallToolResult, AggregateContentResult, error) {
		var result AggregateContentResult
		scope, filter, err := args.filter(!onlineOnly)
		if err != nil {
			return nil, result, sanitizeError(err)
		}
		principal := t.principal(ctx)
		if err := principal.CheckSource(filter.SourceName); err != nil {
			return nil, result, sanitizeError(err)
		}
		token, err := decodeToolCursor(args.Cursor)
		if err != nil {
			return nil, result, sanitizeError(err)
		}
		var aggRes query.AggregateResult
		err = t.run(ctx, func(ctx context.Context) error {
			var err error
			aggRes, err = t.reader.Aggregate(strata.WithPrincipal(ctx, principal), query.AggregateRequest{
				Scope:  scope,
				Filter: filter,
				Text:   args.Text,
				Regex:  args.Regex,
				Spec: strata.AggregateSpec{
					GroupBy:       args.GroupBy,
					ExtractRegex:  args.ExtractRegex,
					TimeBucket:    args.TimeBucket,
					TimeField:     args.TimeField,
					TopN:          args.TopN,
					IncludeSample: args.IncludeSample,
				},
				Cursor:     token.Position,
				OnProgress: progressReporter(ctx, req),
			})
			return err
		})
		if err != nil {
			return nil, result, sanitizeError(err)
		}
		issues := appendPriorGap(fileListIssues(aggRes.Warnings), token.Partial)
		coverage := coverageOf(issues)
		keys := aggRes.Keys
		if keys == nil {
			keys = []string{}
		}
		buckets := aggRes.Buckets
		if buckets == nil {
			buckets = []strata.AggregateBucket{}
		}
		result = AggregateContentResult{
			Window:          searchWindow(aggRes.Window),
			Keys:            keys,
			Buckets:         buckets,
			TotalMatched:    aggRes.TotalMatched,
			OtherCount:      aggRes.OtherCount,
			GroupsTruncated: aggRes.GroupsTruncated,
			Stats:           aggRes.Stats,
			Cursor:          pageCursor(aggRes.NextCursor, coverage),
			Coverage:        coverage,
			Issues:          issues,
		}
		result, err = t.fitAggregateResult(result)
		if err != nil {
			return nil, AggregateContentResult{}, sanitizeError(err)
		}
		return nil, result, nil
	})
}

func (t *tools) fitAggregateResult(result AggregateContentResult) (AggregateContentResult, error) {
	fits, err := t.fitsFileResult(result)
	if err != nil || fits {
		return result, err
	}
	if t.opts.Metrics != nil {
		t.opts.Metrics.trims.WithLabelValues(toolAggregateContent).Inc()
	}

	buckets := slices.Clone(result.Buckets)
	result.Buckets = buckets

	for {
		shrank := false
		for i := range buckets {
			if buckets[i].Sample != "" {
				buckets[i].Sample = halveText(buckets[i].Sample)
				shrank = true
			}
		}
		if !shrank {
			break
		}
		fits, err = t.fitsFileResult(result)
		if err != nil || fits {
			return result, err
		}
	}

	baseOther := result.OtherCount
	baseTruncated := result.GroupsTruncated
	// Precompute suffix sums so dropping buckets[n:] is O(1), then binary search.
	suffix := make([]int64, len(buckets)+1)
	for i := len(buckets) - 1; i >= 0; i-- {
		suffix[i] = suffix[i+1] + buckets[i].Count
	}
	lo, hi, best := 0, len(buckets)-1, -1
	for lo <= hi {
		mid := lo + (hi-lo)/2
		result.Buckets = buckets[:mid]
		result.OtherCount = baseOther + suffix[mid]
		result.GroupsTruncated = baseTruncated || mid < len(buckets)
		fits, err = t.fitsFileResult(result)
		if err != nil {
			return AggregateContentResult{}, err
		}
		if fits {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	if best >= 0 {
		result.Buckets = buckets[:best]
		result.OtherCount = baseOther + suffix[best]
		result.GroupsTruncated = baseTruncated || best < len(buckets)
		return result, nil
	}
	return AggregateContentResult{}, fmt.Errorf("%w: aggregation output exceeds the result budget", strata.ErrInvalidInput)
}
