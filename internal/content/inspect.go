package content

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"strings"
)

const maxInspectSampleLen = 120

// FieldSummary describes one top-level JSON field observed in a sample.
type FieldSummary struct {
	Name    string   `json:"name"`
	Types   []string `json:"types"`
	Present int      `json:"present"`
	Sample  string   `json:"sample,omitzero"`
}

// TimeCandidate describes a field that looks like a timestamp in sampled lines.
type TimeCandidate struct {
	Field   string `json:"field"`
	Layout  string `json:"layout"`
	Sample  string `json:"sample"`
	Matches int    `json:"matches"`
}

// SchemaSummary summarizes the structure and timestamp candidates of sampled lines.
type SchemaSummary struct {
	Format         string          `json:"format"`
	SampledLines   int             `json:"sampled_lines"`
	JSONLines      int             `json:"json_lines"`
	Fields         []FieldSummary  `json:"fields"`
	TimeCandidates []TimeCandidate `json:"time_candidates"`
}

// InspectSample inspects a small cold-path sample of log lines to summarize
// JSON fields and candidate timestamp fields.
func InspectSample(lines []string) SchemaSummary {
	summary := SchemaSummary{
		SampledLines:   len(lines),
		Fields:         []FieldSummary{},
		TimeCandidates: []TimeCandidate{},
	}
	if len(lines) == 0 {
		summary.Format = "empty"
		return summary
	}

	type fieldAcc struct {
		types   map[string]struct{}
		present int
		sample  string
	}
	type timeAcc struct {
		layout  string
		sample  string
		matches int
	}

	fields := make(map[string]*fieldAcc)
	candidates := make(map[string]*timeAcc)

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "{") {
			continue
		}
		dec := jsontext.NewDecoder(strings.NewReader(trimmed))
		tok, err := dec.ReadToken()
		if err != nil || tok.Kind() != '{' {
			continue
		}
		parsedLine := make(map[string]struct {
			typ string
			raw string
			str string
		})
		valid := true
		for dec.PeekKind() != '}' {
			keyTok, err := dec.ReadToken()
			if err != nil || keyTok.Kind() != '"' {
				valid = false
				break
			}
			key := keyTok.String()
			kind := dec.PeekKind()
			val, err := dec.ReadValue()
			if err != nil {
				valid = false
				break
			}
			typ := jsonKindName(kind)
			raw := string(val)
			str := raw
			if kind == '"' {
				var unquoted string
				if err := json.Unmarshal(val, &unquoted); err == nil {
					str = unquoted
				}
			}
			parsedLine[key] = struct {
				typ string
				raw string
				str string
			}{typ: typ, raw: raw, str: str}
		}
		if !valid {
			continue
		}
		if _, err := dec.ReadToken(); err != nil {
			continue
		}
		summary.JSONLines++
		for key, item := range parsedLine {
			acc := fields[key]
			if acc == nil {
				acc = &fieldAcc{types: make(map[string]struct{})}
				fields[key] = acc
			}
			acc.types[item.typ] = struct{}{}
			acc.present++
			if acc.sample == "" && item.typ != "null" {
				acc.sample = truncateInspectSample(item.str)
			}

			switch item.typ {
			case "string":
				if _, layout, ok := parseFormattedTimestamp(item.str); ok {
					ta := candidates[key]
					if ta == nil {
						ta = &timeAcc{layout: layout, sample: truncateInspectSample(item.str)}
						candidates[key] = ta
					}
					ta.matches++
				}
			case "number":
				if isCommonUnixTimeKey(key) {
					if _, ok := parseTimestamp(item.raw); ok {
						ta := candidates[key]
						if ta == nil {
							ta = &timeAcc{layout: "unix", sample: item.raw}
							candidates[key] = ta
						}
						ta.matches++
					}
				}
			}
		}
	}

	switch {
	case summary.JSONLines == 0:
		summary.Format = "plain"
	case summary.JSONLines == summary.SampledLines:
		summary.Format = "json"
	default:
		summary.Format = "mixed"
	}

	for name, acc := range fields {
		types := make([]string, 0, len(acc.types))
		for t := range acc.types {
			types = append(types, t)
		}
		slices.Sort(types)
		summary.Fields = append(summary.Fields, FieldSummary{
			Name:    name,
			Types:   types,
			Present: acc.present,
			Sample:  acc.sample,
		})
	}
	slices.SortFunc(summary.Fields, func(a, b FieldSummary) int {
		if c := cmp.Compare(b.Present, a.Present); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})

	for name, ta := range candidates {
		summary.TimeCandidates = append(summary.TimeCandidates, TimeCandidate{
			Field:   name,
			Layout:  ta.layout,
			Sample:  ta.sample,
			Matches: ta.matches,
		})
	}
	slices.SortFunc(summary.TimeCandidates, func(a, b TimeCandidate) int {
		if c := cmp.Compare(b.Matches, a.Matches); c != 0 {
			return c
		}
		return cmp.Compare(a.Field, b.Field)
	})

	return summary
}

func jsonKindName(kind jsontext.Kind) string {
	switch kind {
	case '"':
		return "string"
	case '0':
		return "number"
	case 't', 'f':
		return "boolean"
	case 'n':
		return "null"
	case '{':
		return "object"
	case '[':
		return "array"
	default:
		return "unknown"
	}
}

func isCommonUnixTimeKey(key string) bool {
	switch strings.ToLower(key) {
	case "ts", "timestamp", "time", "created_at", "updated_at":
		return true
	default:
		return false
	}
}

func truncateInspectSample(s string) string {
	if len(s) <= maxInspectSampleLen {
		return s
	}
	return s[:maxInspectSampleLen] + "..."
}
