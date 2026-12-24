package content

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// ExtractMeta carries file-level attributes available as virtual group_by
// dimensions ($source, $machine, $file).
type ExtractMeta struct {
	Source  string
	Machine string
	File    string
}

type fieldNode struct {
	exact    bool
	children map[string]*fieldNode
}

func buildFieldTree(fields []string) *fieldNode {
	root := &fieldNode{children: make(map[string]*fieldNode)}
	for _, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		cur := root
		for part := range strings.SplitSeq(f, ".") {
			if cur.children == nil {
				cur.children = make(map[string]*fieldNode)
			}
			next, ok := cur.children[part]
			if !ok {
				next = &fieldNode{}
				cur.children[part] = next
			}
			cur = next
		}
		cur.exact = true
	}
	return root
}

// ProjectJSON extracts only the requested fields (supporting dot-paths such as
// "err.code") from a single-line JSON object in one streaming token pass.
// Returns (nil, false) if line is not a JSON object.
func ProjectJSON(line string, fields []string) (map[string]any, bool) {
	trimmed := strings.TrimSpace(line)
	if len(fields) == 0 || !strings.HasPrefix(trimmed, "{") {
		return nil, false
	}
	tree := buildFieldTree(fields)
	dec := jsontext.NewDecoder(strings.NewReader(trimmed))
	out := make(map[string]any, len(fields))
	if err := projectObject(dec, tree, out); err != nil {
		return nil, false
	}
	return out, true
}

func projectObject(dec *jsontext.Decoder, node *fieldNode, out map[string]any) error {
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != '{' {
		return errors.New("expected json object")
	}
	for dec.PeekKind() != '}' {
		keyTok, err := dec.ReadToken()
		if err != nil || keyTok.Kind() != '"' {
			return errors.New("expected json key")
		}
		key := keyTok.String()
		child := node.children[key]
		if child == nil {
			if err := dec.SkipValue(); err != nil {
				return err
			}
			continue
		}
		if child.exact && len(child.children) == 0 {
			val, err := dec.ReadValue()
			if err != nil {
				return err
			}
			var decoded any
			if err := json.Unmarshal(val, &decoded); err != nil {
				return err
			}
			out[key] = decoded
			continue
		}
		if len(child.children) > 0 && dec.PeekKind() == '{' {
			sub := make(map[string]any, len(child.children))
			if err := projectObject(dec, child, sub); err != nil {
				return err
			}
			if len(sub) > 0 || child.exact {
				out[key] = sub
			}
			continue
		}
		if child.exact {
			val, err := dec.ReadValue()
			if err != nil {
				return err
			}
			var decoded any
			if err := json.Unmarshal(val, &decoded); err != nil {
				return err
			}
			out[key] = decoded
			continue
		}
		if err := dec.SkipValue(); err != nil {
			return err
		}
	}
	_, err = dec.ReadToken() // '}'
	return err
}

// Extractor extracts grouping dimensions from matching log lines.
type Extractor struct {
	keys       []string
	groupBy    []string
	re         *regexp.Regexp
	namedIdx   []int
	timeBucket time.Duration
	timeField  string
	needsJSON  bool
}

// CompileExtractor validates spec and builds a reusable line Extractor.
func CompileExtractor(spec strata.AggregateSpec) (*Extractor, error) {
	hasGroup := len(spec.GroupBy) > 0
	hasRegex := strings.TrimSpace(spec.ExtractRegex) != ""
	if hasGroup == hasRegex {
		return nil, fmt.Errorf("%w: exactly one of group_by or extract_regex is required", strata.ErrInvalidInput)
	}
	if len(spec.GroupBy) > strata.MaxGroupByFields {
		return nil, fmt.Errorf("%w: group_by supports at most %d fields", strata.ErrInvalidInput, strata.MaxGroupByFields)
	}

	ext := &Extractor{
		timeField: strings.TrimSpace(spec.TimeField),
	}
	if tb := strings.TrimSpace(spec.TimeBucket); tb != "" {
		dur, err := parseTimeBucket(tb)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid time_bucket %q: %v", strata.ErrInvalidInput, tb, err)
		}
		ext.timeBucket = dur
	}

	if hasGroup {
		seen := make(map[string]struct{}, len(spec.GroupBy))
		ext.groupBy = make([]string, 0, len(spec.GroupBy))
		ext.keys = make([]string, 0, len(spec.GroupBy)+1)
		for _, raw := range spec.GroupBy {
			f := strings.TrimSpace(raw)
			if f == "" {
				return nil, fmt.Errorf("%w: group_by fields must be non-empty", strata.ErrInvalidInput)
			}
			if _, dup := seen[f]; dup {
				continue
			}
			seen[f] = struct{}{}
			ext.groupBy = append(ext.groupBy, f)
			ext.keys = append(ext.keys, f)
			if !isVirtualField(f) {
				ext.needsJSON = true
			}
		}
		if ext.timeField != "" {
			ext.needsJSON = true
		}
	} else {
		re, err := regexp.Compile(spec.ExtractRegex)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid extract_regex: %v", strata.ErrInvalidInput, err)
		}
		names := re.SubexpNames()
		for i := 1; i < len(names); i++ {
			if names[i] != "" {
				ext.keys = append(ext.keys, names[i])
				ext.namedIdx = append(ext.namedIdx, i)
			}
		}
		if len(ext.namedIdx) == 0 {
			return nil, fmt.Errorf("%w: extract_regex must contain at least one named capture group (?P<name>...)", strata.ErrInvalidInput)
		}
		if len(ext.namedIdx) > strata.MaxGroupByFields {
			return nil, fmt.Errorf("%w: extract_regex supports at most %d named groups", strata.ErrInvalidInput, strata.MaxGroupByFields)
		}
		ext.re = re
	}

	if ext.timeBucket > 0 {
		ext.keys = append(ext.keys, "$time_bucket")
	}
	return ext, nil
}

func isVirtualField(name string) bool {
	return name == "$source" || name == "$machine" || name == "$file"
}

func parseTimeBucket(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "d") {
		days, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err != nil || days <= 0 {
			return 0, errors.New("days must be positive")
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, errors.New("duration must be positive")
	}
	return d, nil
}

// Keys returns the ordered dimension names produced by Extract.
func (e *Extractor) Keys() []string {
	return e.keys
}

// Extract extracts grouping values from line in Keys() order.
// Returns (nil, false) when line does not match the extractor format.
func (e *Extractor) Extract(line string, meta ExtractMeta) ([]string, bool) {
	values := make([]string, len(e.keys))
	if e.re != nil {
		m := e.re.FindStringSubmatch(line)
		if m == nil {
			return nil, false
		}
		for i, idx := range e.namedIdx {
			values[i] = m[idx]
		}
		if e.timeBucket > 0 {
			values[len(values)-1] = e.extractTimeBucket(line, nil)
		}
		return values, true
	}

	var jsonFields map[string]string
	if e.needsJSON || (e.timeBucket > 0 && strings.HasPrefix(strings.TrimSpace(line), "{")) {
		wanted := e.groupBy
		if e.timeBucket > 0 {
			if e.timeField != "" {
				wanted = append(append([]string(nil), e.groupBy...), e.timeField)
			} else {
				wanted = append(append([]string(nil), e.groupBy...), "ts", "timestamp", "time")
			}
		}
		var ok bool
		jsonFields, ok = extractJSONStrings(line, wanted)
		if e.needsJSON && !ok {
			return nil, false
		}
	}

	for i, f := range e.groupBy {
		switch f {
		case "$source":
			values[i] = meta.Source
		case "$machine":
			values[i] = meta.Machine
		case "$file":
			values[i] = meta.File
		default:
			values[i] = jsonFields[f]
		}
	}
	if e.timeBucket > 0 {
		values[len(values)-1] = e.extractTimeBucket(line, jsonFields)
	}
	return values, true
}

func (e *Extractor) extractTimeBucket(line string, jsonFields map[string]string) string {
	var raw string
	if e.timeField != "" && jsonFields != nil {
		raw = jsonFields[e.timeField]
	} else if jsonFields != nil {
		for _, candidate := range []string{"ts", "timestamp", "time"} {
			if v := jsonFields[candidate]; v != "" {
				raw = v
				break
			}
		}
	}
	if raw == "" && e.timeField == "" {
		// Try leading whitespace-delimited timestamp token on plain-text lines.
		if token, _, _ := strings.Cut(strings.TrimSpace(line), " "); token != "" {
			raw = token
		}
	}
	if raw == "" {
		return ""
	}
	t, ok := parseTimestamp(raw)
	if !ok {
		return ""
	}
	return t.UTC().Truncate(e.timeBucket).Format(time.RFC3339)
}

func parseTimestamp(raw string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t, true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t, true
	}
	if sec, err := strconv.ParseInt(raw, 10, 64); err == nil && sec > 1_000_000_000 {
		if sec > 1_000_000_000_000 {
			return time.UnixMilli(sec), true
		}
		return time.Unix(sec, 0), true
	}
	return time.Time{}, false
}

func extractJSONStrings(line string, fields []string) (map[string]string, bool) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "{") {
		return nil, false
	}
	tree := buildFieldTree(fields)
	dec := jsontext.NewDecoder(strings.NewReader(trimmed))
	out := make(map[string]string, len(fields))
	if err := extractObjectStrings(dec, tree, "", out); err != nil {
		return nil, false
	}
	return out, true
}

func extractObjectStrings(dec *jsontext.Decoder, node *fieldNode, prefix string, out map[string]string) error {
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != '{' {
		return errors.New("expected json object")
	}
	for dec.PeekKind() != '}' {
		keyTok, err := dec.ReadToken()
		if err != nil || keyTok.Kind() != '"' {
			return errors.New("expected json key")
		}
		key := keyTok.String()
		child := node.children[key]
		if child == nil {
			if err := dec.SkipValue(); err != nil {
				return err
			}
			continue
		}
		fullKey := key
		if prefix != "" {
			fullKey = prefix + "." + key
		}
		if len(child.children) > 0 && dec.PeekKind() == '{' {
			if err := extractObjectStrings(dec, child, fullKey, out); err != nil {
				return err
			}
			continue
		}
		if child.exact {
			kind := dec.PeekKind()
			if kind == '{' || kind == '[' {
				val, err := dec.ReadValue()
				if err != nil {
					return err
				}
				out[fullKey] = string(val)
				continue
			}
			valTok, err := dec.ReadToken()
			if err != nil {
				return err
			}
			out[fullKey] = tokenAsString(valTok)
			continue
		}
		if err := dec.SkipValue(); err != nil {
			return err
		}
	}
	_, err = dec.ReadToken() // '}'
	return err
}

func tokenAsString(tok jsontext.Token) string {
	switch tok.Kind() {
	case '"':
		return tok.String()
	case 'n':
		return ""
	case 't', 'f':
		return strconv.FormatBool(tok.Bool())
	case '0':
		return tok.String()
	default:
		return tok.String()
	}
}

var _ = io.EOF
