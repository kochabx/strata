package content

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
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
	out, status := projectJSONStatus(line, fields)
	return out, status != jsonParseFailed
}

func projectJSONStatus(line string, fields []string) (map[string]any, jsonParseStatus) {
	trimmed := strings.TrimSpace(line)
	idx := strings.IndexByte(trimmed, '{')
	if len(fields) == 0 || idx < 0 {
		return nil, jsonParseFailed
	}
	tree := buildFieldTree(fields)
	dec := jsontext.NewDecoder(strings.NewReader(trimmed[idx:]))
	out := make(map[string]any, len(fields))
	err := projectObject(dec, tree, out, nil, "")
	if err == nil {
		return out, jsonParseComplete
	}
	if len(out) > 0 {
		return out, jsonParsePartial
	}
	return nil, jsonParseFailed
}

func projectJSONWithRedactor(out, rawText string, fields []string, redactor *Redactor, source string) (map[string]any, bool) {
	projected, status := projectJSONStatus(out, fields)
	if status != jsonParseComplete && redactor != nil && rawText != "" && rawText != out {
		rawOut, rawStatus := projectJSONRedactedStatus(rawText, fields, redactor, source)
		if rawStatus > status || (rawStatus == status && len(rawOut) > len(projected)) {
			return rawOut, rawStatus != jsonParseFailed
		}
	}
	return projected, status != jsonParseFailed
}

func projectJSONRedactedStatus(line string, fields []string, redactor *Redactor, source string) (map[string]any, jsonParseStatus) {
	trimmed := strings.TrimSpace(line)
	idx := strings.IndexByte(trimmed, '{')
	if len(fields) == 0 || idx < 0 {
		return nil, jsonParseFailed
	}
	tree := buildFieldTree(fields)
	dec := jsontext.NewDecoder(strings.NewReader(trimmed[idx:]))
	out := make(map[string]any, len(fields))
	err := projectObject(dec, tree, out, redactor, source)
	if err == nil {
		return out, jsonParseComplete
	}
	if len(out) > 0 {
		return out, jsonParsePartial
	}
	return nil, jsonParseFailed
}

func projectObject(dec *jsontext.Decoder, node *fieldNode, out map[string]any, redactor *Redactor, source string) error {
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
			decoded, err := decodeProjectedValue(val, key, redactor, source)
			if err != nil {
				return err
			}
			out[key] = decoded
			continue
		}
		if len(child.children) > 0 && dec.PeekKind() == '{' {
			sub := make(map[string]any, len(child.children))
			if err := projectObject(dec, child, sub, redactor, source); err != nil {
				if len(sub) > 0 {
					out[key] = sub
				}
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
			decoded, err := decodeProjectedValue(val, key, redactor, source)
			if err != nil {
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

func decodeProjectedValue(val jsontext.Value, key string, redactor *Redactor, source string) (any, error) {
	if redactor == nil {
		var decoded any
		if err := json.Unmarshal(val, &decoded); err != nil {
			return nil, err
		}
		return decoded, nil
	}
	prefix := strconv.Quote(key) + ":"
	snippet := prefix + string(val)
	redacted := redactor.Output(source, snippet)
	if redacted == snippet {
		var decoded any
		if err := json.Unmarshal(val, &decoded); err != nil {
			return nil, err
		}
		return decoded, nil
	}
	if strings.HasPrefix(redacted, prefix) {
		rest := strings.TrimSpace(redacted[len(prefix):])
		var decoded any
		if err := json.Unmarshal([]byte(rest), &decoded); err == nil {
			return decoded, nil
		}
		return rest, nil
	}
	var decoded any
	if err := json.Unmarshal(val, &decoded); err == nil {
		if s, ok := decoded.(string); ok {
			return redactor.Output(source, s), nil
		}
	}
	return redactor.Output(source, string(val)), nil
}

type jsonParseStatus int

const (
	jsonParseFailed jsonParseStatus = iota
	jsonParsePartial
	jsonParseComplete
)

type rawJSONField struct {
	leafKey  string
	rawValue string
	strValue string
}

// Extractor extracts grouping dimensions from matching log lines.
type Extractor struct {
	keys       []string
	groupBy    []string
	re         *regexp.Regexp
	namedIdx   []int
	timeBucket time.Duration
	timeField  string
	timeLayout string
	needsJSON  bool
	fieldTree  *fieldNode
	timeTree   *fieldNode
	bySource   map[string]*Extractor
}

// AggregateKeys validates the grouping and time_bucket parts of spec and
// returns the ordered dimension names without requiring time_field.
func AggregateKeys(spec strata.AggregateSpec) ([]string, error) {
	ext, err := compileBaseExtractor(spec, strings.TrimSpace(spec.TimeField), "")
	if err != nil {
		return nil, err
	}
	return ext.keys, nil
}

// CompileExtractor validates spec and builds a reusable line Extractor.
func CompileExtractor(spec strata.AggregateSpec) (*Extractor, error) {
	return CompileExtractorWithSources(spec, nil)
}

// CompileExtractorWithSources validates spec and builds a reusable line Extractor,
// resolving per-source time schemas when spec.TimeField is empty.
func CompileExtractorWithSources(spec strata.AggregateSpec, sourceTime map[string]strata.TimeConfig) (*Extractor, error) {
	timeField := strings.TrimSpace(spec.TimeField)
	ext, err := compileBaseExtractor(spec, timeField, "")
	if err != nil {
		return nil, err
	}
	if ext.timeBucket > 0 && timeField == "" {
		var valid map[string]strata.TimeConfig
		for src, tc := range sourceTime {
			if field := strings.TrimSpace(tc.Field); field != "" {
				if valid == nil {
					valid = make(map[string]strata.TimeConfig)
				}
				valid[src] = strata.TimeConfig{
					Field:  field,
					Layout: strings.TrimSpace(tc.Layout),
				}
			}
		}
		if len(valid) == 0 {
			return nil, fmt.Errorf("%w: time_bucket requires time_field (specify time_field or configure time.field on the source)", strata.ErrInvalidInput)
		}
		ext.bySource = make(map[string]*Extractor, len(valid))
		for src, tc := range valid {
			sub, err := compileBaseExtractor(spec, tc.Field, tc.Layout)
			if err != nil {
				return nil, err
			}
			ext.bySource[src] = sub
		}
	}
	return ext, nil
}

func compileBaseExtractor(spec strata.AggregateSpec, timeField, timeLayout string) (*Extractor, error) {
	hasGroup := len(spec.GroupBy) > 0
	hasRegex := strings.TrimSpace(spec.ExtractRegex) != ""
	if hasGroup == hasRegex {
		return nil, fmt.Errorf("%w: exactly one of group_by or extract_regex is required", strata.ErrInvalidInput)
	}
	if len(spec.GroupBy) > strata.MaxGroupByFields {
		return nil, fmt.Errorf("%w: group_by supports at most %d fields", strata.ErrInvalidInput, strata.MaxGroupByFields)
	}

	ext := &Extractor{
		timeField:  timeField,
		timeLayout: timeLayout,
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
		jsonWanted := make([]string, 0, len(spec.GroupBy)+1)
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
				jsonWanted = append(jsonWanted, f)
			}
		}
		if ext.timeField != "" {
			ext.needsJSON = true
			jsonWanted = append(jsonWanted, ext.timeField)
		}
		if len(jsonWanted) > 0 {
			ext.fieldTree = buildFieldTree(jsonWanted)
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
		if ext.timeBucket > 0 && ext.timeField != "" {
			ext.timeTree = buildFieldTree([]string{ext.timeField})
		}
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
	return e.extractWithRedactor(line, line, meta, nil, "")
}

func (e *Extractor) extractWithRedactor(out, rawText string, meta ExtractMeta, redactor *Redactor, source string) ([]string, bool) {
	if e.bySource != nil {
		if sub := e.bySource[meta.Source]; sub != nil {
			return sub.extractWithRedactor(out, rawText, meta, redactor, source)
		}
	}
	values := make([]string, len(e.keys))
	if e.re != nil {
		m := e.re.FindStringSubmatch(out)
		if m == nil {
			return nil, false
		}
		for i, idx := range e.namedIdx {
			values[i] = m[idx]
		}
		if e.timeBucket > 0 && e.timeField != "" {
			var bucket string
			for i := range e.namedIdx {
				if e.keys[i] == e.timeField {
					if t, ok := parseTimestampWithLayout(values[i], e.timeLayout); ok {
						bucket = t.UTC().Truncate(e.timeBucket).Format(time.RFC3339)
					}
					break
				}
			}
			if bucket == "" && e.timeTree != nil && (strings.IndexByte(out, '{') >= 0 || (redactor != nil && strings.IndexByte(rawText, '{') >= 0)) {
				jsonFields, _ := e.extractFieldsWithFallback(out, rawText, e.timeTree, redactor, source)
				bucket = e.extractTimeBucket(jsonFields)
			}
			values[len(values)-1] = bucket
		}
		return values, true
	}

	var jsonFields map[string]string
	if e.needsJSON {
		var status jsonParseStatus
		jsonFields, status = e.extractFieldsWithFallback(out, rawText, e.fieldTree, redactor, source)
		if status == jsonParseFailed {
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
		values[len(values)-1] = e.extractTimeBucket(jsonFields)
	}
	return values, true
}

func (e *Extractor) extractFieldsWithFallback(out, rawText string, tree *fieldNode, redactor *Redactor, source string) (map[string]string, jsonParseStatus) {
	jsonFields, status := extractJSONStringsWithTree(out, tree)
	if status != jsonParseComplete && redactor != nil && rawText != "" && rawText != out {
		rawFields, rawStatus := extractJSONRawWithTree(rawText, tree)
		if rawStatus > status || (rawStatus == status && len(rawFields) > len(jsonFields)) {
			redacted := make(map[string]string, len(rawFields))
			for k, rf := range rawFields {
				redacted[k] = redactJSONField(redactor, source, rf.leafKey, rf.rawValue, rf.strValue)
			}
			return redacted, rawStatus
		}
	}
	return jsonFields, status
}

func redactJSONField(redactor *Redactor, source, leafKey, rawVal, strVal string) string {
	if redactor == nil {
		return strVal
	}
	prefix := strconv.Quote(leafKey) + ":"
	snippet := prefix + rawVal
	redacted := redactor.Output(source, snippet)
	if redacted == snippet {
		return strVal
	}
	if strings.HasPrefix(redacted, prefix) {
		rest := strings.TrimSpace(redacted[len(prefix):])
		if len(rest) >= 2 && rest[0] == '"' && rest[len(rest)-1] == '"' {
			if unquoted, err := strconv.Unquote(rest); err == nil {
				return unquoted
			}
			return rest[1 : len(rest)-1]
		}
		return rest
	}
	return redactor.Output(source, strVal)
}

func (e *Extractor) extractTimeBucket(jsonFields map[string]string) string {
	if e.timeField == "" || jsonFields == nil {
		return ""
	}
	raw := jsonFields[e.timeField]
	if raw == "" {
		return ""
	}
	t, ok := parseTimestampWithLayout(raw, e.timeLayout)
	if !ok {
		return ""
	}
	return t.UTC().Truncate(e.timeBucket).Format(time.RFC3339)
}

var extraTimestampLayouts = []string{
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999-0700",
	"2006-01-02 15:04:05.999999999-0700",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006/01/02 15:04:05.999999999Z07:00",
	"2006/01/02 15:04:05.999999999",
	"02/Jan/2006:15:04:05 -0700",
	time.RFC1123Z,
	time.RFC1123,
}

func parseTimestampWithLayout(raw, layout string) (time.Time, bool) {
	if layout != "" {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, true
		}
	}
	return parseTimestamp(raw)
}

func parseFormattedTimestamp(raw string) (time.Time, string, bool) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t, time.RFC3339Nano, true
	}
	for _, layout := range extraTimestampLayouts {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, layout, true
		}
	}
	return time.Time{}, "", false
}

func parseTimestamp(raw string) (time.Time, bool) {
	if t, _, ok := parseFormattedTimestamp(raw); ok {
		return t, true
	}
	if v, err := strconv.ParseInt(raw, 10, 64); err == nil && v > 1_000_000_000 {
		switch {
		case v >= 1_000_000_000_000_000_000:
			return time.Unix(0, v), true
		case v >= 1_000_000_000_000_000:
			return time.UnixMicro(v), true
		case v >= 1_000_000_000_000:
			return time.UnixMilli(v), true
		default:
			return time.Unix(v, 0), true
		}
	}
	if f, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f > 1_000_000_000 && f < 10_000_000_000 {
		sec := int64(f)
		nsec := int64((f - float64(sec)) * 1e9)
		return time.Unix(sec, nsec), true
	}
	return time.Time{}, false
}

func extractJSONStringsWithTree(line string, tree *fieldNode) (map[string]string, jsonParseStatus) {
	trimmed := strings.TrimSpace(line)
	idx := strings.IndexByte(trimmed, '{')
	if idx < 0 {
		return nil, jsonParseFailed
	}
	dec := jsontext.NewDecoder(strings.NewReader(trimmed[idx:]))
	out := make(map[string]string)
	err := extractObjectWith(dec, tree, "", false, func(fullKey, _, _, strVal string) {
		out[fullKey] = strVal
	})
	if err == nil {
		return out, jsonParseComplete
	}
	if len(out) > 0 {
		return out, jsonParsePartial
	}
	return nil, jsonParseFailed
}

func extractJSONRawWithTree(line string, tree *fieldNode) (map[string]rawJSONField, jsonParseStatus) {
	trimmed := strings.TrimSpace(line)
	idx := strings.IndexByte(trimmed, '{')
	if idx < 0 {
		return nil, jsonParseFailed
	}
	dec := jsontext.NewDecoder(strings.NewReader(trimmed[idx:]))
	out := make(map[string]rawJSONField)
	err := extractObjectWith(dec, tree, "", true, func(fullKey, leafKey, rawVal, strVal string) {
		out[fullKey] = rawJSONField{
			leafKey:  leafKey,
			rawValue: rawVal,
			strValue: strVal,
		}
	})
	if err == nil {
		return out, jsonParseComplete
	}
	if len(out) > 0 {
		return out, jsonParsePartial
	}
	return nil, jsonParseFailed
}

func extractObjectWith(
	dec *jsontext.Decoder,
	node *fieldNode,
	prefix string,
	wantRaw bool,
	emit func(fullKey, leafKey, rawVal, strVal string),
) error {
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
		var child *fieldNode
		if node != nil {
			child = node.children[key]
		}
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
			if err := extractObjectWith(dec, child, fullKey, wantRaw, emit); err != nil {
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
				s := string(val)
				emit(fullKey, key, s, s)
				continue
			}
			var rawVal, strVal string
			if wantRaw {
				val, err := dec.ReadValue()
				if err != nil {
					return err
				}
				rawVal = string(val)
				strVal = rawValueToString(val, kind)
			} else {
				valTok, err := dec.ReadToken()
				if err != nil {
					return err
				}
				strVal = tokenAsString(valTok)
			}
			emit(fullKey, key, rawVal, strVal)
			continue
		}
		if err := dec.SkipValue(); err != nil {
			return err
		}
	}
	_, err = dec.ReadToken() // '}'
	return err
}

func rawValueToString(val jsontext.Value, kind jsontext.Kind) string {
	switch kind {
	case '"':
		var s string
		if err := json.Unmarshal(val, &s); err == nil {
			return s
		}
		return string(val)
	case 'n':
		return ""
	default:
		return string(val)
	}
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
