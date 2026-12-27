package strata

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// AgentDNSTargetPrefix selects DNS expansion of a configured agent endpoint.
const AgentDNSTargetPrefix = "dns:///"

// FileCursorSeparator delimits components of the existing online file cursor.
const FileCursorSeparator = "\x00"

func LiveFileCursor(source, name string) string {
	return source + FileCursorSeparator + name
}

func CutFileCursor(cursor string) (string, string, bool) {
	return strings.Cut(cursor, FileCursorSeparator)
}

// Location tells whether a file is read from a live node or from the archive.
type Location string

const (
	LocationLive     Location = "live"
	LocationArchived Location = "archived"
)

// Scope selects which locations a query covers.
type Scope string

const (
	ScopeAll      Scope = "all"
	ScopeLive     Scope = "live"
	ScopeArchived Scope = "archived"
)

// ParseScope accepts "", all, live or archived; empty means all.
func ParseScope(value string) (Scope, error) {
	switch Scope(value) {
	case "":
		return ScopeAll, nil
	case ScopeAll, ScopeLive, ScopeArchived:
		return Scope(value), nil
	}
	return "", fmt.Errorf("%w: scope must be all, live or archived", ErrInvalidInput)
}

// Includes reports whether the scope covers a location.
func (s Scope) Includes(location Location) bool {
	return s == "" || s == ScopeAll || string(s) == string(location)
}

// NodeLease is an agent's registration in the cluster.
type NodeLease struct {
	MachineID    string    `json:"machine_id"`
	InstanceID   string    `json:"instance_id"`
	AdvertiseURL string    `json:"advertise_url"`
	Sources      []string  `json:"sources"`
	Version      string    `json:"version,omitzero"`
	LeaseUntil   time.Time `json:"lease_until"`
	UpdatedAt    time.Time `json:"updated_at,omitzero"`
}

// Serves reports whether the node hosts the named source; empty matches all.
func (n NodeLease) Serves(source string) bool {
	if source == "" {
		return true
	}
	return slices.Contains(n.Sources, source)
}

// TextLine is one numbered line of text.
type TextLine struct {
	Number    int64  `json:"line,omitzero"`
	Text      string `json:"text"`
	Truncated bool   `json:"truncated,omitzero"`
}

// Match is a matching line with optional context lines or projected fields.
type Match struct {
	Line      int64          `json:"line"`
	Text      string         `json:"text,omitzero"`
	Fields    map[string]any `json:"fields,omitzero"`
	Truncated bool           `json:"truncated,omitzero"`
	Before    []TextLine     `json:"before,omitzero"`
	After     []TextLine     `json:"after,omitzero"`
}

// QueryStats summarizes scan execution for a search or aggregation call.
type QueryStats struct {
	ScannedFiles    int    `json:"scanned_files"`
	MatchedFiles    int    `json:"matched_files"`
	ScannedBytes    int64  `json:"scanned_bytes"`
	ReturnedMatches int    `json:"returned_matches,omitzero"`
	StopReason      string `json:"stop_reason,omitzero"`
}

const (
	DefaultMaxGroups = 500
	MaxGroupsLimit   = 2000
	DefaultTopN      = 50
	MaxTopNLimit     = 200
	MaxGroupByFields = 5
	MaxProjectFields = 32
)

// AggregateSpec configures server-side grouping and Top-N aggregation.
type AggregateSpec struct {
	GroupBy       []string `json:"group_by,omitzero"`
	ExtractRegex  string   `json:"extract_regex,omitzero"`
	TimeBucket    string   `json:"time_bucket,omitzero"`
	TimeField     string   `json:"time_field,omitzero"`
	MaxGroups     int      `json:"max_groups,omitzero"`
	TopN          int      `json:"top_n,omitzero"`
	IncludeSample bool     `json:"include_sample,omitzero"`
}

// AggregateBucket is one aggregated group with its match and file counts.
type AggregateBucket struct {
	Key    map[string]string `json:"key"`
	Values []string          `json:"-"`
	Count  int64             `json:"count"`
	Files  int               `json:"files"`
	Share  float64           `json:"share"`
	Sample string            `json:"sample,omitzero"`
}

// ScanAggregate holds grouped counts produced by a scan or combine stage.
type ScanAggregate struct {
	Keys            []string          `json:"keys"`
	Buckets         []AggregateBucket `json:"buckets"`
	TotalMatched    int64             `json:"total_matched"`
	OtherCount      int64             `json:"other_count"`
	GroupsTruncated bool              `json:"groups_truncated"`
}

// ScanPosition is a resumable scan point: the decompressed byte offset of a
// line start and that line's number.
type ScanPosition struct {
	Offset int64 `json:"offset"`
	Line   int64 `json:"line"`
}

// ScanResult is one bounded scan slice of one file. Next is set when the scan
// stopped early (match limit or budget); scanning from Next has no gaps.
type ScanResult struct {
	FileIdentity string         `json:"-"`
	Aggregate    *ScanAggregate `json:"aggregate,omitzero"`
	Hits         []Match        `json:"hits"`
	More         bool           `json:"more,omitzero"`
	Next         *ScanPosition  `json:"next,omitzero"`
	Scanned      int64          `json:"scanned_bytes"`
}

// Names of the built-in query redaction rules.
const (
	RedactBearer     = "bearer"
	RedactKVSecret   = "kv_secret"
	RedactAWSKey     = "aws_key"
	RedactPrivateKey = "private_key"
)

// RedactRule is a serializable redaction rule; servers send them to agents.
type RedactRule struct {
	Name        string   `json:"name"`
	Pattern     string   `json:"pattern"`
	Replacement string   `json:"replacement,omitzero"`
	KeepPrefix  int      `json:"keep_prefix,omitzero"`
	KeepSuffix  int      `json:"keep_suffix,omitzero"`
	Sources     []string `json:"sources,omitzero"`
	// Searchable lets a literal search match the complete original value;
	// results are masked either way.
	Searchable bool `json:"searchable,omitzero"`
}

// FileInfo describes a searchable file, live or archived.
type FileInfo struct {
	Location     Location  `json:"location"`
	MachineID    string    `json:"machine_id"`
	Source       string    `json:"source"`
	Name         string    `json:"name"`
	DisplayGroup string    `json:"group,omitzero"`
	Size         int64     `json:"size"`
	ModifyTime   time.Time `json:"modify_time,omitzero"`
	BirthTime    int64     `json:"birth_time,omitzero"`
	ID           int64     `json:"id,omitzero"` // archive ID; zero for live files
	Fingerprint  string    `json:"fingerprint,omitzero"`
	ObjectKey    string    `json:"-"`
	ObjectSize   int64     `json:"-"`
	Compressed   bool      `json:"compressed,omitzero"`
	Bloom        []byte    `json:"-"`
}

// NodeScanRequest asks an agent to scan one of its live files.
type NodeScanRequest struct {
	FileIdentity string       `json:"-"`
	Source       string       `json:"source"`
	Name         string       `json:"name"`
	Text         string       `json:"text,omitzero"`
	Regex        string       `json:"regex,omitzero"`
	Before       int          `json:"before_lines,omitzero"`
	After        int          `json:"after_lines,omitzero"`
	MaxMatches   int          `json:"max_matches,omitzero"`
	MaxBytes     int64        `json:"max_bytes,omitzero"`
	TimeoutMS    int64        `json:"timeout_ms,omitzero"` // scan slice deadline
	Start        ScanPosition `json:"start"`
	Redact       []RedactRule `json:"redact,omitzero"`
	Fields       []string     `json:"fields,omitzero"`
}

// NodeAggregateRequest asks an agent to aggregate matching lines across its live files.
type NodeAggregateRequest struct {
	Source              string        `json:"source,omitzero"`
	Name                string        `json:"name,omitzero"`
	Contains            string        `json:"contains,omitzero"`
	TimeRange           TimeRange     `json:"time_range,omitzero"`
	Text                string        `json:"text,omitzero"`
	Regex               string        `json:"regex,omitzero"`
	Redact              []RedactRule  `json:"redact,omitzero"`
	Spec                AggregateSpec `json:"spec"`
	IncludeFingerprints bool          `json:"include_fingerprints,omitzero"`
	MaxBytes            int64         `json:"max_bytes,omitzero"`
	TimeoutMS           int64         `json:"timeout_ms,omitzero"`
	After               string        `json:"after,omitzero"`
	ResumeMachine       string        `json:"-"` // Router-side starting agent for a multi-node continuation.
}

// NodeAggregateResult holds the combined aggregation from one or more agents.
type NodeAggregateResult struct {
	Aggregate    ScanAggregate
	ScannedFiles int
	MatchedFiles int
	ScannedBytes int64
	Fingerprints []ArchiveIdentity
	Next         string
	Warnings     []NodeWarning
	NextMachine  string // Agent that owns Next.
	TimedOut     bool   // The agent RPC timed out before returning a page.
}

// NodeSearchRequest asks an agent to search matching live files newest-first (modify_time DESC).
type NodeSearchRequest struct {
	Source              string
	Name                string
	Contains            string
	TimeRange           TimeRange
	Text                string
	Regex               string
	Before              int
	After               int
	MaxMatches          int
	MaxBytes            int64
	TimeoutMS           int64
	Redact              []RedactRule
	Fields              []string
	Cursor              string
	IncludeFingerprints bool
	ResumeMachine       string
}

// NodeSearchFile holds hits or an error for one file returned by a node batch search.
type NodeSearchFile struct {
	File         FileInfo
	Hits         []Match
	More         bool
	Error        string
	FileIdentity string
	Resume       string
}

// NodeSearchResult holds merged batch search results from one or more agents.
type NodeSearchResult struct {
	Files        []NodeSearchFile
	ScannedFiles int
	MatchedFiles int
	ScannedBytes int64
	Next         string
	Warnings     []NodeWarning
	NextMachine  string
	TimedOut     bool
}

// NodeReadRequest asks an agent for a line range or the tail of a live file.
type NodeReadRequest struct {
	Source string       `json:"source"`
	Name   string       `json:"name"`
	From   int64        `json:"from,omitzero"`
	Count  int          `json:"count,omitzero"`
	Tail   int          `json:"tail,omitzero"`
	Redact []RedactRule `json:"redact,omitzero"`
}

// ReadResult holds lines read from one file.
type ReadResult struct {
	File  FileInfo   `json:"file"`
	Lines []TextLine `json:"lines"`
}

// NodeFilesRequest filters an agent's live file listing.
type NodeFilesRequest struct {
	IncludeFingerprint bool
	AfterMachine       string // server-side lower bound for Agent fan-out
	After              string // exclusive source and name key on AfterMachine
	Limit              int
	TimeRange          TimeRange
	Source             string `json:"source,omitzero"`
	Name               string `json:"name,omitzero"`
	Contains           string `json:"contains,omitzero"`
}

// LiveFileListing is the result from one Agent.
type LiveFileListing struct {
	Files []FileInfo
}

// NodeFileListing combines Agent results.
type NodeFileListing struct {
	Files    []FileInfo
	Warnings []NodeWarning
}

// NodeWarning reports a node that did not answer; results from other nodes
// and the archive are still returned.
type NodeWarning struct {
	IncompleteFileList bool   `json:"incomplete_file_list,omitzero"`
	MachineID          string `json:"machine_id"`
	Error              string `json:"error"`
}
