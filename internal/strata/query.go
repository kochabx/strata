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

func LocalFileCursor(source, name string) string {
	return source + FileCursorSeparator + name
}

func CutFileCursor(cursor string) (string, string, bool) {
	return strings.Cut(cursor, FileCursorSeparator)
}

// Location tells whether a file is read from a node's local disk or from the archive.
type Location string

const (
	LocationLocal    Location = "local"
	LocationArchived Location = "archived"
)

// Scope selects which locations a query covers.
type Scope string

const (
	ScopeAll      Scope = "all"
	ScopeLocal    Scope = "local"
	ScopeArchived Scope = "archived"
)

// ParseScope accepts "", all, local or archived; empty means all.
func ParseScope(value string) (Scope, error) {
	switch Scope(value) {
	case "":
		return ScopeAll, nil
	case ScopeAll, ScopeLocal, ScopeArchived:
		return Scope(value), nil
	}
	return "", fmt.Errorf("%w: scope must be all, local or archived", ErrInvalidInput)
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

// Match is a matching line with optional context lines.
type Match struct {
	Line      int64      `json:"line"`
	Text      string     `json:"text"`
	Truncated bool       `json:"truncated,omitzero"`
	Before    []TextLine `json:"before,omitzero"`
	After     []TextLine `json:"after,omitzero"`
}

// ScanPosition is a resumable scan point: the decompressed byte offset of a
// line start and that line's number.
type ScanPosition struct {
	Offset int64 `json:"offset"`
	Line   int64 `json:"line"`
}

// ScanResult is one bounded scan slice of one file. Next is set when the scan
// stopped early (match limit or budget); scanning from Next has no gaps.
type ScanSummary struct {
	Count     int
	FirstLine int64
	LastLine  int64
}

type ScanResult struct {
	Summary *ScanSummary  `json:"summary,omitzero"`
	Hits    []Match       `json:"hits"`
	More    bool          `json:"more,omitzero"`
	Next    *ScanPosition `json:"next,omitzero"`
	Scanned int64         `json:"scanned_bytes"`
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

// FileInfo describes a searchable file, local or archived.
type FileInfo struct {
	Location     Location  `json:"location"`
	MachineID    string    `json:"machine_id"`
	Source       string    `json:"source"`
	Name         string    `json:"name"`
	DisplayGroup string    `json:"group,omitzero"`
	Size         int64     `json:"size"`
	ModifyTime   time.Time `json:"modify_time,omitzero"`
	BirthTime    int64     `json:"birth_time,omitzero"`
	ID           int64     `json:"id,omitzero"` // archive ID; zero for local files
	Fingerprint  string    `json:"fingerprint,omitzero"`
	ObjectKey    string    `json:"-"`
	ObjectSize   int64     `json:"-"`
	Compressed   bool      `json:"compressed,omitzero"`
	Seekable     bool      `json:"seekable,omitzero"`
}

// LocalScanRequest asks an agent to scan one of its local files.
type LocalScanRequest struct {
	SummaryOnly     bool         `json:"summary_only,omitzero"`
	SkipThroughLine int64        `json:"skip_through_line,omitzero"`
	Source          string       `json:"source"`
	Name            string       `json:"name"`
	Text            string       `json:"text,omitzero"`
	Regex           string       `json:"regex,omitzero"`
	Before          int          `json:"before_lines,omitzero"`
	After           int          `json:"after_lines,omitzero"`
	MaxMatches      int          `json:"max_matches,omitzero"`
	MaxBytes        int64        `json:"max_bytes,omitzero"`
	TimeoutMS       int64        `json:"timeout_ms,omitzero"` // scan slice deadline
	Start           ScanPosition `json:"start"`
	Redact          []RedactRule `json:"redact,omitzero"`
}

// LocalReadRequest asks an agent for a line range or the tail of a local file.
type LocalReadRequest struct {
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

// LocalFilesRequest filters an agent's local file listing.
type LocalFilesRequest struct {
	IncludeFingerprint bool
	TrackSnapshot      bool   // use a stable listing even when no page limit was supplied
	Snapshot           string // expected version of the source named by After
	AfterMachine       string // server-side lower bound for Agent fan-out
	After              string // exclusive source and name key on AfterMachine
	Limit              int
	TimeRange          TimeRange
	Source             string `json:"source,omitzero"`
	Name               string `json:"name,omitzero"`
	Contains           string `json:"contains,omitzero"`
}

// LocalFileListing is the result from one Agent. Versions are keyed by source.
type LocalFileListing struct {
	Files     []FileInfo
	Snapshots map[string]string
}

// NodeFileListing combines Agent results. Snapshot versions are scoped to
// each machine and source, independently of the number of files returned.
type NodeFileListing struct {
	Files     []FileInfo
	Snapshots map[string]map[string]string
	Warnings  []NodeWarning
}

func (r NodeFileListing) SnapshotOf(f FileInfo) string {
	return r.Snapshots[f.MachineID][f.Source]
}

// NodeWarning reports a node that did not answer; results from other nodes
// and the archive are still returned.
type NodeWarning struct {
	IncompleteFileList bool   `json:"incomplete_file_list,omitzero"`
	MachineID          string `json:"machine_id"`
	Error              string `json:"error"`
}
