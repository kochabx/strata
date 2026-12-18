package strata

import "time"

// TextLine is one numbered line of text.
type TextLine struct {
	Number    int64  `json:"line"`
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
type ScanResult struct {
	Hits    []Match       `json:"hits"`
	More    bool          `json:"more,omitzero"`
	Next    *ScanPosition `json:"next,omitzero"`
	Scanned int64         `json:"scanned_bytes"`
}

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
	Source     string       `json:"source"`
	Name       string       `json:"name"`
	Text       string       `json:"text,omitzero"`
	Regex      string       `json:"regex,omitzero"`
	Before     int          `json:"before_lines,omitzero"`
	After      int          `json:"after_lines,omitzero"`
	MaxMatches int          `json:"max_matches,omitzero"`
	MaxBytes   int64        `json:"max_bytes,omitzero"`
	TimeoutMS  int64        `json:"timeout_ms,omitzero"` // scan slice deadline
	Start      ScanPosition `json:"start"`
	Redact     []RedactRule `json:"redact,omitzero"`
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
	TimeRange TimeRange
	Source    string `json:"source,omitzero"`
	Name      string `json:"name,omitzero"`
	Contains  string `json:"contains,omitzero"`
}

// NodeWarning reports a node that did not answer; results from other nodes
// and the archive are still returned.
type NodeWarning struct {
	IncompleteFileList bool   `json:"incomplete_file_list,omitzero"`
	MachineID          string `json:"machine_id"`
	Error              string `json:"error"`
}
