package strata

import (
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
)

const (
	DefaultFileLimit = 1000
	MaxPageLimit     = 1000
	MaxPatternBytes  = 1024
)

// Query is a list request. Restore consumes criteria without pagination.
type Query struct {
	Filter
	PageRequest
}

// TimeRange selects files by their own time, in Unix seconds: a file matches
// when the span from its creation to its last modification overlaps
// [Start, End). Zero leaves a side open.
type TimeRange struct {
	Start int64
	End   int64
}

// Overlaps reports whether a file created at birth and last modified at
// modify overlaps the range. An unknown birth (zero) is not used to exclude.
func (r TimeRange) Overlaps(birth, modify int64) bool {
	return (r.Start == 0 || max(modify, birth) >= r.Start) && (r.End == 0 || birth < r.End)
}

func (r TimeRange) Validate() error {
	if r.Start < 0 || r.End < 0 {
		return fmt.Errorf("%w: time values must not be negative", ErrInvalidInput)
	}
	if r.End != 0 && r.Start >= r.End {
		return fmt.Errorf("%w: end must be after start", ErrInvalidInput)
	}
	return nil
}

func (q Query) Validate() error {
	if err := q.Filter.Validate(); err != nil {
		return err
	}
	return q.PageRequest.Validate()
}

type Filter struct {
	MachineID    string
	DisplayGroup string
	SourceName   string
	Name         string
	Fingerprint  string
	Contains     string
	Pattern      string
	TimeRange    TimeRange
}

func (c Filter) HasCriteria() bool {
	return c.MachineID != "" ||
		c.DisplayGroup != "" ||
		c.SourceName != "" ||
		c.Name != "" ||
		c.Fingerprint != "" ||
		c.Contains != "" ||
		c.Pattern != "" ||
		c.TimeRange.Start != 0 ||
		c.TimeRange.End != 0
}

func (c Filter) Validate() error {
	if len(c.Pattern) > MaxPatternBytes {
		return fmt.Errorf("%w: pattern exceeds %d bytes", ErrInvalidInput, MaxPatternBytes)
	}
	return c.TimeRange.Validate()
}

// BloomProbe tests that all bits in Mask are set at byte Offset of an archive's
// 4-gram Bloom filter.
type BloomProbe struct {
	Offset int
	Mask   byte
}

type PageRequest struct {
	Limit       int
	Cursor      string
	BloomProbes []BloomProbe
}

func (p PageRequest) Validate() error {
	if p.Limit < 0 {
		return fmt.Errorf("%w: limit must not be negative", ErrInvalidInput)
	}
	if p.Limit > MaxPageLimit {
		return fmt.Errorf("%w: limit exceeds %d", ErrInvalidInput, MaxPageLimit)
	}
	_, err := DecodeCursor(p.Cursor)
	return err
}

func (p PageRequest) EffectiveLimit() int {
	if p.Limit == 0 {
		return DefaultFileLimit
	}
	return p.Limit
}

type Page struct {
	Files      []*File
	NextCursor string
}

type Cursor struct {
	BirthTime int64 `json:"t"`
	ID        int64 `json:"id"`
}

func EncodeCursor(e *File) string {
	data, _ := json.Marshal(Cursor{e.Metadata.BirthTime, e.ID})
	return base64.RawURLEncoding.EncodeToString(data)
}

func DecodeCursor(value string) (*Cursor, error) {
	if value == "" {
		return nil, nil
	}
	if len(value) > 256 {
		return nil, fmt.Errorf("%w: invalid cursor", ErrInvalidInput)
	}
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid cursor", ErrInvalidInput)
	}
	var c Cursor
	if err := json.Unmarshal(data, &c); err != nil || c.ID <= 0 || c.BirthTime < 0 {
		return nil, fmt.Errorf("%w: invalid cursor", ErrInvalidInput)
	}
	return &c, nil
}
