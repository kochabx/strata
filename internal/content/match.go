package content

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Matcher selects exactly one way to match a line.
type Matcher struct {
	Text  string
	Regex string
}

// Query is a compiled Matcher: the line match plus a raw-line pre-filter that
// lets Scan skip most lines without decoding or redacting them.
type Query struct {
	match   func(string) int // offset of the match in the line, or -1
	literal []byte           // text search: the raw line must contain it
	hint    hint             // regex search: required literals, when usable
}

// Literal returns the exact substring for text searches, or nil for regex.
func (q *Query) Literal() []byte {
	if q == nil {
		return nil
	}
	return q.literal
}

// CanBloomPrune reports whether per-frame 4-gram Bloom pruning is sound for
// this query on source (literal >= 4B, or non-folded regex hint with all
// alternative literals >= 4B when no redaction rule can rewrite the source).
func (q *Query) CanBloomPrune(r *Redactor, source string) bool {
	if q == nil {
		return false
	}
	if len(q.literal) >= bloomGram {
		return true
	}
	if q.hint.lits == nil || q.hint.fold || r.hasRewrite(source) {
		return false
	}
	for _, lit := range q.hint.lits {
		if len(lit) < bloomGram {
			return false
		}
	}
	return true
}

// MayMatchBloom reports whether a frame Bloom filter may contain a match for q.
func (q *Query) MayMatchBloom(b *Bloom, r *Redactor, source string) bool {
	if q == nil || b == nil {
		return true
	}
	if len(q.literal) >= bloomGram {
		return b.MayContainLiteral(q.literal)
	}
	if q.CanBloomPrune(r, source) {
		for _, lit := range q.hint.lits {
			if b.MayContainLiteral(lit) {
				return true
			}
		}
		return false
	}
	return true
}

// Compile validates the matcher.
func (m Matcher) Compile() (*Query, error) {
	if m.Regex != "" {
		if m.Text != "" {
			return nil, errors.New("supply either text or regex")
		}
		if len(m.Regex) > 512 || strings.ContainsAny(m.Regex, "\r\n") {
			return nil, errors.New("regex must be a single line of 1 to 512 bytes")
		}
		pattern, err := regexp.Compile(m.Regex)
		if err != nil {
			return nil, fmt.Errorf("invalid regex: %v", err)
		}
		q := &Query{match: func(line string) int {
			if index := pattern.FindStringIndex(line); index != nil {
				return index[0]
			}
			return -1
		}}
		// A literal with a mask character could appear only after masking.
		if h := newHint(m.Regex); h.lits != nil && h.avoids(maskChars) {
			q.hint = h
		}
		return q, nil
	}
	if strings.TrimSpace(m.Text) == "" || len(m.Text) > 512 || strings.ContainsAny(m.Text, "\r\n") {
		return nil, errors.New("supply regex or a single line of text of 1 to 512 bytes")
	}
	return &Query{match: func(line string) int { return strings.Index(line, m.Text) }, literal: []byte(m.Text)}, nil
}

// admits reports whether a raw line can match; other lines are skipped.
//
// A text search matches when the raw line contains the literal and the line
// masked by unsearchable rules still does (checked by match): a secret's
// value is never found, text that exists only after masking ("[REDACTED]")
// neither. A regex can only match a line holding one of its required
// literals, and masking cannot add one unless a replacement rule fires (see
// Redactor.mayRewrite).
func (q *Query) admits(raw []byte, r *Redactor, source string, view *foldView) bool {
	switch {
	case q.literal != nil:
		return bytes.Contains(raw, q.literal)
	case q.hint.lits != nil:
		return q.hint.may(raw, view) || r.mayRewrite(source, raw, q.hint, view)
	}
	return true
}
