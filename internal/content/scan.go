package content

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kochabx/strata/internal/strata"
)

// SniffBytes is how much leading content is inspected for binary data.
const SniffBytes = 512

// ErrBinary reports content that is not text.
var ErrBinary = errors.New("content looks binary; only text files can be searched")

// LooksBinary reports NUL bytes or a high share of non-text control bytes.
func LooksBinary(head []byte) bool {
	control := 0
	for _, b := range head {
		switch {
		case b == 0:
			return true
		case b == '\t' || b == '\n' || b == '\r' || b == '\f' || b == '\b' || b == 0x1b:
		case b < 0x20 || b == 0x7f:
			control++
		}
	}
	return len(head) > 0 && control*10 > len(head)
}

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
		view.reset()
		return q.hint.may(raw, view) || r.mayRewrite(source, raw, view)
	}
	return true
}

// Position is a resumable scan point.
type Position = strata.ScanPosition

// ScanOptions bound one scan slice.
type ScanOptions struct {
	Query      *Query
	Source     string
	Redactor   *Redactor
	Before     int // context lines before a match (0–5)
	After      int // context lines after a match (0–5)
	MaxMatches int // stop and report More after this many matches
	MaxBytes   int64
	Deadline   time.Time
}

// Hit is a matching line with optional context.
type Hit = strata.Match

// ScanResult is one scan slice.
type ScanResult = strata.ScanResult

// MaxExcerptBytes bounds returned text around a match.
const MaxExcerptBytes = 1024

// ScanFrom seeds context preceding the cursor before scanning new matches.
func (r *Reader) ScanFrom(ctx context.Context, start Position, opts ScanOptions) (ScanResult, error) {
	var preceding []Line
	if start.Line > 1 && opts.Before > 0 {
		count := min(opts.Before, 5, int(start.Line-1))
		var err error
		if r.kind == KindPlain {
			preceding, err = tailPlainFrom(ctx, r.ra, start.Offset, count, start.Line)
		} else if r.kind == KindStream {
			return r.scanStreamWithContext(ctx, start, opts, count)
		} else {
			preceding, err = r.ReadLines(ctx, start.Line-int64(count), count)
		}
		if err != nil {
			return ScanResult{}, err
		}
	}
	src, err := r.OpenAt(start.Offset)
	if err != nil {
		return ScanResult{}, err
	}
	defer src.Close()
	return scan(ctx, src, start, opts, preceding)
}

// scanStreamWithContext reads the lead-in and the scan slice from one
// sequential download, retaining only the requested preceding lines.
func (r *Reader) scanStreamWithContext(ctx context.Context, start Position, opts ScanOptions, count int) (ScanResult, error) {
	src, err := r.OpenAt(0)
	if err != nil {
		return ScanResult{}, err
	}
	defer src.Close()
	buffered := bufio.NewReaderSize(strata.ContextReader(ctx, src), 64<<10)
	lead := &io.LimitedReader{R: buffered, N: start.Offset}
	br := bufio.NewReaderSize(lead, 64<<10)
	ring := make([]Line, count)
	number := int64(1)
	for {
		text, truncated, err := readLine(br)
		if err != nil && !errors.Is(err, io.EOF) {
			return ScanResult{}, err
		}
		if err == nil || text != "" || truncated {
			ring[(number-1)%int64(count)] = Line{Number: number, Text: text, Truncated: truncated}
			number++
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	preceding := ring[:min(number-1, int64(count))]
	if number-1 > int64(count) {
		i := (number - 1) % int64(count)
		preceding = append(ring[i:count:count], ring[:i]...)
	}
	return scan(ctx, buffered, start, opts, preceding)
}

// Scan reads lines from src, which starts at position start, and returns hits.
// Callers close src after Scan returns; that stops any download.
func Scan(ctx context.Context, src io.Reader, start Position, opts ScanOptions) (ScanResult, error) {
	return scan(ctx, src, start, opts, nil)
}

func scan(ctx context.Context, src io.Reader, start Position, opts ScanOptions, preceding []Line) (ScanResult, error) {
	if start.Line < 1 {
		start.Line = 1
	}
	if opts.MaxMatches <= 0 {
		opts.MaxMatches = 10
	}
	opts.Before, opts.After = min(max(opts.Before, 0), 5), min(max(opts.After, 0), 5)
	br := bufio.NewReaderSize(strata.ContextReader(ctx, src), 64<<10)
	if start.Offset == 0 {
		head, err := br.Peek(SniffBytes)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
			return ScanResult{}, err
		}
		if LooksBinary(head) {
			return ScanResult{}, ErrBinary
		}
	}
	q, redactor, source := opts.Query, opts.Redactor, opts.Source
	shown := func(raw []byte) string { return excerpt(redactor.Output(source, decode(raw)), 0) }
	result := ScanResult{Hits: []Hit{}}
	ring := newContextRing(opts.Before)
	for _, line := range preceding {
		ring.push(line.Number, []byte(line.Text), line.Truncated)
	}
	var view foldView
	var resume *Position
	pos := start
	for {
		needAfter := len(result.Hits) > 0 && len(result.Hits[len(result.Hits)-1].After) < opts.After
		if resume == nil && (opts.MaxBytes > 0 && result.Scanned >= opts.MaxBytes || !opts.Deadline.IsZero() && (pos == start || pos.Line&0xfff == 0) && time.Now().After(opts.Deadline)) {
			resume = new(pos)
		}
		if resume != nil && !needAfter {
			result.Next = resume
			return result, nil
		}
		raw, consumed, truncated, err := readRawLine(br)
		if consumed == 0 && errors.Is(err, io.EOF) {
			result.Next = resume
			return result, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return ScanResult{}, err
		}
		number, lineStart := pos.Line, pos
		pos.Offset += consumed
		pos.Line++
		result.Scanned += consumed

		if resume == nil {
			if q.admits(raw, redactor, source, &view) {
				match, out := redactor.views(source, decode(raw), q.literal != nil)
				if matched := q.match(match); matched >= 0 {
					if len(result.Hits) == opts.MaxMatches {
						result.More = true
						resume = new(lineStart)
					} else {
						result.Hits = append(result.Hits, Hit{
							Line: number, Text: excerpt(out, min(matched, len(out))),
							Truncated: truncated || len(out) > MaxExcerptBytes,
							Before:    ring.lines(shown),
						})
					}
				}
			}
		}
		if needAfter {
			line := Line{Number: number, Text: shown(raw), Truncated: truncated}
			for i := len(result.Hits) - 1; i >= 0; i-- {
				hit := &result.Hits[i]
				if hit.Line == number {
					continue
				}
				if len(hit.After) == opts.After {
					break
				}
				hit.After = append(hit.After, line)
			}
		}
		ring.push(number, raw, truncated)
		if errors.Is(err, io.EOF) {
			result.Next = resume
			return result, nil
		}
	}
}

// decode turns a raw line into text; invalid UTF-8 becomes "?".
func decode(raw []byte) string { return strings.ToValidUTF8(string(raw), "?") }

// contextRing keeps the raw bytes of the last lines for before-context; they
// are decoded and redacted only when a hit needs them.
type contextRing struct {
	slots      []contextLine
	head, size int
}

type contextLine struct {
	number    int64
	raw       []byte
	truncated bool
}

func newContextRing(n int) *contextRing { return &contextRing{slots: make([]contextLine, n)} }

func (c *contextRing) push(number int64, raw []byte, truncated bool) {
	if len(c.slots) == 0 {
		return
	}
	slot := &c.slots[(c.head+c.size)%len(c.slots)]
	if c.size < len(c.slots) {
		c.size++
	} else {
		c.head = (c.head + 1) % len(c.slots)
	}
	slot.number, slot.truncated = number, truncated
	slot.raw = append(slot.raw[:0], raw...)
}

// lines renders the kept lines, oldest first; nil when there are none.
func (c *contextRing) lines(render func([]byte) string) []Line {
	if c.size == 0 {
		return nil
	}
	out := make([]Line, c.size)
	for i := range out {
		slot := c.slots[(c.head+i)%len(c.slots)]
		out[i] = Line{Number: slot.number, Text: render(slot.raw), Truncated: slot.truncated}
	}
	return out
}

// readRawLine reads one line (bounded to MaxLineBytes) and reports the bytes
// consumed. The returned slice is valid only until the next read.
func readRawLine(br *bufio.Reader) ([]byte, int64, bool, error) {
	chunk, err := br.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		// Common case: the whole line is in the buffer; no copy.
		body := chunk
		if err == nil {
			body = chunk[:len(chunk)-1]
		}
		truncated := len(body) > MaxLineBytes
		if truncated {
			body = body[:MaxLineBytes]
		}
		return bytes.TrimSuffix(body, []byte{'\r'}), int64(len(chunk)), truncated, err
	}
	buf := append([]byte(nil), chunk[:min(len(chunk), MaxLineBytes)]...)
	consumed, total := int64(len(chunk)), len(chunk)
	for {
		chunk, err = br.ReadSlice('\n')
		consumed += int64(len(chunk))
		body := chunk
		if err == nil {
			body = chunk[:len(chunk)-1]
		}
		total += len(body)
		if room := MaxLineBytes - len(buf); room > 0 {
			buf = append(buf, body[:min(len(body), room)]...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return bytes.TrimSuffix(buf, []byte{'\r'}), consumed, total > MaxLineBytes, err
	}
}

// excerpt keeps the match visible even when it appears far into a long line.
func excerpt(value string, offset int) string {
	if len(value) <= MaxExcerptBytes {
		return value
	}
	start := max(0, offset-256)
	end := min(len(value), start+MaxExcerptBytes)
	for start < offset && !utf8.RuneStart(value[start]) {
		start++
	}
	for end < len(value) && !utf8.RuneStart(value[end]) {
		end--
	}
	return value[start:end]
}
