package content

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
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

// Position is a resumable scan point.
type Position = strata.ScanPosition

// ScanOptions bound one scan slice.
type ScanOptions struct {
	SummaryOnly     bool
	SkipThroughLine int64
	Query           *Query
	Source          string
	Redactor        *Redactor
	Before          int // context lines before a match (0–5)
	After           int // context lines after a match (0–5)
	MaxMatches      int // stop and report More after this many matches
	MaxBytes        int64
	Deadline        time.Time
}

// Hit is a matching line with optional context.
type Hit = strata.Match

// ScanResult is one scan slice.
type ScanResult = strata.ScanResult

// MaxExcerptBytes bounds returned text around a match.
const MaxExcerptBytes = 1024

// ScanFrom seeds context preceding the cursor before scanning new matches.
func (r *Reader) ScanFrom(ctx context.Context, start Position, opts ScanOptions) (ScanResult, error) {
	if opts.SummaryOnly {
		opts.Before, opts.After = 0, 0
	}
	if !opts.Deadline.IsZero() && time.Now().After(opts.Deadline) {
		return ScanResult{}, context.DeadlineExceeded
	}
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
	src, err := r.openAt(ctx, start.Offset)
	if err != nil {
		return ScanResult{}, err
	}
	defer src.Close()
	return scan(ctx, src, start, opts, preceding)
}

// scanStreamWithContext reads the lead-in and the scan slice from one
// sequential download, retaining only the requested preceding lines.
func (r *Reader) scanStreamWithContext(ctx context.Context, start Position, opts ScanOptions, count int) (ScanResult, error) {
	src, err := r.openAt(ctx, 0)
	if err != nil {
		return ScanResult{}, err
	}
	defer src.Close()
	br := bufio.NewReaderSize(strata.ContextReader(ctx, src), 64<<10)
	lead := &io.LimitedReader{R: br, N: start.Offset}
	leadBR := bufio.NewReaderSize(lead, 4096)
	ring := newContextRing(count)
	number := int64(1)
	for {
		raw, consumed, truncated, err := readRawLine(leadBR)
		if err != nil && !errors.Is(err, io.EOF) {
			return ScanResult{}, err
		}
		if consumed > 0 {
			ring.push(number, raw, truncated)
			number++
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return scanBuffered(ctx, br, start, opts, ring)
}

// Scan reads lines from src, which starts at position start, and returns hits.
// Callers close src after Scan returns; that stops any download.
func Scan(ctx context.Context, src io.Reader, start Position, opts ScanOptions) (ScanResult, error) {
	return scan(ctx, src, start, opts, nil)
}

func scan(ctx context.Context, src io.Reader, start Position, opts ScanOptions, preceding []Line) (ScanResult, error) {
	br := bufio.NewReaderSize(strata.ContextReader(ctx, src), 64<<10)
	ring := newContextRing(min(max(opts.Before, 0), 5))
	for _, line := range preceding {
		ring.push(line.Number, []byte(line.Text), line.Truncated)
	}
	return scanBuffered(ctx, br, start, opts, ring)
}

func scanBuffered(ctx context.Context, br *bufio.Reader, start Position, opts ScanOptions, ring *contextRing) (ScanResult, error) {
	if !opts.Deadline.IsZero() && time.Now().After(opts.Deadline) {
		return ScanResult{}, context.DeadlineExceeded
	}
	if start.Line < 1 {
		start.Line = 1
	}
	if opts.MaxMatches <= 0 {
		opts.MaxMatches = 10
	}
	opts.Before, opts.After = min(max(opts.Before, 0), 5), min(max(opts.After, 0), 5)
	if start.Offset == 0 {
		head, err := br.Peek(SniffBytes)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
			return ScanResult{}, err
		}
		if LooksBinary(head) {
			return ScanResult{}, ErrBinary
		}
	}
	q, source := opts.Query, opts.Source
	redactor := opts.Redactor.ForSource(source)
	var outView foldView
	shown := func(raw []byte) string {
		if redactor == nil {
			return excerpt(decode(raw), 0)
		}
		return excerpt(redactor.apply(source, redactor.apply(source, decode(raw), false, &outView), true, &outView), 0)
	}
	result := ScanResult{}
	if opts.SummaryOnly {
		result.Summary = &strata.ScanSummary{}
	} else {
		result.Hits = []Hit{}
	}
	count := 0
	var view foldView
	var resume *Position
	pos := start
	for {
		needAfter := len(result.Hits) > 0 && len(result.Hits[len(result.Hits)-1].After) < opts.After
		if resume == nil && pos != start && (opts.MaxBytes > 0 && result.Scanned >= opts.MaxBytes || !opts.Deadline.IsZero() && pos.Line&0xfff == 0 && time.Now().After(opts.Deadline)) {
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

		if resume == nil && number > opts.SkipThroughLine {
			if q.admits(raw, redactor, source, &view) {
				var match, out string
				if opts.SummaryOnly && q.literal != nil {
					match = redactor.apply(source, decode(raw), false, &outView)
				} else {
					match, out = redactor.views(source, decode(raw), q.literal != nil, &outView)
				}
				if matched := q.match(match); matched >= 0 {
					if count == opts.MaxMatches {
						result.More = true
						resume = new(lineStart)
					} else if result.Summary != nil {
						count++
						result.Summary.Count = count
						if count == 1 {
							result.Summary.FirstLine = number
						}
						result.Summary.LastLine = number
					} else {
						count++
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
