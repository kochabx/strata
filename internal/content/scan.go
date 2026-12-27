package content

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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
	Query      *Query
	Source     string
	Redactor   *Redactor
	Before     int // context lines before a match (0–5)
	After      int // context lines after a match (0–5)
	MaxMatches int // stop and report More after this many matches
	MaxBytes   int64
	Deadline   time.Time

	Fields        []string
	Aggregate     *Extractor
	AggregateMeta ExtractMeta
	MaxGroups     int
	IncludeSample bool
	SkippedFrames *atomic.Int64

	aggregateInto *Aggregator
}

// Hit is a matching line with optional context.
type Hit = strata.Match

// ScanResult is one scan slice.
type ScanResult = strata.ScanResult

// MaxExcerptBytes bounds returned text around a match.
const MaxExcerptBytes = 1024

// ScanFrom seeds context preceding the cursor before scanning new matches.
func (r *Reader) ScanFrom(ctx context.Context, start Position, opts ScanOptions) (ScanResult, error) {
	if !opts.Deadline.IsZero() && time.Now().After(opts.Deadline) {
		return ScanResult{}, context.DeadlineExceeded
	}
	if r.kind == KindSeekable && opts.Before == 0 && opts.After == 0 &&
		opts.Aggregate == nil && opts.Query != nil && opts.Query.CanBloomPrune(opts.Redactor, opts.Source) &&
		len(r.frameBlooms) == len(r.frames) && len(r.frames) > 1 {
		return r.scanFramesWithBloom(ctx, start, opts)
	}
	var preceding []Line
	if start.Line > 1 && opts.Before > 0 {
		count := min(opts.Before, 5, int(start.Line-1))
		var err error
		if r.kind == KindPlain {
			preceding, err = tailPlainFrom(ctx, r.ra, start.Offset, count, start.Line)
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

// scanFramesWithBloom checks each seekable frame's 4-gram Bloom filter from start
// onward, prefetches candidate frames concurrently (bounded), and decodes only
// candidate frames (zero Range GET / zstd decode for skipped frames).
func (r *Reader) scanFramesWithBloom(ctx context.Context, start Position, opts ScanOptions) (ScanResult, error) {
	out := ScanResult{Hits: []Hit{}}
	maxMatches := opts.MaxMatches
	if maxMatches <= 0 {
		maxMatches = 10
	}
	firstIdx := 0
	if start.Offset > 0 {
		firstIdx = sort.Search(len(r.frames), func(i int) bool {
			return r.frames[i].Start+r.frames[i].DecompressedSize > start.Offset
		})
		if firstIdx == len(r.frames) {
			return out, nil
		}
	}
	// Collect candidate frame indices starting from firstIdx.
	candidates := make([]int, 0, min(len(r.frames)-firstIdx, 32))
	for i := firstIdx; i < len(r.frames); i++ {
		if i > firstIdx || start.Offset <= r.frames[i].Start {
			if !opts.Query.MayMatchBloom(&r.frameBlooms[i], opts.Redactor, opts.Source) {
				if opts.SkippedFrames != nil {
					opts.SkippedFrames.Add(1)
				}
				continue
			}
		}
		candidates = append(candidates, i)
	}
	if len(candidates) == 0 {
		return out, nil
	}

	// Prefetch and decode candidate frames with bounded lookahead.
	const maxPrefetch = 4
	type decodedCandidate struct {
		idx  int
		data []byte
		buf  *[]byte
		err  error
	}
	prefetchCtx, cancelPrefetch := context.WithCancel(ctx)
	defer cancelPrefetch()

	ch := make(chan chan decodedCandidate, maxPrefetch)
	go func() {
		defer close(ch)
		for _, ci := range candidates {
			if prefetchCtx.Err() != nil {
				return
			}
			slot := make(chan decodedCandidate, 1)
			select {
			case ch <- slot:
			case <-prefetchCtx.Done():
				return
			}
			go func(idx int, res chan decodedCandidate) {
				data, buf, err := decodeFrame(prefetchCtx, r.ra, r.frames[idx])
				res <- decodedCandidate{idx: idx, data: data, buf: buf, err: err}
			}(ci, slot)
		}
	}()
	drain := func() {
		cancelPrefetch()
		go func() {
			var sr bytes.Reader
	var br *bufio.Reader
	if bp, ok := scanReaders.Get().(*bufio.Reader); ok {
		br = bp
	} else {
		br = bufio.NewReaderSize(&sr, scanBufferSize)
	}
	defer func() {
		br.Reset(nil)
		scanReaders.Put(br)
	}()

	for slot := range ch {
				if d := <-slot; d.buf != nil {
					decodedFrames.Put(d.buf)
				}
			}
		}()
	}

	var sr bytes.Reader
	var br *bufio.Reader
	if bp, ok := scanReaders.Get().(*bufio.Reader); ok {
		br = bp
	} else {
		br = bufio.NewReaderSize(&sr, scanBufferSize)
	}
	defer func() {
		br.Reset(nil)
		scanReaders.Put(br)
	}()

	for slot := range ch {
		d := <-slot
		i := d.idx
		frame := r.frames[i]
		if !opts.Deadline.IsZero() && time.Now().After(opts.Deadline) {
			if d.buf != nil {
				decodedFrames.Put(d.buf)
			}
			drain()
			pos := Position{Offset: frame.Start, Line: frame.LinesBefore + 1}
			if i == firstIdx && start.Offset > frame.Start {
				pos = start
			}
			out.Next = &pos
			return out, nil
		}
		if d.err != nil {
			drain()
			return ScanResult{}, d.err
		}
		frameStart := Position{Offset: frame.Start, Line: frame.LinesBefore + 1}
		data := d.data
		if i == firstIdx && start.Offset > frame.Start {
			drop := min(int64(len(data)), start.Offset-frame.Start)
			data = data[drop:]
			frameStart = start
		}
		frameOpts := opts
		frameOpts.MaxMatches = maxMatches - len(out.Hits)
		frameOpts.MaxBytes = 0 // scan full candidate frame
		sr.Reset(data)
		br.Reset(strata.ContextReader(ctx, &sr))
		res, err := scanBuffered(ctx, br, frameStart, frameOpts, newContextRing(0))
		if d.buf != nil {
			decodedFrames.Put(d.buf)
		}
		if err != nil {
			drain()
			return ScanResult{}, err
		}
		out.Scanned += res.Scanned
		out.Hits = append(out.Hits, res.Hits...)
		if res.More || len(out.Hits) >= maxMatches {
			drain()
			out.More = res.More
			if res.Next != nil {
				out.Next = res.Next
			} else if i+1 < len(r.frames) {
				next := r.frames[i+1]
				out.Next = &Position{Offset: next.Start, Line: next.LinesBefore + 1}
			}
			return out, nil
		}
	}
	return out, nil
}

// Scan reads lines from src, which starts at position start, and returns hits.
// Callers close src after Scan returns; that stops any download.
func Scan(ctx context.Context, src io.Reader, start Position, opts ScanOptions) (ScanResult, error) {
	return scan(ctx, src, start, opts, nil)
}

const scanBufferSize = 256 << 10

var scanReaders = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, scanBufferSize) }}

func scan(ctx context.Context, src io.Reader, start Position, opts ScanOptions, preceding []Line) (ScanResult, error) {
	br := scanReaders.Get().(*bufio.Reader)
	br.Reset(strata.ContextReader(ctx, src))
	defer func() {
		br.Reset(nil)
		scanReaders.Put(br)
	}()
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
	admitRedactor := redactor
	if q != nil && q.hint.lits != nil && !redactor.anyCanCreate(source, q.hint) {
		admitRedactor = nil
	}
	var outView foldView
	shown := func(raw []byte) string {
		if redactor == nil {
			return excerpt(decode(raw), 0)
		}
		return excerpt(redactor.apply(source, redactor.apply(source, decode(raw), false, &outView), true, &outView), 0)
	}
	result := ScanResult{}
	var agg *Aggregator
	switch {
	case opts.Aggregate != nil:
		agg = opts.aggregateInto
		if agg == nil {
			agg = NewAggregator(opts.Aggregate.Keys(), opts.MaxGroups, opts.IncludeSample)
		}
	default:
		result.Hits = []Hit{}
	}
	finish := func(next *Position) (ScanResult, error) {
		result.Next = next
		if agg != nil && opts.aggregateInto == nil {
			result.Aggregate = new(agg.Snapshot(0))
		}
		return result, nil
	}
	var projTree *fieldNode
	if len(opts.Fields) > 0 {
		projTree = buildFieldTree(opts.Fields)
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
			return finish(resume)
		}
		if resume == nil && !needAfter && opts.Before == 0 && opts.After == 0 && q != nil && (q.literal != nil || (admitRedactor == nil && q.hint.lits != nil && !q.hint.fold)) {
			if br.Buffered() == 0 {
				_, _ = br.Peek(1)
			}
			if buffered := br.Buffered(); buffered > 0 {
				buf, _ := br.Peek(buffered)
				limit := len(buf)
				if opts.MaxBytes > 0 {
					if rem := opts.MaxBytes - result.Scanned; rem <= 0 {
						limit = 0
					} else if int64(limit) > rem {
						limit = int(rem)
					}
				}
				if limit > 0 {
					if lastNL := bytes.LastIndexByte(buf[:limit], '\n'); lastNL >= 0 {
						chunk := buf[:lastNL+1]
						minIdx := -1
						if q.literal != nil {
							minIdx = bytes.Index(chunk, q.literal)
						} else {
							for _, lit := range q.hint.lits {
								if idx := bytes.Index(chunk, lit); idx >= 0 && (minIdx < 0 || idx < minIdx) {
									minIdx = idx
								}
							}
						}
						skip := 0
						if minIdx < 0 {
							skip = len(chunk)
						} else if prevNL := bytes.LastIndexByte(chunk[:minIdx], '\n'); prevNL >= 0 {
							skip = prevNL + 1
						}
						if skip > 0 {
							lines := int64(bytes.Count(chunk[:skip], []byte{'\n'}))
							_, _ = br.Discard(skip)
							pos.Offset += int64(skip)
							pos.Line += lines
							result.Scanned += int64(skip)
							if !opts.Deadline.IsZero() && time.Now().After(opts.Deadline) {
								resume = new(pos)
							}
							continue
						}
					}
				}
			}
		}
		raw, consumed, truncated, err := readRawLine(br)
		if consumed == 0 && errors.Is(err, io.EOF) {
			return finish(resume)
		}
		if agg != nil && errors.Is(err, context.DeadlineExceeded) {
			return finish(new(pos))
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return ScanResult{}, err
		}
		number, lineStart := pos.Line, pos
		pos.Offset += consumed
		pos.Line++
		result.Scanned += consumed

		if resume == nil {
			if q == nil || q.admits(raw, admitRedactor, source, &view) {
				rawText := decode(raw)
				literalQuery := q != nil && q.literal != nil
				match, out := redactor.views(source, rawText, literalQuery, &outView)
				matched := 0
				if q != nil {
					matched = q.match(match)
				} else if len(raw) == 0 {
					matched = -1
				}
				if matched >= 0 {
					switch {
					case agg != nil:
						if values, ok := opts.Aggregate.extractWithRedactor(out, rawText, opts.AggregateMeta, redactor, source); ok {
							var sample string
							if opts.IncludeSample {
								sample = excerpt(out, min(matched, len(out)))
							}
							agg.Add(values, sample)
						}
					case count == opts.MaxMatches:
						result.More = true
						resume = new(lineStart)
					default:
						count++
						hit := Hit{
							Line:      number,
							Truncated: truncated || len(out) > MaxExcerptBytes,
							Before:    ring.lines(shown),
						}
						if projTree != nil {
							if projected, ok := projectJSONWithRedactor(out, rawText, projTree, len(opts.Fields), redactor, source); ok {
								if len(projected) > 0 {
									hit.Fields = projected
								} else {
									hit.Text = "{}"
								}
							} else {
								hit.Text = excerpt(out, min(matched, len(out)))
							}
						} else {
							hit.Text = excerpt(out, min(matched, len(out)))
						}
						result.Hits = append(result.Hits, hit)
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
		if opts.Before > 0 {
			ring.push(number, raw, truncated)
		}
		if errors.Is(err, io.EOF) {
			return finish(resume)
		}
	}
}

// decode turns a raw line into text; invalid UTF-8 becomes "?".
func decode(raw []byte) string {
	if utf8.Valid(raw) {
		return string(raw)
	}
	return strings.ToValidUTF8(string(raw), "?")
}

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
