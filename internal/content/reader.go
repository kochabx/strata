package content

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/kochabx/strata/internal/strata"
)

// Decoder limits bound memory for untrusted archives.
const (
	decoderMaxMemory = 64 << 20
	decoderMaxWindow = 8 << 20
)

var streamDecoders sync.Pool

// BorrowDecoder returns a pooled zstd.Decoder configured for r.
// Callers must return it via ReturnDecoder when done.
func BorrowDecoder(r io.Reader) (*zstd.Decoder, error) {
	if dec, ok := streamDecoders.Get().(*zstd.Decoder); ok {
		if err := dec.Reset(r); err != nil {
			dec.Close()
			return nil, err
		}
		return dec, nil
	}
	return NewDecoder(r)
}

// ReturnDecoder resets dec and returns it to the pool.
func ReturnDecoder(dec *zstd.Decoder) {
	if dec == nil {
		return
	}
	_ = dec.Reset(nil)
	streamDecoders.Put(dec)
}

// NewDecoder opens a zstd stream with bounded memory.
func NewDecoder(r io.Reader) (*zstd.Decoder, error) {
	return zstd.NewReader(r,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxMemory(decoderMaxMemory),
		zstd.WithDecoderMaxWindow(decoderMaxWindow),
	)
}

// Kind tells how an object can be read.
type Kind int

const (
	KindPlain    Kind = iota // uncompressed: random access by byte offset
	KindSeekable             // seekable zstd: random access by frame
	KindStream               // single-stream zstd (seekable: false): sequential only
)

// Reader gives line-oriented random access to plain, seekable or stream objects.
type Reader struct {
	ra     io.ReaderAt
	size   int64
	kind   Kind
	frames []Frame
	stream func() (io.ReadCloser, error)
}

// OpenReaderAt inspects ra. Compressed objects without a seek table fall back
// to sequential decoding.
func OpenReaderAt(ra io.ReaderAt, size int64, compressed bool) (*Reader, error) {
	r := &Reader{ra: ra, size: size, kind: KindPlain}
	if !compressed {
		return r, nil
	}
	frames, err := readSeekTable(ra, size)
	if err != nil {
		return nil, err
	}
	r.kind = KindStream
	if len(frames) > 0 {
		r.kind, r.frames = KindSeekable, frames
	}
	return r, nil
}

// OpenStream opens a sequential zstd object on demand.
func OpenStream(open func() (io.ReadCloser, error)) *Reader {
	return &Reader{kind: KindStream, stream: open}
}

func (r *Reader) Kind() Kind      { return r.kind }
func (r *Reader) Frames() []Frame { return r.frames }

// Size is the decompressed size when known, otherwise -1.
func (r *Reader) Size() int64 {
	switch r.kind {
	case KindPlain:
		return r.size
	case KindSeekable:
		last := r.frames[len(r.frames)-1]
		return last.Start + last.DecompressedSize
	}
	return -1
}

// OpenAt returns the decompressed stream starting at byte offset.
func (r *Reader) OpenAt(offset int64) (io.ReadCloser, error) {
	return r.openAt(context.Background(), offset)
}

func (r *Reader) openAt(ctx context.Context, offset int64) (io.ReadCloser, error) {
	if offset < 0 {
		return nil, errors.New("negative offset")
	}
	switch r.kind {
	case KindPlain:
		return io.NopCloser(io.NewSectionReader(r.ra, min(offset, r.size), max(r.size-offset, 0))), nil
	case KindSeekable:
		i := sort.Search(len(r.frames), func(i int) bool {
			return r.frames[i].Start+r.frames[i].DecompressedSize > offset
		})
		if i == len(r.frames) {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		frames := r.frames[i:]
		if !fitsInMemory(frames) {
			frame := frames[0]
			last := r.frames[len(r.frames)-1]
			stream, err := newDecodeCloser(io.NopCloser(io.NewSectionReader(r.ra, frame.Offset, last.Offset+last.CompressedSize-frame.Offset)))
			if err != nil {
				return nil, err
			}
			return discard(stream, offset-frame.Start)
		}
		return newFrameStream(ctx, r.ra, frames, offset-frames[0].Start), nil
	default:
		var src io.ReadCloser
		if r.stream != nil {
			var err error
			src, err = r.stream()
			if err != nil {
				return nil, err
			}
		} else {
			src = io.NopCloser(io.NewSectionReader(r.ra, 0, r.size))
		}
		stream, err := newDecodeCloser(src)
		if err != nil {
			return nil, err
		}
		return discard(stream, offset)
	}
}

type decodeCloser struct {
	*zstd.Decoder
	src io.Closer
}

func (d decodeCloser) Close() error {
	ReturnDecoder(d.Decoder)
	return d.src.Close()
}

func newDecodeCloser(src io.ReadCloser) (io.ReadCloser, error) {
	decoder, err := BorrowDecoder(src)
	if err != nil {
		_ = src.Close()
		return nil, fmt.Errorf("open zstd stream: %w", err)
	}
	return decodeCloser{decoder, src}, nil
}

func discard(rc io.ReadCloser, n int64) (io.ReadCloser, error) {
	if n <= 0 {
		return rc, nil
	}
	if _, err := io.CopyN(io.Discard, rc, n); err != nil && !errors.Is(err, io.EOF) {
		rc.Close()
		return nil, err
	}
	return rc, nil
}

// Line is one numbered line of text.
type Line = strata.TextLine

// MaxLineBytes bounds a single returned line; longer lines are truncated.
const MaxLineBytes = 256 << 10

// ReadLines returns up to count lines starting at line number from (1-based).
func (r *Reader) ReadLines(ctx context.Context, from int64, count int) ([]Line, error) {
	if from < 1 {
		from = 1
	}
	br, rc, line, err := r.lineStart(ctx, from)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	if line < from {
		return []Line{}, nil
	}
	lines := make([]Line, 0, count)
	for len(lines) < count {
		text, truncated, err := readLine(br)
		if errors.Is(err, io.EOF) {
			if text != "" || truncated {
				lines = append(lines, Line{Number: line, Text: text, Truncated: truncated})
			}
			break
		}
		if err != nil {
			return nil, err
		}
		lines = append(lines, Line{Number: line, Text: text, Truncated: truncated})
		line++
	}
	return lines, nil
}

// lineStart positions a buffered stream at line `from` using zero-alloc skipping.
func (r *Reader) lineStart(ctx context.Context, from int64) (*bufio.Reader, io.ReadCloser, int64, error) {
	offset, line, target := int64(0), int64(1), from-1
	if target > 0 && r.kind == KindSeekable && r.frames[0].Lines >= 0 {
		i := sort.Search(len(r.frames), func(i int) bool {
			return r.frames[i].LinesBefore+r.frames[i].Lines >= target
		})
		if i == len(r.frames) {
			last := r.frames[len(r.frames)-1]
			offset, line = r.Size(), last.LinesBefore+last.Lines+1
		} else {
			offset, line = r.frames[i].Start, r.frames[i].LinesBefore+1
		}
	}
	rc, err := r.openAt(ctx, offset)
	if err != nil {
		return nil, nil, 0, err
	}
	br := bufio.NewReaderSize(strata.ContextReader(ctx, rc), 64<<10)
	for line <= target {
		_, err := br.ReadSlice('\n')
		switch {
		case err == nil:
			line++
		case errors.Is(err, bufio.ErrBufferFull):
		case errors.Is(err, io.EOF):
			return br, rc, line, nil
		default:
			_ = rc.Close()
			return nil, nil, 0, err
		}
	}
	return br, rc, line, nil
}

// TotalLines counts lines; seekable objects with a line index answer without decoding.
func (r *Reader) TotalLines(ctx context.Context) (int64, error) {
	if r.kind == KindSeekable && r.frames[0].Lines >= 0 {
		last := r.frames[len(r.frames)-1]
		total := last.LinesBefore + last.Lines
		// A final line without a trailing newline still counts.
		if end := last.Start + last.DecompressedSize; end > 0 {
			rc, err := r.openAt(ctx, end-1)
			if err != nil {
				return 0, err
			}
			defer rc.Close()
			var b [1]byte
			if n, _ := io.ReadFull(rc, b[:]); n == 1 && b[0] != '\n' {
				total++
			}
		}
		return total, nil
	}
	if r.kind == KindPlain {
		return countPlainLines(ctx, r.ra, r.size)
	}
	rc, err := r.openAt(ctx, 0)
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return countLines(strata.ContextReader(ctx, rc))
}

// readLine returns one line without its terminator, truncated to MaxLineBytes.
// It returns io.EOF with the final unterminated line, if any.
func readLine(br *bufio.Reader) (string, bool, error) {
	var buf []byte
	total := 0
	for {
		chunk, err := br.ReadSlice('\n')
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
		buf = bytes.TrimSuffix(buf, []byte{'\r'})
		return string(buf), total > MaxLineBytes, err
	}
}
