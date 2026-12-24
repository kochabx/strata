package content

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/kochabx/strata/internal/strata"
)

// Tail returns the last n lines. Compressed archives return
// exact 1-based line numbers; plain-text files return line number 0 so tailing
// large files stays O(tail) without scanning from byte 0.
func (r *Reader) Tail(ctx context.Context, n int) ([]Line, error) {
	if n <= 0 {
		return []Line{}, nil
	}
	if r.kind == KindPlain {
		return tailPlain(ctx, r.ra, r.size, n)
	}
	// The newline count gives the earliest possible start. A final
	// unterminated line contributes one extra result, which is trimmed below.
	last := r.frames[len(r.frames)-1]
	total := last.LinesBefore + last.Lines
	lines, err := r.ReadLines(ctx, max(total-int64(n)+1, 1), n+1)
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines, err
}

func countLines(src io.Reader) (int64, error) {
	buf := make([]byte, 64<<10)
	var lines int64
	var last byte = '\n'
	for {
		n, err := src.Read(buf)
		if n > 0 {
			lines += int64(bytes.Count(buf[:n], []byte{'\n'}))
			last = buf[n-1]
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, err
		}
	}
	if last != '\n' {
		lines++
	}
	return lines, nil
}

func countPlainLines(ctx context.Context, ra io.ReaderAt, size int64) (int64, error) {
	return countLines(strata.ContextReader(ctx, io.NewSectionReader(ra, 0, size)))
}

// tailPlain reads backwards in blocks so tailing a huge file stays O(tail).
func tailPlain(ctx context.Context, ra io.ReaderAt, size int64, n int) ([]Line, error) {
	return tailPlainFrom(ctx, ra, size, n, 0)
}

func tailPlainFrom(ctx context.Context, ra io.ReaderAt, size int64, n int, nextLine int64) ([]Line, error) {
	const block = 64 << 10
	pos := size
	newlines := 0
	buf := make([]byte, block)
	// Ignore a trailing newline: it terminates the last line.
	if size > 0 {
		var b [1]byte
		if _, err := strata.ReadAtContext(ctx, ra, b[:], size-1); err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		} else if err == nil && b[0] == '\n' {
			pos = size - 1
		}
	}
	start := int64(0)
search:
	for pos > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk := min(int64(block), pos)
		pos -= chunk
		nRead, err := strata.ReadAtContext(ctx, ra, buf[:chunk], pos)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		for i := int64(nRead) - 1; i >= 0; i-- {
			if buf[i] == '\n' {
				newlines++
				if newlines == n {
					start = pos + i + 1
					break search
				}
			}
		}
	}
	firstLine := int64(0)
	step := int64(0)
	if nextLine > 0 {
		firstLine = max(nextLine-int64(newlines), 1)
		if start == 0 {
			firstLine = 1
		}
		step = 1
	}
	br := bufio.NewReaderSize(strata.ContextReader(ctx, io.NewSectionReader(ra, start, size-start)), block)
	lines := make([]Line, 0, n)
	for number := firstLine; ; number += step {
		text, truncated, err := readLine(br)
		if err == nil || text != "" || truncated {
			lines = append(lines, Line{Number: number, Text: text, Truncated: truncated})
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return lines, nil
			}
			return nil, err
		}
	}
}
