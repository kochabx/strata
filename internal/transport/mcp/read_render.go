package mcp

import (
	"fmt"
	"slices"

	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
)

func (t *tools) fitReadResult(result readFileResult, args readFileArgs) (readFileResult, error) {
	lines := result.Lines
	if args.Tail > 0 && len(lines) > 0 {
		lines = slices.Clone(lines)
		for i := range lines {
			lines[i].Number = 0
		}
	}
	available := len(lines)
	if args.Tail == 0 {
		available = min(available, args.Count)
	}
	build := func(n int) readFileResult {
		page := result
		if args.Tail > 0 {
			page.Lines = lines[len(lines)-n:]
		} else {
			page.Lines = lines[:n]
		}
		more := n < len(lines) || (args.Tail == 0 && args.Count == query.MaxReadLines && n == args.Count)
		if args.Tail == 0 && more && n > 0 && lines[n-1].Number > 0 {
			page.NextFrom = lines[n-1].Number + 1
		}
		return page
	}
	page, fits, err := fitPage(t, available, func(n int) (readFileResult, error) { return build(n), nil })
	if err != nil || fits {
		return page, err
	}
	if available > 0 {
		page := build(1)
		line := lines[0]
		if args.Tail > 0 {
			line = lines[len(lines)-1]
		}
		line.Truncated = true
		for len(line.Text) > 0 {
			line.Text = halveText(line.Text)
			page.Lines = []strata.TextLine{line}
			fits, err := t.fitsFileResult(page)
			if err != nil || fits {
				return page, err
			}
		}
	}
	return readFileResult{}, fmt.Errorf("%w: file metadata exceeds the MCP response size limit", strata.ErrInvalidInput)
}
