package mcp

import (
	"encoding/json/v2"
	"unicode/utf8"
)

func (t *tools) fitsFileResult(result any) (bool, error) {
	data, err := json.Marshal(result)
	return len(data) <= t.opts.MaxResultBytes, err
}

// fitPage tries the whole page first, then searches for a prefix that fits.
// The builder owns continuation semantics for its result type.
func fitPage[T any](t *tools, count int, build func(int) (T, error)) (page T, found bool, err error) {
	page, err = build(count)
	if err != nil {
		return page, false, err
	}
	fits, err := t.fitsFileResult(page)
	if fits || err != nil {
		return page, fits, err
	}
	if t.opts.Metrics != nil {
		switch any(page).(type) {
		case listFilesResult:
			t.opts.Metrics.trims.WithLabelValues(toolListFiles).Inc()
		case readFileResult:
			t.opts.Metrics.trims.WithLabelValues(toolReadFile).Inc()
		case SearchContentResult:
			t.opts.Metrics.trims.WithLabelValues(toolSearchContent).Inc()
		}
	}
	if count <= 1 {
		return page, false, nil
	}
	size, err := newPageSizer(any(page))
	if err != nil {
		return page, false, err
	}
	for low, high := 1, count-1; low <= high; {
		mid := low + (high-low)/2
		candidate, err := build(mid)
		if err != nil {
			return page, false, err
		}
		n, err := size(candidate)
		if err != nil {
			return page, false, err
		}
		if n <= t.opts.MaxResultBytes {
			page, found = candidate, true
			low = mid + 1
		} else {
			high = mid - 1
		}
	}
	if found {
		found, err = t.fitsFileResult(page)
		if err != nil {
			return page, false, err
		}
	}
	return page, found, nil
}

// newPageSizer reuses item encodings across prefix probes. Only the changing
// envelope, which contains the cursor and coverage, is encoded per probe.
func newPageSizer(full any) (func(any) (int, error), error) {
	switch page := full.(type) {
	case listFilesResult:
		items, err := arrayLengths(page.Files)
		return func(v any) (int, error) {
			p := v.(listFilesResult)
			n := items[len(p.Files)]
			p.Files = []ListedFile{}
			return envelopeSize(p, n)
		}, err
	case readFileResult:
		items, err := arrayLengths(page.Lines)
		return func(v any) (int, error) {
			p := v.(readFileResult)
			count := len(p.Lines)
			n := items[count]
			if count > 0 && count < len(page.Lines) && p.Lines[0].Number == 0 {
				n = items[len(page.Lines)] - items[len(page.Lines)-count]
			}
			p.Lines = p.Lines[:0]
			return envelopeSize(p, n)
		}, err
	case SearchContentResult:
		return searchPageSizer(page)
	default:
		return func(v any) (int, error) { return envelopeSize(v, 0) }, nil
	}
}

// Each nonempty entry includes a separator so sums work for either end.
func arrayLengths[T any](items []T) ([]int, error) {
	lengths := make([]int, len(items)+1)
	for i, item := range items {
		data, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		lengths[i+1] = lengths[i] + len(data) + 1
	}
	return lengths, nil
}

func envelopeSize(v any, content int) (int, error) {
	data, err := json.Marshal(v)
	// The empty array already includes its brackets, so remove the leading
	// separator accounted for by the first item.
	return len(data) + max(0, content-1), err
}

func searchPageSizer(full SearchContentResult) (func(any) (int, error), error) {
	lengths := make([]int, len(full.Files)+1)
	matches := make([][]int, len(full.Files))
	for i, file := range full.Files {
		count := len(file.Matches)
		sizes, err := arrayLengths(file.Matches)
		if err != nil {
			return nil, err
		}
		matches[i] = sizes
		file.Matches = nil
		data, err := json.Marshal(file)
		if err != nil {
			return nil, err
		}
		size := len(data) + 1
		if count > 0 {
			// Include the field name and the array brackets.
			size += len(`,"matches":[]`) + sizes[count] - 1
		}
		lengths[i+1] = lengths[i] + size
	}
	return func(v any) (int, error) {
		p := v.(SearchContentResult)
		count := len(p.Files)
		n := lengths[count]
		if count > 0 {
			sizes := matches[count-1]
			n -= sizes[len(sizes)-1] - sizes[len(p.Files[count-1].Matches)]
		}
		p.Files = []SearchedFile{}
		return envelopeSize(p, n)
	}, nil
}

func halveText(text string) string {
	end := len(text) / 2
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end]
}
