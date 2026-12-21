package input

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func TimeRange(lookback, start, end string, startUnix, endUnix *int64) (strata.TimeRange, error) {
	var r strata.TimeRange
	lookback, start, end = strings.TrimSpace(lookback), strings.TrimSpace(start), strings.TrimSpace(end)
	if lookback != "" && (start != "" || end != "" || startUnix != nil || endUnix != nil) {
		return r, fmt.Errorf("%w: range cannot be used with start or end bounds", strata.ErrInvalidInput)
	}
	if start != "" && startUnix != nil {
		return r, fmt.Errorf("%w: start and start_unix cannot both be set", strata.ErrInvalidInput)
	}
	if end != "" && endUnix != nil {
		return r, fmt.Errorf("%w: end and end_unix cannot both be set", strata.ErrInvalidInput)
	}
	var err error
	if lookback != "" {
		if r.Start, err = ParseLookbackStart(lookback); err != nil {
			return r, fmt.Errorf("%w: parse range: %v", strata.ErrInvalidInput, err)
		}
	}
	if start != "" {
		if r.Start, err = ParseStartDate(start); err != nil {
			return r, fmt.Errorf("%w: parse start: %v", strata.ErrInvalidInput, err)
		}
	}
	if end != "" {
		if r.End, err = ParseEndDate(end); err != nil {
			return r, fmt.Errorf("%w: parse end: %v", strata.ErrInvalidInput, err)
		}
	}
	if startUnix != nil {
		r.Start = *startUnix
	}
	if endUnix != nil {
		r.End = *endUnix
	}
	return r, r.Validate()
}

// windowBound parses since or until: a lookback from now (6h, 7d) or a time.
// Bare numbers are refused: an agent may mean Unix seconds or a lookback.
func windowBound(name, value string, now time.Time, parseTime func(string) (int64, error)) (int64, error) {
	value = strings.TrimSpace(value)
	if _, err := strconv.ParseFloat(value, 64); err == nil {
		return 0, fmt.Errorf("%w: %s %q needs a unit or a date, e.g. 6h, 7d or 2026-12-03T20:00:00+08:00", strata.ErrInvalidInput, name, value)
	}
	if at, err := ParseLookbackStartAt(value, now); err == nil {
		return at, nil
	}
	at, err := parseTime(value)
	if err != nil {
		return 0, fmt.Errorf("%w: %s %q is neither a lookback such as 6h or 7d nor a time such as 2026-12-03T20:00:00+08:00", strata.ErrInvalidInput, name, value)
	}
	return at, nil
}

func RelativeTimeRange(since, until string, now time.Time) (strata.TimeRange, error) {
	var r strata.TimeRange
	var err error
	if strings.TrimSpace(since) != "" {
		r.Start, err = windowBound("since", since, now, ParseStartDate)
		if err != nil {
			return r, err
		}
	}
	if strings.TrimSpace(until) != "" {
		r.End, err = windowBound("until", until, now, ParseEndDate)
		if err != nil {
			return r, err
		}
	}
	return r, r.Validate()
}
