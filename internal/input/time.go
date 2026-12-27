package input

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"time"

	"github.com/araddon/dateparse"
)

var (
	durationUnits = map[string]time.Duration{
		"ns": time.Nanosecond,
		"us": time.Microsecond,
		"µs": time.Microsecond,
		"μs": time.Microsecond,
		"ms": time.Millisecond,
		"s":  time.Second,
		"m":  time.Minute,
		"h":  time.Hour,
		"d":  24 * time.Hour,
		"w":  7 * 24 * time.Hour,
	}
	dateOnlyMidnight = time.Date(2006, 1, 2, 0, 0, 0, 0, time.UTC)
	dateOnlySample   = time.Date(2006, 1, 2, 15, 4, 5, 123456789, time.FixedZone("OTHER", 3600))
)

// ParseLookbackStart parses a relative lookback (e.g. "7d", "24h", "3600", "30m")
// and returns the Unix timestamp of now minus that duration.
func ParseLookbackStart(scope string) (int64, error) {
	return ParseLookbackStartAt(scope, time.Now())
}

// ParseLookbackStartAt parses a relative lookback against the provided reference time.
func ParseLookbackStartAt(scope string, now time.Time) (int64, error) {
	duration, err := parseDuration(scope)
	if err != nil {
		return 0, fmt.Errorf("failed to parse lookback %s: %w", scope, err)
	}
	return now.Add(-duration).Unix(), nil
}

// parseDuration accepts non-negative seconds or compound durations, without overflow.
func parseDuration(s string) (time.Duration, error) {
	orig := s
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return 0, errors.New("duration cannot be empty")
	}
	// Bare non-negative decimal numbers default to seconds.
	if isPlainDecimal(s) {
		s += "s"
	}
	var total uint64
	for len(s) > 0 {
		// Parse integer part.
		var intPart uint64
		hasDigit := false
		i := 0
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			hasDigit = true
			d := uint64(s[i] - '0')
			if intPart > (math.MaxInt64-d)/10 {
				return 0, errors.New("duration exceeds time.Duration range")
			}
			intPart = intPart*10 + d
			i++
		}
		var fracPart uint64
		var fracScale uint64 = 1
		if i < len(s) && s[i] == '.' {
			i++
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				hasDigit = true
				if fracScale <= 1e12 {
					fracPart = fracPart*10 + uint64(s[i]-'0')
					fracScale *= 10
				}
				i++
			}
		}
		if !hasDigit || i == len(s) {
			return 0, fmt.Errorf("invalid duration %q", orig)
		}
		s = s[i:]

		unitEnd := 0
		for unitEnd < len(s) && (s[unitEnd] < '0' || s[unitEnd] > '9') && s[unitEnd] != '.' {
			unitEnd++
		}
		unit, ok := durationUnits[s[:unitEnd]]
		if !ok {
			return 0, fmt.Errorf("invalid duration %q", orig)
		}
		s = s[unitEnd:]

		u := uint64(unit)
		if intPart > math.MaxInt64/u {
			return 0, errors.New("duration exceeds time.Duration range")
		}
		ns := intPart * u
		if fracPart > 0 {
			// Compute (fracPart * u) / fracScale without overflow.
			hi, lo := bits.Mul64(fracPart, u)
			if hi >= fracScale {
				return 0, errors.New("duration exceeds time.Duration range")
			}
			fracNS, _ := bits.Div64(hi, lo, fracScale)
			if ns > math.MaxInt64-fracNS {
				return 0, errors.New("duration exceeds time.Duration range")
			}
			ns += fracNS
		}
		if total > math.MaxInt64-ns {
			return 0, errors.New("duration exceeds time.Duration range")
		}
		total += ns
	}
	return time.Duration(total), nil
}

func isPlainDecimal(s string) bool {
	hasDigit := false
	hasDot := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
			hasDigit = true
		case c == '.' && !hasDot:
			hasDot = true
		default:
			return false
		}
	}
	return hasDigit
}

// ParseStartDate parses a date/time string into a Unix timestamp in local time.
func ParseStartDate(dateStr string) (int64, error) {
	parsedTime, _, err := parseLocalDate(dateStr)
	if err != nil {
		return 0, err
	}
	return parsedTime.Unix(), nil
}

// ParseEndDate parses an end date/time as an exclusive upper bound.
// Date-only inputs advance to the next midnight; timestamp inputs advance by one second
// so the specified second remains inclusive.
func ParseEndDate(dateStr string) (int64, error) {
	parsedTime, dateOnly, err := parseLocalDate(dateStr)
	if err != nil {
		return 0, err
	}
	if dateOnly {
		return parsedTime.AddDate(0, 0, 1).Unix(), nil
	}
	return parsedTime.Add(time.Second).Unix(), nil
}

// ParsedTime preserves date precision for calendar-aware range boundaries.
type ParsedTime struct {
	Time     time.Time
	DateOnly bool
}

// ParseTime uses explicit Go layouts when supplied, otherwise detects common date
// formats and Unix seconds/milliseconds/microseconds/nanoseconds. Zone-less values
// use loc (time.Local when nil). Ambiguous numeric dates use month/day order;
// provide a layout to select another order. Explicit layouts bypass detection.
func ParseTime(value string, loc *time.Location, layouts ...string) (ParsedTime, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return ParsedTime{}, errors.New("date cannot be empty")
	}
	if loc == nil {
		loc = time.Local
	}

	if len(layouts) > 0 {
		for _, layout := range layouts {
			if parsed, err := time.ParseInLocation(layout, value, loc); err == nil {
				return ParsedTime{Time: parsed, DateOnly: dateOnlyLayout(layout)}, nil
			}
		}
		return ParsedTime{}, fmt.Errorf("date %q does not match supplied layouts", value)
	}
	if parsed, ok := parseUnixTime(value, loc); ok {
		return ParsedTime{Time: parsed}, nil
	}

	layout, err := dateparse.ParseFormat(value)
	if err != nil {
		return ParsedTime{}, fmt.Errorf("parse date %q: %w", value, err)
	}
	parsed, err := time.ParseInLocation(layout, value, loc)
	if err != nil {
		// Fall back to dateparse.ParseIn for formats whose inferred layout needs dateparse's parser.
		parsed, err = dateparse.ParseIn(value, loc)
		if err != nil {
			return ParsedTime{}, fmt.Errorf("parse date %q: %w", value, err)
		}
	}
	return ParsedTime{Time: parsed, DateOnly: dateOnlyLayout(layout)}, nil
}

// parseUnixTime identifies the timestamp unit by the number of digits.
func parseUnixTime(value string, loc *time.Location) (time.Time, bool) {
	timestamp, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, false
	}

	digits := strings.TrimPrefix(strings.TrimPrefix(value, "-"), "+")
	var parsed time.Time
	switch len(digits) {
	case 10:
		parsed = time.Unix(timestamp, 0)
	case 13:
		parsed = time.UnixMilli(timestamp)
	case 16:
		parsed = time.UnixMicro(timestamp)
	case 19:
		parsed = time.Unix(0, timestamp)
	default:
		return time.Time{}, false
	}

	return parsed.In(loc), !parsed.IsZero()
}

func dateOnlyLayout(layout string) bool {
	// Compare formatting across clock and zone changes, avoiding substring guesses
	// that confuse month names (October) with time components.
	return dateOnlyMidnight.Format(layout) == dateOnlySample.Format(layout)
}

func parseLocalDate(value string) (time.Time, bool, error) {
	parsed, err := ParseTime(value, time.Local)
	return parsed.Time, parsed.DateOnly, err
}
