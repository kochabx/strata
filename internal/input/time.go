package input

import (
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/araddon/dateparse"
)

// ParseLookbackStart 解析相对时间范围字符串，返回开始时间的Unix时间戳
// （当前时间减去指定的持续时间）。
//
// 支持的格式:
//   - "7d" - 7天前
//   - "24h" - 24小时前
//   - "3600" - 3600秒前（纯数字被视为秒）
//   - "30m" - 30分钟前（任何Go duration格式）
//
// 返回计算出的开始时间的Unix时间戳。
func ParseLookbackStart(scope string) (int64, error) {
	return ParseLookbackStartAt(scope, time.Now())
}

func ParseLookbackStartAt(scope string, now time.Time) (int64, error) {
	duration, err := parseDuration(scope)
	if err != nil {
		return 0, fmt.Errorf("failed to parse lookback %s: %w", scope, err)
	}

	return now.Add(-duration).Unix(), nil
}

// durationPart matches fixed-length units; days and weeks mean 24 and 168 hours.
var durationPart = regexp.MustCompile(`^(?i)([0-9]+(?:\.[0-9]*)?|\.[0-9]+)(ns|us|µs|μs|ms|s|m|h|d|w)`)

// parseDuration accepts non-negative seconds or compound durations, without overflow.
func parseDuration(s string) (time.Duration, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return 0, errors.New("duration cannot be empty")
	}
	if _, ok := new(big.Rat).SetString(s); ok && !strings.ContainsAny(s, "/eE") {
		s += "s"
	}
	units := map[string]time.Duration{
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
	total := new(big.Rat)
	for len(s) > 0 {
		match := durationPart.FindStringSubmatch(s)
		if match == nil {
			return 0, fmt.Errorf("invalid duration %q", s)
		}
		number, unit := match[1], match[2]
		value, _ := new(big.Rat).SetString(number)
		value.Mul(value, new(big.Rat).SetInt64(int64(units[unit])))
		total.Add(total, value)
		s = s[len(match[0]):]
	}
	nanos := new(big.Int).Quo(total.Num(), total.Denom())
	if !nanos.IsInt64() {
		return 0, errors.New("duration exceeds time.Duration range")
	}
	return time.Duration(nanos.Int64()), nil
}

// ParseStartDate 使用灵活的日期解析将开始时间解析为Unix时间戳。
//
// 此函数可以处理各种日期格式，包括:
//   - ISO 8601: "2006-01-02T15:04:05Z"
//   - RFC 3339: "2006-01-02T15:04:05Z07:00"
//   - 常见格式: "2006-01-02", "2006/01/02", "Jan 2, 2006"
//
// 返回本地时区解析的日期的Unix时间戳。
func ParseStartDate(dateStr string) (int64, error) {
	parsedTime, _, err := parseLocalDate(dateStr)
	if err != nil {
		return 0, err
	}

	return parsedTime.Unix(), nil
}

// ParseEndDate 将结束时间解析为半开区间的上界。
// 纯日期输入会扩展到下一天零点，例如 "2024-12-31" -> "2025-01-01 00:00:00"。
// 带具体时间的输入会向后扩展一秒，以保持用户传入的结束秒为包含语义。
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
	parsed, err := dateparse.ParseIn(value, loc)
	if err != nil {
		return ParsedTime{}, fmt.Errorf("parse date %q: %w", value, err)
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
	midnight := time.Date(2006, 1, 2, 0, 0, 0, 0, time.UTC)
	withTimeAndZone := time.Date(2006, 1, 2, 15, 4, 5, 123456789, time.FixedZone("OTHER", 3600))
	return midnight.Format(layout) == withTimeAndZone.Format(layout)
}

func parseLocalDate(value string) (time.Time, bool, error) {
	parsed, err := ParseTime(value, time.Local)
	return parsed.Time, parsed.DateOnly, err
}
