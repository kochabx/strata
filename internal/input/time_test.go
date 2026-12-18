package input

import (
	"testing"
	"time"
)

func TestParseLookbackStartAtUsesProvidedTime(t *testing.T) {
	now := time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC)
	got, err := ParseLookbackStartAt("1h", now)
	if err != nil {
		t.Fatal(err)
	}
	want := now.Add(-time.Hour).Unix()
	if got != want {
		t.Fatalf("ParseLookbackStartAt() = %d, want %d", got, want)
	}
}

func TestParseDuration(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want time.Duration
	}{
		{name: "plain seconds", in: "3600", want: time.Hour},
		{name: "trimmed uppercase days", in: " 7D ", want: 7 * 24 * time.Hour},
		{name: "go duration uppercase", in: "30M", want: 30 * time.Minute},
		{name: "seconds suffix", in: "90s", want: 90 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseDuration(tt.in)
			if err != nil {
				t.Fatalf("parseDuration() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("parseDuration() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseStartAndEndDate(t *testing.T) {
	loc := time.Local

	start, err := ParseStartDate("2024-12-31")
	if err != nil {
		t.Fatalf("ParseStartDate() error = %v", err)
	}
	wantStart := time.Date(2024, 12, 31, 0, 0, 0, 0, loc).Unix()
	if start != wantStart {
		t.Fatalf("ParseStartDate() = %d, want %d", start, wantStart)
	}

	end, err := ParseEndDate("2024-12-31")
	if err != nil {
		t.Fatalf("ParseEndDate(date) error = %v", err)
	}
	wantEnd := time.Date(2025, 1, 1, 0, 0, 0, 0, loc).Unix()
	if end != wantEnd {
		t.Fatalf("ParseEndDate(date) = %d, want %d", end, wantEnd)
	}

	end, err = ParseEndDate("2024-12-31 23:59:59")
	if err != nil {
		t.Fatalf("ParseEndDate(datetime) error = %v", err)
	}
	if end != wantEnd {
		t.Fatalf("ParseEndDate(datetime) = %d, want %d", end, wantEnd)
	}
}

func TestDateOnlyLayout(t *testing.T) {
	if !dateOnlyLayout("2006-01-02") {
		t.Fatal("expected plain date to be date-only")
	}
	if dateOnlyLayout(time.RFC3339) {
		t.Fatal("expected RFC3339 midnight to be datetime")
	}
	if dateOnlyLayout("2006-01-02 15:04:05") {
		t.Fatal("expected explicit midnight to be datetime")
	}
}

func TestDurationCombinationsAndBounds(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"1h30s":                 time.Hour + 30*time.Second,
		"100ms":                 100 * time.Millisecond,
		"1w2d3h4m5.5s":          219*time.Hour + 4*time.Minute + 5500*time.Millisecond,
		"1.5d":                  36 * time.Hour,
		"0.25":                  250 * time.Millisecond,
		"9223372036854775807ns": time.Duration(1<<63 - 1),
	} {
		got, err := parseDuration(value)
		if err != nil || got != want {
			t.Errorf("parseDuration(%q) = %v, %v; want %v", value, got, err, want)
		}
	}
	for _, value := range []string{
		"",
		"-1",
		"-1h",
		"1h garbage",
		"1mo",
		"9223372036854775808ns",
		"999999999999999999999d",
	} {
		if _, err := parseDuration(value); err == nil {
			t.Errorf("accepted invalid duration %q", value)
		}
	}
}

func TestParseTimeFormats(t *testing.T) {
	loc := time.FixedZone("local", 8*3600)
	for _, tt := range []struct {
		value    string
		dateOnly bool
	}{
		{"2024-10-02", true},
		{"October 2, 2024", true},
		{"20241002", true},
		{"20241002000000", false},
		{"2024-10-02T00:00:00Z", false},
		{"2024-10-02 00:00:00", false},
		{"1727827200", false},
		{"1727827200000", false},
		{"1727827200000000", false},
		{"1727827200000000000", false},
	} {
		got, err := ParseTime(tt.value, loc)
		if err != nil {
			t.Errorf("ParseTime(%q): %v", tt.value, err)
			continue
		}
		if got.DateOnly != tt.dateOnly {
			t.Errorf("ParseTime(%q).DateOnly = %v", tt.value, got.DateOnly)
		}
		if len(tt.value) >= 10 && tt.value[:10] == "1727827200" && got.Time.Unix() != 1727827200 {
			t.Errorf("incorrect Unix conversion for %q: %v", tt.value, got.Time)
		}
		if tt.dateOnly && got.Time.Location() != loc {
			t.Errorf("lost local timezone for %q", tt.value)
		}
	}
	got, err := ParseTime("02年10月2024日", loc, "02年01月2006日")
	if err != nil || !got.DateOnly || got.Time.Day() != 2 || got.Time.Month() != 10 {
		t.Fatalf("custom layout: %+v, %v", got, err)
	}
	for _, value := range []string{"", "invalid", "2024-02-30"} {
		if _, err := ParseTime(value, loc); err == nil {
			t.Errorf("accepted invalid date %q", value)
		}
	}
}

func TestDateEndAcrossDST(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseTime("2024-03-10", loc)
	if err != nil {
		t.Fatal(err)
	}
	if got := parsed.Time.AddDate(0, 0, 1).Sub(parsed.Time); got != 23*time.Hour {
		t.Fatalf("calendar day = %v", got)
	}
}
