package strata

import "testing"

func TestFileFilterValidationAcceptsValidFilter(t *testing.T) {
	filter := Query{
		TimeRange: TimeRange{Start: 10, End: 20},
		Limit:     1000,
	}
	if err := filter.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
}

func TestFileFilterValidationRejectsInvalidTimeRange(t *testing.T) {
	filter := Query{TimeRange: TimeRange{Start: 10, End: 10}}
	if err := filter.Validate(); err == nil {
		t.Fatal("Validate() accepted invalid time range")
	}
}

func TestFileFilterHasCriteriaIgnoresLimit(t *testing.T) {
	if (Query{Limit: DefaultFileLimit}).HasCriteria() {
		t.Fatal("pagination limit must not count as a query criterion")
	}
	if !(Query{Name: "app.log"}).HasCriteria() {
		t.Fatal("file name should count as a query criterion")
	}
}

func TestFileFilterEffectiveLimit(t *testing.T) {
	if got := (Query{}).EffectiveLimit(); got != DefaultFileLimit {
		t.Fatalf("EffectiveLimit() = %d, want %d", got, DefaultFileLimit)
	}
	if got := (Query{Limit: 25}).EffectiveLimit(); got != 25 {
		t.Fatalf("EffectiveLimit() = %d, want 25", got)
	}
}

func TestPageRequestRejectsInvalidLimitsAndCursors(t *testing.T) {
	for _, page := range []PageRequest{{Limit: -1}, {Cursor: "invalid!"}} {
		if err := page.Validate(); err == nil {
			t.Fatalf("invalid page accepted: %+v", page)
		}
	}
	entry := &File{ID: 12, Metadata: FileMetadata{BirthTime: 100}}
	cursor, err := DecodeCursor(EncodeCursor(entry))
	if err != nil || cursor.ID != 12 || cursor.BirthTime != 100 {
		t.Fatalf("cursor=%+v err=%v", cursor, err)
	}
}

func TestPageRequestRejectsExcessiveLimits(t *testing.T) {
	for _, limit := range []int{2000, 1000000} {
		page := PageRequest{Limit: limit}
		if err := page.Validate(); err == nil {
			t.Fatalf("Validate() accepted excessive limit %d", limit)
		}
	}
	page := PageRequest{Limit: MaxPageLimit}
	if err := page.Validate(); err != nil {
		t.Fatalf("Validate() rejected MaxPageLimit %d: %v", MaxPageLimit, err)
	}
	if got := page.EffectiveLimit(); got != MaxPageLimit {
		t.Fatalf("EffectiveLimit() = %d, want %d", got, MaxPageLimit)
	}
}

func TestTimeRangeOverlapsFileSpan(t *testing.T) {
	window := TimeRange{Start: 100, End: 200}
	for _, tc := range []struct {
		birth, modify int64
		want          bool
	}{
		{0, 150, true},    // unknown birth never excludes
		{50, 150, true},   // created before, written during the window
		{50, 250, true},   // spans the whole window
		{120, 130, true},  // inside
		{50, 99, false},   // finished before the window
		{200, 300, false}, // created at the exclusive end
		{150, 0, true},    // no modify time: birth alone
		{90, 0, false},
	} {
		if got := window.Overlaps(tc.birth, tc.modify); got != tc.want {
			t.Errorf("Overlaps(%d, %d) = %v, want %v", tc.birth, tc.modify, got, tc.want)
		}
	}
	if !(TimeRange{}).Overlaps(5, 6) || !(TimeRange{Start: 6}).Overlaps(1, 6) || (TimeRange{End: 1}).Overlaps(1, 6) {
		t.Fatal("open-ended ranges")
	}
}
