package ingest

import "testing"

func TestUploadFilterSelection(t *testing.T) {
	f, err := NewUploadFilter([]string{`\.log$`}, []string{`(^|/)debug\.log$`})
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]bool{
		"app.log":           true,
		"service/app.log":   true,
		"service/debug.log": false,
		"app.tmp":           false,
		`service\debug.log`: false,
	} {
		if got := f.Matches(path); got != want {
			t.Fatalf("%q: %v want %v", path, got, want)
		}
	}
	empty, err := NewUploadFilter(nil, nil)
	if err != nil || !empty.Matches("anything") {
		t.Fatal("empty includes should match all")
	}
	if _, err := NewUploadFilter([]string{"["}, nil); err == nil {
		t.Fatal("invalid include accepted")
	}
	if _, err := NewUploadFilter(nil, []string{"["}); err == nil {
		t.Fatal("invalid exclude accepted")
	}
}
