package cmd

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/app"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/cobra"
)

func TestThawCommand(t *testing.T) {
	for _, tc := range []struct {
		name  string
		args  []string
		valid bool
	}{
		{"no-filter", nil, false},
		{"no-pagination", []string{"--source", "global", "--limit", "1"}, false},
		{"bad-workers", []string{"--source", "global", "--workers", "0"}, false},
		{"bad-mode", []string{"--source", "global", "--mode", "versions"}, false},
		{"bad-days", []string{"--source", "global", "--days", "0"}, false},
		{"bad-tier", []string{"--source", "global", "--tier", "fast"}, false},
		{"bad-timeout", []string{"--source", "global", "--timeout", "-1s"}, false},
		{"request", []string{"--source", "global", "--days", "5", "--tier", "Bulk"}, true},
		{"status", []string{"--source", "global", "--status"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			command := newThawCommand(func(ctx context.Context, path string, request app.ThawCommand, emit func(app.ThawResult) error) error {
				called = true
				if request.Criteria.SourceName != "global" || request.Mode != "" {
					t.Fatalf("request=%+v", request)
				}
				if tc.name == "status" && !request.StatusOnly {
					t.Fatal("not status only")
				}
				if tc.name == "request" && (request.Options.Days != 5 || request.Options.Tier != "Bulk") {
					t.Fatal("wrong options")
				}
				return emit(app.ThawResult{Source: "global", Status: strata.ThawStatus{State: strata.ThawInProgress}})
			})
			parent := &cobra.Command{Use: "storage"}
			parent.PersistentFlags().Duration("timeout", 2*time.Minute, "")
			parent.AddCommand(command)
			var out bytes.Buffer
			parent.SetOut(&out)
			parent.SetErr(&out)
			parent.SetArgs(append([]string{"thaw"}, tc.args...))
			err := parent.Execute()
			if (err == nil) != tc.valid || called != tc.valid {
				t.Fatalf("called=%v err=%v output=%s", called, err, out.String())
			}
			if tc.valid && !jsontext.Value(bytes.TrimSpace(out.Bytes())).IsValid() {
				t.Fatalf("invalid JSON: %s", out.String())
			}
		})
	}
}
