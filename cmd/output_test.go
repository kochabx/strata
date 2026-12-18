package cmd

import (
	"bytes"
	"encoding/json/jsontext"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestOutputFormatFlag(t *testing.T) {
	for _, format := range []string{"text", "json", "yaml"} {
		t.Run(format, func(t *testing.T) {
			command := &cobra.Command{
				Use: "test",
				RunE: func(cmd *cobra.Command, _ []string) error {
					return newResultEncoder(cmd).Encode(map[string]string{"status": "ready"})
				},
			}
			command.Flags().VarP(new(outputFormat), "output", "o", "format")
			var out bytes.Buffer
			command.SetOut(&out)
			command.SetErr(&out)
			command.SetArgs([]string{"-o", format})
			err := command.Execute()
			if format == "yaml" {
				if err == nil {
					t.Fatal("invalid format accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if format == "json" && !jsontext.Value(out.Bytes()).IsValid() {
				t.Fatalf("invalid JSON: %s", out.String())
			}
			if format == "text" && (jsontext.Value(out.Bytes()).IsValid() || !strings.Contains(out.String(), "ready")) {
				t.Fatalf("unexpected text: %s", out.String())
			}
		})
	}
}
