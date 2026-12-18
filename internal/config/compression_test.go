package config

import (
	"strings"
	"testing"
)

func TestCompressionLevelConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		level      int
		invalid    bool
	}{
		{name: "omitted"},
		{name: "disabled", yaml: "0"},
		{name: "fast", yaml: "1", level: 1},
		{name: "maximum", yaml: "22", level: 22},
		{name: "old map", yaml: "{enabled: true, level: 3}", invalid: true},
		{name: "boolean", yaml: "true", invalid: true},
		{name: "fraction", yaml: "1.5", invalid: true},
		{name: "out of range", yaml: "23", invalid: true},
		{name: "negative", yaml: "-1", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := "sources:\n  - name: logs\n    path: /tmp\n"
			if tc.yaml != "" {
				body += "    compression: " + tc.yaml + "\n"
			}
			cfg, err := LoadPreview(t.Context(), writeSettings(t, body))
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "compression") {
					t.Fatalf("invalid compression: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			policy := cfg.Sources[0].Domain().Policy
			if tc.level == 0 {
				if policy.Compressed || policy.CompressionLevel != nil {
					t.Fatalf("disabled policy: %+v", policy)
				}
			} else if !policy.Compressed || policy.CompressionLevel == nil || *policy.CompressionLevel != tc.level {
				t.Fatalf("compressed policy: %+v", policy)
			}
		})
	}
}
