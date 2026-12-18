package config

import (
	"os"
	"regexp"
	"strings"
)

var configVariable = regexp.MustCompile(`\$\$\{[^}]*\}|\$\{[A-Za-z_][A-Za-z0-9_]*\}`)

// Expand parsed scalar values so environment contents cannot alter YAML syntax.
func expandConfigValues(value any, path string) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			key = strings.ToLower(key)
			next := key
			if path != "" {
				next = path + "." + key
			}
			out[key] = expandConfigValues(item, next)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = expandConfigValues(item, path)
		}
		return out
	case string:
		switch path {
		case "sources.match.include", "sources.match.exclude", "sources.display.match",
			"sources.display.group", "sources.store.match", "sources.store.group",
			"query.redact.rules.pattern", "query.redact.rules.replacement":
			return v
		}
		return configVariable.ReplaceAllStringFunc(v, func(match string) string {
			if strings.HasPrefix(match, "$$") {
				return match[1:]
			}
			return os.Getenv(match[2 : len(match)-1])
		})
	default:
		return value
	}
}
