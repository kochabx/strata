package fs

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"

	"github.com/kochabx/kit/log"
)

// IgnoreFilter matches ignored file and directory paths by extension or regexp.
type IgnoreFilter struct {
	extensions []string
	regexps    []*regexp.Regexp
}

// NewIgnoreFilter compiles ignore patterns eagerly and returns any invalid regexp error.
func NewIgnoreFilter(patterns []string, extensions []string) (*IgnoreFilter, error) {
	regexps := make([]*regexp.Regexp, 0, len(patterns))
	for _, pattern := range patterns {
		compiled, err := regexp.Compile(pattern)
		if err != nil {
			return nil, fmt.Errorf("compile ignore pattern %q: %w", pattern, err)
		}
		regexps = append(regexps, compiled)
	}
	return &IgnoreFilter{
		extensions: slices.Clone(extensions),
		regexps:    regexps,
	}, nil
}

// ShouldIgnore reports whether path matches an ignored extension or pattern.
func (f *IgnoreFilter) ShouldIgnore(path string) bool {
	if f == nil {
		return false
	}
	ext := filepath.Ext(path)
	if slices.Contains(f.extensions, ext) {
		log.Debug("Path ignored by extension",
			"path", path,
			"extension", ext,
		)
		return true
	}

	for _, regex := range f.regexps {
		if regex.MatchString(path) {
			log.Debug("Path ignored by pattern",
				"path", path,
				"pattern", regex.String(),
			)
			return true
		}
	}

	return false
}
