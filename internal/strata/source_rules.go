package strata

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp/syntax"
	"strings"
	"time"
)

// Source names are global logical namespaces. Paths are local to each producer.
func ValidateSourceName(name string) error {
	if name == "" || name == "." || !filepath.IsLocal(name) || strings.ContainsAny(name, "/\\") || len(name) > 255 {
		return fmt.Errorf("%w: invalid source name", ErrInvalidInput)
	}
	return nil
}

func ValidateSourcePath(root string) error {
	if !filepath.IsAbs(root) {
		return fmt.Errorf("%w: source path must be absolute", ErrInvalidInput)
	}
	return nil
}

func ValidateDisplay(group, pattern string) error {
	if pattern == "" {
		return nil
	}
	if group == "" {
		return fmt.Errorf("%w: display.match requires display.group", ErrInvalidInput)
	}
	if _, err := syntax.Parse(pattern, syntax.Perl); err != nil {
		return fmt.Errorf("%w: invalid display.match: %v", ErrInvalidInput, err)
	}
	return nil
}

func ValidateReady(minAge, minIdle time.Duration) error {
	if minAge < 0 || minIdle < 0 {
		return fmt.Errorf("%w: ready durations must be non-negative", ErrInvalidInput)
	}
	return nil
}

func (p SourcePolicy) Validate() error {
	if p.Compressed && p.CompressionLevel != nil && (*p.CompressionLevel < MinCompressionLevel || *p.CompressionLevel > MaxCompressionLevel) {
		return fmt.Errorf("%w: invalid zstd level", ErrInvalidInput)
	}
	if p.ExcludedRetention < 0 {
		return fmt.Errorf("%w: retention.excludedMaxAge must be non-negative", ErrInvalidInput)
	}
	for _, group := range []struct {
		name     string
		patterns []string
	}{{"include", p.Include}, {"exclude", p.Exclude}} {
		for i, pattern := range group.patterns {
			if _, err := syntax.Parse(pattern, syntax.Perl); err != nil {
				return fmt.Errorf("%w: match.%s[%d]: invalid pattern: %v", ErrInvalidInput, group.name, i, err)
			}
		}
	}
	return nil
}

// ValidateSources is the single entry point for source business rules. It performs no I/O.
func ValidateSources(sources []SourceConfig) error {
	if len(sources) == 0 {
		return fmt.Errorf("%w: sources must contain at least one source", ErrInvalidInput)
	}
	names := make(map[string]bool, len(sources))
	for i, source := range sources {
		if names[source.Name] {
			return fmt.Errorf("%w: duplicate source %q", ErrInvalidInput, source.Name)
		}
		names[source.Name] = true
		if err := errors.Join(
			ValidateSourceName(source.Name),
			ValidateSourcePath(source.Path),
			ValidateDisplay(source.DisplayGroup, source.DisplayMatch),
			ValidateStore(source.StoreGroup, source.StoreMatch),
			ValidateReady(source.MinAge, source.MinIdle),
			source.Policy.Validate(),
		); err != nil {
			return fmt.Errorf("sources[%d] (%s): %w", i, source.Name, err)
		}
		for _, previous := range sources[:i] {
			if rootContains(previous.Path, source.Path) || rootContains(source.Path, previous.Path) {
				return fmt.Errorf("%w: overlapping source paths %q and %q", ErrInvalidInput, previous.Path, source.Path)
			}
		}
	}
	return nil
}
func rootContains(root, name string) bool {
	relative, err := filepath.Rel(root, name)
	return err == nil && (relative == "." || filepath.IsLocal(relative))
}

// ValidateStore checks the template shape; capture-dependent paths are checked
// again after expansion, before constructing the upload object key.
func ValidateStore(template, pattern string) error {
	if template == "" {
		if pattern != "" {
			return fmt.Errorf("%w: store.match requires store.group", ErrInvalidInput)
		}
		return nil
	}
	if err := ValidateArchivePath(template); err != nil {
		return fmt.Errorf("store.group: %w", err)
	}
	if pattern != "" {
		if _, err := syntax.Parse(pattern, syntax.Perl); err != nil {
			return fmt.Errorf("%w: invalid store.match: %v", ErrInvalidInput, err)
		}
	}
	return nil
}
