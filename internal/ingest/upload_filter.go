package ingest

import (
	"fmt"
	"regexp"
	"strings"
)

// UploadFilter chooses uploads only; excluded files can still expire locally.
type UploadFilter struct{ include, exclude []*regexp.Regexp }

func NewUploadFilter(include, exclude []string) (*UploadFilter, error) {
	f := &UploadFilter{}
	for _, set := range []struct {
		patterns []string
		target   *[]*regexp.Regexp
	}{
		{include, &f.include},
		{exclude, &f.exclude},
	} {
		for _, pattern := range set.patterns {
			re, err := regexp.Compile(pattern)
			if err != nil {
				return nil, fmt.Errorf("invalid upload pattern %q: %w", pattern, err)
			}
			*set.target = append(*set.target, re)
		}
	}
	return f, nil
}

func (f *UploadFilter) Matches(path string) bool {
	if f == nil {
		return true
	}
	path = strings.ReplaceAll(path, "\\", "/")
	for _, re := range f.exclude {
		if re.MatchString(path) {
			return false
		}
	}
	if len(f.include) == 0 {
		return true
	}
	for _, re := range f.include {
		if re.MatchString(path) {
			return true
		}
	}
	return false
}
