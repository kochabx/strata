package ingest

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/kochabx/strata/internal/strata"
)

type sourceScan struct {
	source *strata.SourceConfig
	path   string
}

func (p *Planner) resolveScans(req *Command) ([]sourceScan, error) {
	if req == nil {
		return nil, fmt.Errorf("%w: archive request is nil", strata.ErrInvalidInput)
	}
	if req.SourceName != "" && p.sourceByName(req.SourceName) == nil {
		return nil, fmt.Errorf("%w: unknown source %q", strata.ErrInvalidInput, req.SourceName)
	}
	var scans []sourceScan
	if len(req.Paths) == 0 {
		for i := range p.config.Sources {
			source := &p.config.Sources[i]
			if req.SourceName == "" || req.SourceName == source.Name {
				scans = append(scans, sourceScan{source: source, path: source.Path})
			}
		}
		return scans, nil
	}
	roots := map[string]string{}
	for _, input := range req.Paths {
		absolute, err := filepath.Abs(input)
		if err != nil {
			return nil, err
		}
		source := p.sourceForPath(absolute, req.SourceName)
		if source == nil {
			return nil, fmt.Errorf("%w: path %q is outside configured sources", strata.ErrInvalidInput, input)
		}
		resolvedRoot := roots[source.Name]
		if resolvedRoot == "" {
			resolvedRoot, err = filepath.EvalSymlinks(source.Path)
			if err != nil {
				return nil, err
			}
			roots[source.Name] = resolvedRoot
		}
		path, err := resolveScanPath(absolute, source.Path, resolvedRoot)
		if err != nil {
			return nil, err
		}
		scans = coalesceScans(scans, sourceScan{source: source, path: path})
	}
	return scans, nil
}

func (p *Planner) sourceForPath(path, selected string) *strata.SourceConfig {
	for i := range p.config.Sources {
		source := &p.config.Sources[i]
		if (selected == "" || selected == source.Name) && withinRoot(source.Path, path) {
			return source
		}
	}
	return nil
}

func resolveScanPath(path, root, resolvedRoot string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.IsDir() && !info.Mode().IsRegular() {
		return "", fmt.Errorf("%w: path must be a regular file or directory: %s", strata.ErrInvalidInput, path)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	if !withinRoot(resolvedRoot, resolved) {
		return "", fmt.Errorf("%w: path resolves outside source root", strata.ErrInvalidInput)
	}
	relative, err := filepath.Rel(resolvedRoot, resolved)
	if err != nil {
		return "", err
	}
	// Normalize internal directory aliases before naming and deduplication.
	return filepath.Join(root, relative), nil
}

func coalesceScans(scans []sourceScan, next sourceScan) []sourceScan {
	for _, previous := range scans {
		if withinRoot(previous.path, next.path) {
			return scans
		}
	}
	kept := scans[:0]
	for _, previous := range scans {
		if !withinRoot(next.path, previous.path) {
			kept = append(kept, previous)
		}
	}
	return append(kept, next)
}
