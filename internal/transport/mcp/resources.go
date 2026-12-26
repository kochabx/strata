package mcp

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

const sourcesURI = "strata://sources"

// SourcesOverview is the strata://sources resource.
type SourcesOverview struct {
	Sources []string       `json:"sources"`
	Nodes   []NodeOverview `json:"nodes"`
}

type NodeOverview struct {
	MachineID  string    `json:"machine_id"`
	Sources    []string  `json:"sources"`
	Version    string    `json:"version,omitzero"`
	LeaseUntil time.Time `json:"lease_until,omitzero"`
}

func (t *tools) sources(ctx context.Context, principal *strata.Principal) (SourcesOverview, error) {
	nodes, err := t.reader.ListNodes(ctx)
	if err != nil {
		return SourcesOverview{}, err
	}
	overview := SourcesOverview{Sources: []string{}, Nodes: []NodeOverview{}}
	if principal != nil {
		overview.Sources = append(overview.Sources, principal.AllowedSources...)
	}
	for _, node := range nodes {
		sources := principal.Sources(node.Sources)
		if len(sources) == 0 {
			continue
		}
		overview.Nodes = append(overview.Nodes, NodeOverview{
			MachineID:  node.MachineID,
			Sources:    sources,
			Version:    node.Version,
			LeaseUntil: node.LeaseUntil,
		})
		overview.Sources = append(overview.Sources, sources...)
	}
	slices.Sort(overview.Sources)
	overview.Sources = slices.Compact(overview.Sources)
	return overview, nil
}

func investigatePrompt(symptom, source, since string, onlineOnly bool) string {
	scope := "Call list_sources first if you need to discover accessible sources. Omit source to search across sources with an unrestricted token, or pass an allowed source."
	if source != "" {
		scope = fmt.Sprintf("Use source %q.", source)
	}
	window := "Pass since to search_content, starting with 24h and widening it only if needed."
	if onlineOnly {
		window = "Pass optional since to search_content if you want to narrow the time window."
	}
	if since != "" {
		window = fmt.Sprintf("Pass since %q to search_content.", since)
	}
	readTarget := "source, name, machine_id, or archive_id"
	if onlineOnly {
		readTarget = "source, name, and machine_id"
	}
	return fmt.Sprintf(`Investigate this target across Strata-managed files: %s

1. %s %s Call search_content with text or regex (use output_mode="files_only" first on broad searches to locate high-hit files). Include before_lines/after_lines when surrounding context helps; omit them for exact lookups.
2. While cursor is non-null, repeat the call with identical arguments. Report any coverage gaps from issues.
3. Use read_file with the returned %s (and from/count or tail) to inspect surrounding lines.
4. Summarize findings with file paths, line numbers, and relevant excerpts.`, symptom, scope, window, readTarget)
}
