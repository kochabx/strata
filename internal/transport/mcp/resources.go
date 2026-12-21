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
		if len(sources) == 0 && len(node.Sources) > 0 {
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

func investigatePrompt(symptom, source, since string) string {
	scope := "Call list_sources first if you need to discover accessible sources. Omit source to search across sources with an unrestricted token, or pass an allowed source."
	if source != "" {
		scope = fmt.Sprintf("Use source %q.", source)
	}
	window := "Pass since to search_content, starting with 24h and widening it only if needed."
	if since != "" {
		window = fmt.Sprintf("Pass since %q to search_content.", since)
	}
	return fmt.Sprintf(`Investigate this problem in the logs: %s

1. %s %s Call search_content with a literal or regex. Request context lines for error investigation; omit them for an exact lookup.
2. While cursor is non-null, pass it with the same arguments. Report any coverage issues.
3. Use read_file with the returned source, name, machine_id or archive_id (and line numbers) when you need surrounding log lines.
4. Summarize the evidence with file names, line numbers, and matching excerpts.`, symptom, scope, window)
}
