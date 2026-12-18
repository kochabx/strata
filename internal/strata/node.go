package strata

import (
	"fmt"
	"slices"
	"time"
)

// Location tells whether a file is read from a node's local disk or from the archive.
type Location string

const (
	LocationLocal    Location = "local"
	LocationArchived Location = "archived"
)

// Scope selects which locations a query covers.
type Scope string

const (
	ScopeAll      Scope = "all"
	ScopeLocal    Scope = "local"
	ScopeArchived Scope = "archived"
)

// ParseScope accepts "", all, local or archived; empty means all.
func ParseScope(value string) (Scope, error) {
	switch Scope(value) {
	case "":
		return ScopeAll, nil
	case ScopeAll, ScopeLocal, ScopeArchived:
		return Scope(value), nil
	}
	return "", fmt.Errorf("%w: scope must be all, local or archived", ErrInvalidInput)
}

// Includes reports whether the scope covers a location.
func (s Scope) Includes(location Location) bool {
	return s == "" || s == ScopeAll || string(s) == string(location)
}

// NodeLease is an agent's registration in the cluster.
type NodeLease struct {
	MachineID    string    `json:"machine_id"`
	InstanceID   string    `json:"instance_id"`
	AdvertiseURL string    `json:"advertise_url"`
	Sources      []string  `json:"sources"`
	Version      string    `json:"version,omitzero"`
	LeaseUntil   time.Time `json:"lease_until"`
	UpdatedAt    time.Time `json:"updated_at,omitzero"`
}

// Serves reports whether the node hosts the named source; empty matches all.
func (n NodeLease) Serves(source string) bool {
	if source == "" {
		return true
	}
	return slices.Contains(n.Sources, source)
}
