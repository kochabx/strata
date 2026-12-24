package cluster

import (
	"context"
	"fmt"
	"sync"

	"github.com/kochabx/strata/internal/strata"
)

// Nodes lists live agents.
func (c *Client) Nodes(ctx context.Context) ([]strata.NodeLease, error) {
	return c.nodes.ListActiveNodes(ctx)
}

type nodeSnapshotKey struct{}

type nodeSnapshot struct {
	owner *Client
	once  sync.Once
	nodes []strata.NodeLease
	err   error
}

// WithNodeSnapshot shares one registry lookup across RPCs in a query page.
func (c *Client) WithNodeSnapshot(ctx context.Context) context.Context {
	return context.WithValue(ctx, nodeSnapshotKey{}, &nodeSnapshot{owner: c})
}

func (c *Client) activeNodes(ctx context.Context) ([]strata.NodeLease, error) {
	snapshot, _ := ctx.Value(nodeSnapshotKey{}).(*nodeSnapshot)
	if snapshot == nil || snapshot.owner != c {
		nodes, err := c.nodes.ListActiveNodes(ctx)
		if err == nil {
			c.pruneConns(nodes)
		}
		return nodes, err
	}
	snapshot.once.Do(func() {
		snapshot.nodes, snapshot.err = c.nodes.ListActiveNodes(ctx)
		if snapshot.err == nil {
			c.pruneConns(snapshot.nodes)
		}
	})
	return snapshot.nodes, snapshot.err
}

// Targets selects live agents, optionally by machine, pruned to those that
// serve source.
func (c *Client) Targets(ctx context.Context, machineID, source string) ([]strata.NodeLease, error) {
	nodes, err := c.activeNodes(ctx)
	if err != nil {
		return nil, err
	}
	// Filter into a fresh slice: the lister may hand out a shared, cached slice.
	targets := make([]strata.NodeLease, 0, len(nodes))
	for _, n := range nodes {
		if (machineID == "" || n.MachineID == machineID) && n.Serves(source) {
			targets = append(targets, n)
		}
	}
	return targets, nil
}

func (c *Client) node(ctx context.Context, machineID string) (strata.NodeLease, error) {
	nodes, err := c.Targets(ctx, machineID, "")
	if err != nil {
		return strata.NodeLease{}, err
	}
	if len(nodes) == 0 {
		return strata.NodeLease{}, fmt.Errorf("%w: no live agent for machine %q", strata.ErrNotFound, machineID)
	}
	return nodes[0], nil
}
