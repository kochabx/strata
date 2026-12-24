package cluster

import (
	"errors"
	"fmt"
	"net"

	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
)

type agentConnection struct {
	instance string
	client   *grpc.ClientConn
}

// Close releases all agent connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var errs []error
	for key, conn := range c.conns {
		errs = append(errs, conn.client.Close())
		delete(c.conns, key)
	}
	return errors.Join(errs...)
}

// conn returns the shared connection to a node instance. A new instance of
// the same machine replaces (and closes) the previous instance's connection.
func (c *Client) conn(node strata.NodeLease) (*grpc.ClientConn, error) {
	if provider, ok := c.nodes.(endpointProvider); ok {
		return provider.nodeConnection(node)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, net.ErrClosed
	}
	active := c.conns[node.MachineID]
	c.mu.Unlock()
	if active.client != nil && active.instance == node.InstanceID {
		return active.client, nil
	}

	conn, err := grpc.NewClient(node.AdvertiseURL, c.dial...)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", node.MachineID, err)
	}

	var evicted *grpc.ClientConn
	defer func() {
		if evicted != nil {
			_ = evicted.Close()
		}
	}()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		evicted = conn
		return nil, net.ErrClosed
	}
	current := c.conns[node.MachineID]
	if current.client != nil && current.instance == node.InstanceID {
		evicted = conn
		return current.client, nil
	}
	evicted = current.client
	c.conns[node.MachineID] = agentConnection{instance: node.InstanceID, client: conn}
	return conn, nil
}

// pruneConns closes cached connections for machines no longer present in active.
func (c *Client) pruneConns(active []strata.NodeLease) {
	if _, ok := c.nodes.(endpointProvider); ok {
		return
	}
	live := make(map[string]struct{}, len(active))
	for _, n := range active {
		live[n.MachineID] = struct{}{}
	}
	var stale []*grpc.ClientConn
	c.mu.Lock()
	if !c.closed {
		for machineID, entry := range c.conns {
			if _, ok := live[machineID]; !ok {
				stale = append(stale, entry.client)
				delete(c.conns, machineID)
			}
		}
	}
	c.mu.Unlock()
	for _, conn := range stale {
		_ = conn.Close()
	}
}
