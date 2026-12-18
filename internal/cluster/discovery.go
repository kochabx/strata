package cluster

import (
	"cmp"
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/kochabx/kit/log"
	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
)

type DiscoveryConfig struct {
	Client    ClientConfig
	Endpoints []string
	Resolver  func(context.Context, string) ([]string, error)
	TTL       time.Duration
}

type discoveryTarget struct {
	address string
}

type EndpointDiscovery struct {
	routes  map[string]discoveryTarget
	cfg     DiscoveryConfig
	dial    []grpc.DialOption
	breaker *cooldownBreaker

	gate    chan struct{}
	mu      sync.Mutex
	closed  bool
	conns   map[discoveryTarget]*grpc.ClientConn
	nodes   []strata.NodeLease
	expires time.Time
}

func NewEndpointDiscovery(cfg DiscoveryConfig) (*EndpointDiscovery, error) {
	cfg.Endpoints = slices.Clone(cfg.Endpoints)
	if cfg.Resolver == nil {
		cfg.Resolver = net.DefaultResolver.LookupHost
	}
	cfg.TTL = cmp.Or(cfg.TTL, 10*time.Second)
	if cfg.Client.Concurrency <= 0 {
		cfg.Client.Concurrency = 8
	}
	cfg.Client.NodeTimeout = cmp.Or(cfg.Client.NodeTimeout, 5*time.Second)
	dial, err := dialOptions(cfg.Client)
	if err != nil {
		return nil, err
	}
	return &EndpointDiscovery{cfg: cfg, dial: dial, breaker: newCooldownBreaker(cfg.Client.Cooldown), gate: make(chan struct{}, 1), conns: make(map[discoveryTarget]*grpc.ClientConn)}, nil
}

func (d *EndpointDiscovery) ListActiveNodes(ctx context.Context) ([]strata.NodeLease, error) {
	select {
	case d.gate <- struct{}{}:
		defer func() { <-d.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, net.ErrClosed
	}
	if time.Now().Before(d.expires) {
		nodes := cloneLeases(d.nodes)
		d.mu.Unlock()
		return nodes, nil
	}
	d.mu.Unlock()

	targets := d.targets(ctx)
	leases := make([]strata.NodeLease, len(targets))
	sem := make(chan struct{}, d.cfg.Client.Concurrency)
	var wg sync.WaitGroup
	for i, target := range targets {
		if d.breaker.coolingDown(target.address) {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return nil, ctx.Err()
		}
		wg.Go(func() {
			defer func() { <-sem }()
			conn, err := d.connection(target)
			if err != nil {
				return
			}
			nodeCtx, cancel := context.WithTimeout(ctx, d.cfg.Client.NodeTimeout)
			defer cancel()
			info, err := pb.NewAgentServiceClient(conn).Info(nodeCtx, &pb.InfoRequest{})
			if err != nil {
				d.breaker.recordFailure(target.address, err, ctx, nodeCtx)
				return
			}
			if info.GetMachineId() == "" {
				return
			}
			leases[i] = strata.NodeLease{MachineID: info.GetMachineId(), InstanceID: info.GetInstanceId(), Sources: info.GetSources(), Version: info.GetVersion(), AdvertiseURL: target.address}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, net.ErrClosed
	}
	now := time.Now()
	d.expires = now.Add(d.cfg.TTL)
	d.nodes = make([]strata.NodeLease, 0, len(leases))
	active := make(map[discoveryTarget]bool, len(targets))
	d.routes = make(map[string]discoveryTarget, len(leases))
	for i, node := range leases {
		if node.MachineID == "" {
			continue
		}
		active[targets[i]] = true
		if _, ok := d.routes[node.MachineID]; ok {
			continue
		}
		d.routes[node.MachineID] = targets[i]
		node.UpdatedAt = now
		d.nodes = append(d.nodes, node)
	}
	for target, conn := range d.conns {
		if !active[target] {
			_ = conn.Close()
			delete(d.conns, target)
		}
	}
	return cloneLeases(d.nodes), nil
}

func cloneLeases(nodes []strata.NodeLease) []strata.NodeLease {
	out := slices.Clone(nodes)
	for i := range out {
		out[i].Sources = slices.Clone(out[i].Sources)
	}
	return out
}

func (d *EndpointDiscovery) targets(ctx context.Context) []discoveryTarget {
	var targets []discoveryTarget
	seen := make(map[discoveryTarget]bool)
	add := func(target discoveryTarget) {
		if !seen[target] {
			targets = append(targets, target)
			seen[target] = true
		}
	}
	for _, endpoint := range d.cfg.Endpoints {
		address, dns := strings.CutPrefix(endpoint, "dns:///")
		if !dns {
			add(discoveryTarget{address: address})
			continue
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			continue
		}
		dnsCtx, cancel := context.WithTimeout(ctx, d.cfg.Client.NodeTimeout)
		hosts, err := d.cfg.Resolver(dnsCtx, host)
		cancel()
		if err != nil {
			log.Warn("Resolve cluster endpoint", "host", host, "error", err)
			continue
		}
		hosts = slices.Clone(hosts)
		slices.Sort(hosts)
		for _, ip := range hosts {
			target := discoveryTarget{address: net.JoinHostPort(ip, port)}
			add(target)
		}
	}
	return targets
}

func (d *EndpointDiscovery) connection(target discoveryTarget) (*grpc.ClientConn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, net.ErrClosed
	}
	if conn := d.conns[target]; conn != nil {
		return conn, nil
	}
	conn, err := grpc.NewClient("passthrough:///"+target.address, d.dial...)
	if err != nil {
		return nil, err
	}
	d.conns[target] = conn
	return conn, nil
}

func (d *EndpointDiscovery) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	var errs []error
	for _, conn := range d.conns {
		errs = append(errs, conn.Close())
	}
	clear(d.conns)
	return errors.Join(errs...)
}

func (d *EndpointDiscovery) nodeConnection(node strata.NodeLease) (*grpc.ClientConn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, net.ErrClosed
	}
	target := d.routes[node.MachineID]
	if conn := d.conns[target]; conn != nil && target.address == node.AdvertiseURL {
		for _, current := range d.nodes {
			if current.MachineID == node.MachineID && current.InstanceID == node.InstanceID {
				return conn, nil
			}
		}
	}
	return nil, strata.ErrNotFound
}
