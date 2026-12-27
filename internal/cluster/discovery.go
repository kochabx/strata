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
	routes    map[string]discoveryTarget
	instances map[string]string
	cfg    DiscoveryConfig
	dial   []grpc.DialOption
	cb     *cooldownBreaker

	gate       chan struct{}
	baseCtx    context.Context
	cancelBase context.CancelFunc
	mu         sync.RWMutex
	closed  bool
	conns   map[discoveryTarget]*grpc.ClientConn
	misses  map[discoveryTarget]int
	active  map[discoveryTarget]bool
	nodes   []strata.NodeLease
	expires time.Time
}

func (d *EndpointDiscovery) breaker() *cooldownBreaker { return d.cb }
func (d *EndpointDiscovery) failureKey(node strata.NodeLease) string {
	return node.AdvertiseURL
}

const (
	defaultDiscoveryTTL = 10 * time.Second
	discoveryMissLimit  = 2
)

func NewEndpointDiscovery(cfg DiscoveryConfig) (*EndpointDiscovery, error) {
	cfg.Endpoints = slices.Clone(cfg.Endpoints)
	if cfg.Resolver == nil {
		cfg.Resolver = net.DefaultResolver.LookupHost
	}
	cfg.TTL = cmp.Or(cfg.TTL, defaultDiscoveryTTL)
	cfg.Client = cfg.Client.withDefaults()
	dial, err := dialOptions(cfg.Client)
	if err != nil {
		return nil, err
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	return &EndpointDiscovery{
		cfg:        cfg,
		dial:       dial,
		cb:         newCooldownBreaker(cfg.Client.Cooldown),
		gate:       make(chan struct{}, 1),
		baseCtx:    baseCtx,
		cancelBase: cancelBase,
		conns:      make(map[discoveryTarget]*grpc.ClientConn),
		misses:     make(map[discoveryTarget]int),
		active:     make(map[discoveryTarget]bool),
	}, nil
}

func (d *EndpointDiscovery) ListActiveNodes(ctx context.Context) ([]strata.NodeLease, error) {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, net.ErrClosed
	}
	if time.Now().Before(d.expires) {
		nodes := cloneLeases(d.nodes)
		d.mu.RUnlock()
		return nodes, nil
	}
	d.mu.RUnlock()

	select {
	case d.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		<-d.gate
		return nil, net.ErrClosed
	}
	if time.Now().Before(d.expires) {
		nodes := cloneLeases(d.nodes)
		d.mu.RUnlock()
		<-d.gate
		return nodes, nil
	}
	d.mu.RUnlock()

	type refreshResult struct {
		nodes []strata.NodeLease
		err   error
	}
	done := make(chan refreshResult, 1)
	refreshTimeout := max(d.cfg.Client.NodeTimeout*2, 10*time.Second)
	refreshCtx, cancel := context.WithTimeout(d.baseCtx, refreshTimeout)
	go func() {
		defer func() {
			cancel()
			<-d.gate
		}()
		nodes, err := d.refresh(refreshCtx)
		done <- refreshResult{nodes: nodes, err: err}
	}()

	select {
	case res := <-done:
		return res.nodes, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (d *EndpointDiscovery) refresh(ctx context.Context) ([]strata.NodeLease, error) {
	targets := d.targets(ctx)
	leases := make([]strata.NodeLease, len(targets))
	sem := make(chan struct{}, d.cfg.Client.Concurrency)
	var wg sync.WaitGroup
	for i, target := range targets {
		if d.cb.coolingDown(target.address) {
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
				d.cb.recordFailure(target.address, err, ctx, nodeCtx, true)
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

	var evicted []*grpc.ClientConn
	defer func() {
		for _, conn := range evicted {
			_ = conn.Close()
		}
	}()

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
	d.instances = make(map[string]string, len(leases))
	for i, node := range leases {
		if node.MachineID == "" {
			continue
		}
		if _, ok := d.routes[node.MachineID]; ok {
			continue
		}
		active[targets[i]] = true
		delete(d.misses, targets[i])
		d.routes[node.MachineID] = targets[i]
		d.instances[node.MachineID] = node.InstanceID
		node.UpdatedAt = now
		d.nodes = append(d.nodes, node)
	}
	inTargets := make(map[discoveryTarget]bool, len(targets))
	for _, target := range targets {
		inTargets[target] = true
	}
	for target, conn := range d.conns {
		if active[target] {
			continue
		}
		if !inTargets[target] || !d.active[target] {
			evicted = append(evicted, conn)
			delete(d.conns, target)
			delete(d.misses, target)
			delete(d.active, target)
			continue
		}
		d.misses[target]++
		if d.misses[target] >= discoveryMissLimit {
			evicted = append(evicted, conn)
			delete(d.conns, target)
			delete(d.misses, target)
			delete(d.active, target)
		}
	}
	for target := range active {
		d.active[target] = true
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
	resolved := make([][]discoveryTarget, len(d.cfg.Endpoints))
	var wg sync.WaitGroup
	for i, endpoint := range d.cfg.Endpoints {
		address, dns := strings.CutPrefix(endpoint, strata.AgentDNSTargetPrefix)
		if !dns {
			resolved[i] = []discoveryTarget{{address: address}}
			continue
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			continue
		}
		wg.Go(func() {
			dnsCtx, cancel := context.WithTimeout(ctx, d.cfg.Client.NodeTimeout)
			hosts, err := d.cfg.Resolver(dnsCtx, host)
			cancel()
			if err != nil {
				log.Warn("Resolve cluster endpoint", "host", host, "error", err)
				return
			}
			hosts = slices.Clone(hosts)
			slices.Sort(hosts)
			out := make([]discoveryTarget, 0, len(hosts))
			for _, ip := range hosts {
				out = append(out, discoveryTarget{address: net.JoinHostPort(ip, port)})
			}
			resolved[i] = out
		})
	}
	wg.Wait()

	var targets []discoveryTarget
	seen := make(map[discoveryTarget]bool)
	for _, list := range resolved {
		for _, target := range list {
			if !seen[target] {
				targets = append(targets, target)
				seen[target] = true
			}
		}
	}
	return targets
}

func (d *EndpointDiscovery) connection(target discoveryTarget) (*grpc.ClientConn, error) {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, net.ErrClosed
	}
	conn := d.conns[target]
	d.mu.RUnlock()
	if conn != nil {
		return conn, nil
	}

	conn, err := grpc.NewClient("passthrough:///"+target.address, d.dial...)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		_ = conn.Close()
		return nil, net.ErrClosed
	}
	if existing := d.conns[target]; existing != nil {
		_ = conn.Close()
		return existing, nil
	}
	d.conns[target] = conn
	return conn, nil
}

func (d *EndpointDiscovery) Close() error {
	d.cancelBase()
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
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, net.ErrClosed
	}
	target := d.routes[node.MachineID]
	if conn := d.conns[target]; conn != nil && target.address == node.AdvertiseURL && d.instances[node.MachineID] == node.InstanceID {
		return conn, nil
	}
	return nil, strata.ErrNotFound
}
