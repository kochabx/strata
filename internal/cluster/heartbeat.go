// Package cluster coordinates agents and the query server: agents keep a
// short lease in PostgreSQL and serve local hot reads over an internal gRPC
// endpoint (contract: proto/cluster/v1); the server discovers live agents and
// fans out to them.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

// NodeStore persists agent leases.
type NodeStore interface {
	RenewNode(ctx context.Context, node strata.NodeLease, ttl time.Duration) error
	ReleaseNode(ctx context.Context, machineID, instanceID string) error
}

// HeartbeatConfig describes this agent.
type HeartbeatConfig struct {
	MachineID     string
	AdvertiseURL  string // host:port, may contain ${VAR}; empty means auto-detect
	ListenAddress string // internal RPC address, used for auto-detection
	Sources       []string
	Version       string
	Interval      time.Duration
	TTL           time.Duration
}

// Heartbeat renews the agent lease until stopped. Each process has a fresh
// instance ID so a late Stop of an old process cannot delete its successor.
type Heartbeat struct {
	store  NodeStore
	lease  strata.NodeLease
	every  time.Duration
	ttl    time.Duration
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
}

func NewHeartbeat(cfg HeartbeatConfig, store NodeStore) (*Heartbeat, error) {
	if cfg.MachineID == "" {
		return nil, errors.New("heartbeat: machine ID is empty")
	}
	advertise, err := ResolveAdvertiseURL(cfg.AdvertiseURL, cfg.ListenAddress)
	if err != nil {
		return nil, err
	}
	every := cfg.Interval
	if every <= 0 {
		every = 10 * time.Second
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = 3 * every
	}
	return &Heartbeat{
		store: store,
		every: every,
		ttl:   ttl,
		lease: strata.NodeLease{
			MachineID:    cfg.MachineID,
			InstanceID:   uuid.NewV7().String(),
			AdvertiseURL: advertise,
			Sources:      append([]string{}, cfg.Sources...),
			Version:      cfg.Version,
		},
	}, nil
}

// Lease returns this agent's registration.
func (h *Heartbeat) Lease() strata.NodeLease { return h.lease }

// Start registers once, then renews in the background. The loop outlives the
// startup context; only Stop ends it.
func (h *Heartbeat) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h.mu.Lock()
	if h.done != nil {
		h.mu.Unlock()
		return nil
	}
	h.mu.Unlock()
	if err := h.store.RenewNode(ctx, h.lease, h.ttl); err != nil {
		return fmt.Errorf("register agent node: %w", err)
	}
	log.Info("Agent node registered", "machine_id", h.lease.MachineID, "advertise_url", h.lease.AdvertiseURL)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.done != nil {
		return nil
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	h.cancel, h.done = cancel, make(chan struct{})
	go h.loop(runCtx, h.done)
	return nil
}

func (h *Heartbeat) loop(ctx context.Context, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(h.every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			renewCtx, cancel := context.WithTimeout(ctx, h.every)
			if err := h.store.RenewNode(renewCtx, h.lease, h.ttl); err != nil && ctx.Err() == nil {
				log.Warn("Renew agent lease failed", "error", err)
			}
			cancel()
		}
	}
}

// Stop ends renewal and releases the lease of this instance only.
func (h *Heartbeat) Stop(ctx context.Context) error {
	h.mu.Lock()
	cancel, done := h.cancel, h.done
	h.cancel, h.done = nil, nil
	h.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return h.store.ReleaseNode(ctx, h.lease.MachineID, h.lease.InstanceID)
}

// ResolveAdvertiseURL returns the gRPC target (host:port) the server dials.
// When empty, it joins the first non-loopback IPv4 address with the listen port.
func ResolveAdvertiseURL(advertise, listen string) (string, error) {
	if advertise != "" {
		host, port, err := net.SplitHostPort(advertise)
		if err != nil || host == "" || port == "" || strings.ContainsAny(advertise, "/?#") {
			return "", fmt.Errorf("%w: cluster.advertiseUrl %q must be host:port", strata.ErrInvalidInput, advertise)
		}
		return advertise, nil
	}
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "", fmt.Errorf("%w: cluster.address %q: %v", strata.ErrInvalidInput, listen, err)
	}
	if ip := net.ParseIP(host); host == "" || ip == nil || ip.IsUnspecified() {
		detected, err := detectIPv4()
		if err != nil {
			return "", err
		}
		host = detected
	}
	return net.JoinHostPort(host, port), nil
}

func isVirtualInterface(name string) bool {
	for _, prefix := range []string{"docker", "veth", "br-", "virbr", "cni", "flannel", "cali", "tunl"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func detectIPv4() (string, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return "", err
	}
	var fallback string
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ipnet, ok := addr.(*net.IPNet)
			if !ok {
				continue
			}
			ip := ipnet.IP.To4()
			if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
				continue
			}
			if !isVirtualInterface(iface.Name) {
				return ip.String(), nil
			}
			if fallback == "" {
				fallback = ip.String()
			}
		}
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", fmt.Errorf("%w: no non-loopback IPv4 address; set cluster.advertiseUrl", strata.ErrInvalidInput)
}
