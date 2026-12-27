package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// Cluster configures agent registration and the internal live-read RPC.
type Cluster struct {
	Enabled bool          `json:"enabled"`
	Token   string        `json:"token"`
	TLS     ClusterTLS    `json:"tls"`
	Agent   ClusterAgent  `json:"agent"`
	Server  ClusterServer `json:"server"`
}

// ClusterTLS configures optional TLS/mTLS for internal cluster gRPC traffic.
type ClusterTLS struct {
	Enabled    bool   `json:"enabled"`
	CertFile   string `json:"certFile"`
	KeyFile    string `json:"keyFile"`
	CAFile     string `json:"caFile"`
	ServerName string `json:"serverName"`
}

type ClusterAgent struct {
	Address           string        `json:"address" default:":9090"`
	AdvertiseURL      string        `json:"advertiseUrl"`
	HeartbeatInterval time.Duration `json:"heartbeatInterval" default:"10s" validate:"min=0"`
	LeaseTTL          time.Duration `json:"leaseTTL" default:"30s" validate:"min=0"`
}

type ClusterServer struct {
	DialTimeout time.Duration    `json:"dialTimeout" default:"1s" validate:"min=0"`
	NodeTimeout time.Duration    `json:"nodeTimeout" default:"5s" validate:"min=0"`
	Discovery   ClusterDiscovery `json:"discovery"`
}

type ClusterDiscovery struct {
	Endpoints []string      `json:"endpoints"`
	TTL       time.Duration `json:"ttl" default:"10s" validate:"min=0"`
}

func (c Cluster) validate(agent bool) error {
	if !c.Enabled {
		return nil
	}
	for _, endpoint := range c.Server.Discovery.Endpoints {
		address := strings.TrimPrefix(endpoint, strata.AgentDNSTargetPrefix)
		host, port, err := net.SplitHostPort(address)
		number, portErr := strconv.Atoi(port)
		if err != nil || host == "" || strings.ContainsAny(host, "/?# \t\r\n") || portErr != nil || number < 1 || number > 65535 {
			return fmt.Errorf("%w: invalid cluster.server.discovery.endpoints entry %q, expected host:port or %shost:port", strata.ErrInvalidInput, endpoint, strata.AgentDNSTargetPrefix)
		}
	}
	if c.Token == "" || !bearerTokenPattern.MatchString(c.Token) {
		return fmt.Errorf("%w: cluster.token must be a Bearer token with at least 32 characters when cluster is enabled", strata.ErrInvalidInput)
	}
	if c.TLS.Enabled {
		if (c.TLS.CertFile == "") != (c.TLS.KeyFile == "") {
			return fmt.Errorf("%w: cluster.tls.certFile and cluster.tls.keyFile must both be set", strata.ErrInvalidInput)
		}
		if agent && (c.TLS.CertFile == "" || c.TLS.KeyFile == "") {
			return fmt.Errorf("%w: cluster.tls requires certFile and keyFile on agents", strata.ErrInvalidInput)
		}
	}
	heartbeat, ttl := c.Agent.HeartbeatInterval, c.Agent.LeaseTTL
	if agent && (heartbeat <= 0 || ttl <= 0) {
		return fmt.Errorf("%w: cluster.agent.heartbeatInterval and cluster.agent.leaseTTL must be positive when cluster is enabled", strata.ErrInvalidInput)
	}
	if agent && ttl/2 < heartbeat {
		return fmt.Errorf("%w: cluster.agent.leaseTTL (%s) must be at least twice cluster.agent.heartbeatInterval (%s)", strata.ErrInvalidInput, ttl, heartbeat)
	}
	return nil
}
