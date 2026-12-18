package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// Cluster configures agent registration and the internal hot-read RPC.
type Cluster struct {
	Enabled bool          `json:"enabled"`
	Token   string        `json:"token"`
	Agent   ClusterAgent  `json:"agent"`
	Server  ClusterServer `json:"server"`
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
	for _, endpoint := range c.Server.Discovery.Endpoints {
		address := strings.TrimPrefix(endpoint, "dns:///")
		host, port, err := net.SplitHostPort(address)
		number, portErr := strconv.Atoi(port)
		if err != nil || host == "" || strings.ContainsAny(host, "/?# \t\r\n") || portErr != nil || number < 1 || number > 65535 {
			return fmt.Errorf("%w: invalid cluster.server.discovery.endpoints entry %q, expected host:port or dns:///host:port", strata.ErrInvalidInput, endpoint)
		}
	}
	if !c.Enabled {
		return nil
	}
	if c.Token == "" || !bearerTokenPattern.MatchString(c.Token) {
		return fmt.Errorf("%w: cluster.token must be a Bearer token with at least 32 characters when cluster is enabled", strata.ErrInvalidInput)
	}
	heartbeat, ttl := c.Agent.HeartbeatInterval, c.Agent.LeaseTTL
	if agent && ttl/2 < heartbeat {
		return fmt.Errorf("%w: cluster.agent.leaseTTL (%s) must be at least twice cluster.agent.heartbeatInterval (%s)", strata.ErrInvalidInput, ttl, heartbeat)
	}
	return nil
}
