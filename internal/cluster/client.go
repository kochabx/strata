package cluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// NodeLister returns agents with a live lease.
type NodeLister interface {
	ListActiveNodes(context.Context) ([]strata.NodeLease, error)
}

// ClientConfig configures the server side of the internal RPC.
type ClientConfig struct {
	Token       string
	TLS         TLSConfig
	DialTimeout time.Duration // default 1s
	NodeTimeout time.Duration // default 5s per node call
	Concurrency int           // default 8 concurrent nodes
	Cooldown    time.Duration // default 15s after a connection failure
}

const (
	defaultDialTimeout     = time.Second
	defaultNodeTimeout     = 5 * time.Second
	defaultNodeConcurrency = 8
	authorizationMetadata  = "authorization"
	bearerPrefix           = "Bearer "
)

func (cfg ClientConfig) withDefaults() ClientConfig {
	cfg.DialTimeout = cmp.Or(cfg.DialTimeout, defaultDialTimeout)
	cfg.NodeTimeout = cmp.Or(cfg.NodeTimeout, defaultNodeTimeout)
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = defaultNodeConcurrency
	}
	cfg.Cooldown = cmp.Or(cfg.Cooldown, defaultNodeCooldown)
	return cfg
}

// Client discovers agents and calls them with bounded fan-out, per-node
// timeouts, partial failure and a short circuit breaker for dead nodes. It
// keeps one gRPC connection per agent instance.
type Client struct {
	cfg     ClientConfig
	nodes   NodeLister
	dial    []grpc.DialOption
	breaker *cooldownBreaker

	mu     sync.Mutex
	closed bool
	conns  map[string]agentConnection // machine ID -> active instance and connection

	calls, failures, nanos atomic.Int64
}

// Stats reports internal RPC calls, failed calls and their total duration.
func (c *Client) Stats() (calls, failures int64, seconds float64) {
	return c.calls.Load(), c.failures.Load(), time.Duration(c.nanos.Load()).Seconds()
}

func NewClient(cfg ClientConfig, nodes NodeLister) (*Client, error) {
	cfg = cfg.withDefaults()
	dial, err := dialOptions(cfg)
	if err != nil {
		return nil, err
	}
	breaker := newCooldownBreaker(cfg.Cooldown)
	if provider, ok := nodes.(endpointProvider); ok {
		breaker = provider.breaker()
	}
	return &Client{
		cfg:     cfg,
		nodes:   nodes,
		dial:    dial,
		breaker: breaker,
		conns:   map[string]agentConnection{},
	}, nil
}
func dialOptions(cfg ClientConfig) ([]grpc.DialOption, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("cluster client: internal token is empty")
	}
	cfg.DialTimeout = cmp.Or(cfg.DialTimeout, defaultDialTimeout)
	creds := insecure.NewCredentials()
	if cfg.TLS.Enabled {
		tlsCfg, err := cfg.TLS.clientTLS()
		if err != nil {
			return nil, err
		}
		creds = credentials.NewTLS(tlsCfg)
	}
	dial := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithPerRPCCredentials(bearer{
			headers:    map[string]string{authorizationMetadata: bearerPrefix + cfg.Token},
			requireTLS: cfg.TLS.Enabled,
		}),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.DefaultConfig,
			MinConnectTimeout: cfg.DialTimeout,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             cfg.DialTimeout + 4*time.Second,
			PermitWithoutStream: true,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes)),
	}
	return dial, nil
}

// bearer sends the internal token with every call.
type bearer struct {
	headers    map[string]string
	requireTLS bool
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return b.headers, nil
}

func (b bearer) RequireTransportSecurity() bool { return b.requireTLS }

// Scan asks one agent to scan one of its local files.
func (c *Client) Scan(ctx context.Context, machineID string, req strata.LocalScanRequest) (strata.ScanResult, error) {
	var result strata.ScanResult
	node, err := c.node(ctx, machineID)
	if err != nil {
		return result, err
	}
	timeout := cmp.Or(time.Duration(req.TimeoutMS)*time.Millisecond, 30*time.Second) + 2*time.Second
	err = c.callWithTimeout(ctx, node, timeout, false, func(ctx context.Context, agent pb.AgentServiceClient) error {
		resp, err := agent.Scan(ctx, scanRequestToPB(req))
		if err == nil {
			result = scanResultFromPB(resp)
		}
		return err
	})
	return result, err
}

// Read asks one agent for lines of one of its local files.
func (c *Client) Read(ctx context.Context, machineID string, req strata.LocalReadRequest) (strata.ReadResult, error) {
	var result strata.ReadResult
	node, err := c.node(ctx, machineID)
	if err != nil {
		return result, err
	}
	err = c.call(ctx, node, func(ctx context.Context, agent pb.AgentServiceClient) error {
		resp, err := agent.Read(ctx, readRequestToPB(req))
		if err == nil {
			result = strata.ReadResult{File: fileFromPB(resp.GetFile(), node.MachineID), Lines: linesFromPB(resp.GetLines())}
		}
		return err
	})
	return result, err
}

func (c *Client) call(ctx context.Context, node strata.NodeLease, rpc func(context.Context, pb.AgentServiceClient) error) error {
	return c.callWithTimeout(ctx, node, c.cfg.NodeTimeout, true, rpc)
}

func (c *Client) callWithTimeout(
	ctx context.Context,
	node strata.NodeLease,
	timeout time.Duration,
	tripOnTimeout bool,
	rpc func(context.Context, pb.AgentServiceClient) error,
) (err error) {
	if c.breaker.coolingDown(c.failureKey(node)) {
		return ErrNodeCoolingDown
	}
	start := time.Now()
	defer func() {
		c.calls.Add(1)
		c.nanos.Add(int64(time.Since(start)))
		if err != nil && !errors.Is(err, strata.ErrNotFound) && !errors.Is(err, strata.ErrInvalidInput) && !errors.Is(err, strata.ErrOnlineFileChanged) {
			c.failures.Add(1)
		}
	}()
	conn, err := c.conn(node)
	if err != nil {
		return err
	}
	nodeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := rpc(nodeCtx, pb.NewAgentServiceClient(conn)); err != nil {
		c.breaker.recordFailure(c.failureKey(node), err, ctx, nodeCtx, tripOnTimeout)
		return fromStatus(node, err)
	}
	return nil
}

// fromStatus maps gRPC status codes back to domain errors.
func fromStatus(node strata.NodeLease, err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("node %s: %w", node.MachineID, err)
	}
	switch st.Code() {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", strata.ErrNotFound, st.Message())
	case codes.FailedPrecondition:
		if st.Message() == strata.ErrOnlineFileChanged.Error() {
			return strata.ErrOnlineFileChanged
		}
		return fmt.Errorf("%w: %s", strata.ErrOnlineFileChanged, st.Message())
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s", strata.ErrInvalidInput, st.Message())
	case codes.DeadlineExceeded:
		return fmt.Errorf("node %s: %w", node.MachineID, context.DeadlineExceeded)
	case codes.Canceled:
		return fmt.Errorf("node %s: %w", node.MachineID, context.Canceled)
	}
	return fmt.Errorf("node %s: %s: %s", node.MachineID, st.Code(), st.Message())
}
