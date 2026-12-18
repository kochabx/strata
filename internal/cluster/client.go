package cluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// NodeLister returns agents with a live lease.
type NodeLister interface {
	ListActiveNodes(context.Context) ([]strata.NodeLease, error)
}

// ClientConfig configures the server side of the internal RPC.
type ClientConfig struct {
	Token       string
	DialTimeout time.Duration // default 1s
	NodeTimeout time.Duration // default 5s per node call
	Concurrency int           // default 8 concurrent nodes
	Cooldown    time.Duration // default 15s after a connection failure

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
	conns  map[string]*grpc.ClientConn // machine/instance -> connection

	calls, failures, nanos atomic.Int64
}

// Stats reports internal RPC calls, failed calls and their total duration.
func (c *Client) Stats() (calls, failures int64, seconds float64) {
	return c.calls.Load(), c.failures.Load(), time.Duration(c.nanos.Load()).Seconds()
}

func NewClient(cfg ClientConfig, nodes NodeLister) (*Client, error) {
	cfg.DialTimeout = cmp.Or(cfg.DialTimeout, time.Second)
	cfg.NodeTimeout = cmp.Or(cfg.NodeTimeout, 5*time.Second)
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 8
	}
	cfg.Cooldown = cmp.Or(cfg.Cooldown, 15*time.Second)
	dial, err := dialOptions(cfg)
	if err != nil {
		return nil, err
	}
	breaker := newCooldownBreaker(cfg.Cooldown)
	if discovery, ok := nodes.(*EndpointDiscovery); ok {
		breaker = discovery.breaker
	}
	return &Client{
		cfg:     cfg,
		nodes:   nodes,
		dial:    dial,
		breaker: breaker,
		conns:   map[string]*grpc.ClientConn{},
	}, nil
}
func dialOptions(cfg ClientConfig) ([]grpc.DialOption, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("cluster client: internal token is empty")
	}
	cfg.DialTimeout = cmp.Or(cfg.DialTimeout, time.Second)
	dial := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(bearer{token: cfg.Token}),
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

// Close releases all agent connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var errs []error
	for key, conn := range c.conns {
		errs = append(errs, conn.Close())
		delete(c.conns, key)
	}
	return errors.Join(errs...)
}

// bearer sends the internal token with every call.
type bearer struct {
	token string
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.token}, nil
}

func (b bearer) RequireTransportSecurity() bool { return false }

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
		return c.nodes.ListActiveNodes(ctx)
	}
	snapshot.once.Do(func() {
		snapshot.nodes, snapshot.err = c.nodes.ListActiveNodes(ctx)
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

// Files lists local files across agents. Unreachable agents become warnings.
func (c *Client) Files(
	ctx context.Context,
	machineID string,
	req strata.LocalFilesRequest,
) ([]strata.FileInfo, []strata.NodeWarning, error) {
	nodes, err := c.Targets(ctx, machineID, req.Source)
	if err != nil {
		return nil, nil, err
	}
	request := &pb.ListFilesRequest{Source: req.Source, Name: req.Name, Contains: req.Contains, StartUnix: req.TimeRange.Start, EndUnix: req.TimeRange.End}
	type answer struct {
		files []strata.FileInfo
		warn  *strata.NodeWarning
	}
	answers := make([]answer, len(nodes))
	sem := make(chan struct{}, c.cfg.Concurrency)
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: ctx.Err().Error()}
				return
			}
			var resp *pb.ListFilesResponse
			var trailer metadata.MD
			err := c.call(ctx, node, func(ctx context.Context, agent pb.AgentServiceClient) (err error) {
				resp, err = agent.ListFiles(ctx, request, grpc.Trailer(&trailer))
				return err
			})
			if err != nil {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: err.Error()}
				return
			}
			if warnings := trailer.Get(fileListWarningTrailer); len(warnings) > 0 {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: warnings[0], IncompleteFileList: true}
			}
			for _, f := range resp.GetFiles() {
				answers[i].files = append(answers[i].files, fileFromPB(f, node.MachineID))
			}
		})
	}
	wg.Wait()
	var files []strata.FileInfo
	var warnings []strata.NodeWarning
	for _, a := range answers {
		files = append(files, a.files...)
		if a.warn != nil {
			warnings = append(warnings, *a.warn)
		}
	}
	return files, warnings, nil
}

// Scan asks one agent to scan one of its local files.
func (c *Client) Scan(ctx context.Context, machineID string, req strata.LocalScanRequest) (strata.ScanResult, error) {
	var result strata.ScanResult
	node, err := c.node(ctx, machineID)
	if err != nil {
		return result, err
	}
	err = c.call(ctx, node, func(ctx context.Context, agent pb.AgentServiceClient) error {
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

// ErrNodeCoolingDown is returned while a recently unreachable node is skipped.
var ErrNodeCoolingDown = errors.New("node recently unreachable; skipped during cooldown")

func breakerKey(node strata.NodeLease) string { return node.MachineID + "/" + node.InstanceID }

type cooldownBreaker struct {
	mu       sync.Mutex
	cooldown time.Duration
	now      func() time.Time
	failing  map[string]time.Time
}

func newCooldownBreaker(cooldown time.Duration) *cooldownBreaker {
	return &cooldownBreaker{now: time.Now, cooldown: cmp.Or(cooldown, 15*time.Second), failing: make(map[string]time.Time)}
}

func (c *Client) failureKey(node strata.NodeLease) string {
	if _, ok := c.nodes.(*EndpointDiscovery); ok {
		return node.AdvertiseURL
	}
	return breakerKey(node)
}

func (b *cooldownBreaker) coolingDown(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	failed, ok := b.failing[key]
	if !ok {
		return false
	}
	if b.now().Sub(failed) >= b.cooldown {
		delete(b.failing, key)
		return false
	}
	return true
}

// recordFailure opens the breaker when the node itself is unreachable.
func (b *cooldownBreaker) recordFailure(failureKey string, err error, parentCtx, nodeCtx context.Context) {
	if status.Code(err) != codes.Unavailable && !(parentCtx.Err() == nil && errors.Is(nodeCtx.Err(), context.DeadlineExceeded)) {
		return
	}
	b.mu.Lock()
	now := b.now()
	for key, failed := range b.failing {
		if now.Sub(failed) >= b.cooldown {
			delete(b.failing, key)
		}
	}
	b.failing[failureKey] = now
	b.mu.Unlock()
}

// conn returns the shared connection to a node instance. A new instance of
// the same machine replaces (and closes) the previous instance's connection.
func (c *Client) conn(node strata.NodeLease) (*grpc.ClientConn, error) {
	if discovery, ok := c.nodes.(*EndpointDiscovery); ok {
		return discovery.nodeConnection(node)
	}
	key := breakerKey(node)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, net.ErrClosed
	}
	if conn, ok := c.conns[key]; ok {
		return conn, nil
	}
	for other, conn := range c.conns {
		if strings.HasPrefix(other, node.MachineID+"/") {
			_ = conn.Close()
			delete(c.conns, other)
		}
	}
	conn, err := grpc.NewClient(node.AdvertiseURL, c.dial...)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", node.MachineID, err)
	}
	c.conns[key] = conn
	return conn, nil
}

func (c *Client) call(ctx context.Context, node strata.NodeLease, rpc func(context.Context, pb.AgentServiceClient) error) (err error) {
	if c.breaker.coolingDown(c.failureKey(node)) {
		return ErrNodeCoolingDown
	}
	start := time.Now()
	defer func() {
		c.calls.Add(1)
		c.nanos.Add(int64(time.Since(start)))
		if err != nil && !errors.Is(err, strata.ErrNotFound) && !errors.Is(err, strata.ErrInvalidInput) {
			c.failures.Add(1)
		}
	}()
	conn, err := c.conn(node)
	if err != nil {
		return err
	}
	nodeCtx, cancel := context.WithTimeout(ctx, c.cfg.NodeTimeout)
	defer cancel()
	if err := rpc(nodeCtx, pb.NewAgentServiceClient(conn)); err != nil {
		c.breaker.recordFailure(c.failureKey(node), err, ctx, nodeCtx)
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
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s", strata.ErrInvalidInput, st.Message())
	case codes.DeadlineExceeded:
		return fmt.Errorf("node %s: %w", node.MachineID, context.DeadlineExceeded)
	}
	return fmt.Errorf("node %s: %s: %s", node.MachineID, st.Code(), st.Message())
}
