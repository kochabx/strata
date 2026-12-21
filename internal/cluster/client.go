package cluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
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
	cfg.Cooldown = cmp.Or(cfg.Cooldown, defaultNodeCooldown)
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
		grpc.WithPerRPCCredentials(bearer{headers: map[string]string{"authorization": "Bearer " + cfg.Token}}),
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
	headers map[string]string
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return b.headers, nil
}

func (b bearer) RequireTransportSecurity() bool { return false }

// Files lists local files across agents. Unreachable agents become warnings.
func (c *Client) Files(
	ctx context.Context,
	machineID string,
	req strata.LocalFilesRequest,
) (strata.NodeFileListing, error) {
	nodes, err := c.Targets(ctx, machineID, req.Source)
	if err != nil {
		return strata.NodeFileListing{}, err
	}
	if req.Snapshot != "" && !slices.ContainsFunc(nodes, func(node strata.NodeLease) bool {
		return node.MachineID == req.AfterMachine
	}) {
		return strata.NodeFileListing{}, strata.ErrFileSnapshotExpired
	}
	type answer struct {
		err       error
		files     []strata.FileInfo
		snapshots map[string]string
		warn      *strata.NodeWarning
	}
	answers := make([]answer, len(nodes))
	filesCtx, cancelFiles := context.WithCancel(ctx)
	defer cancelFiles()
	var wg sync.WaitGroup
	var nextNode atomic.Int64
	fetch := func(i int, node strata.NodeLease) {
		if err := filesCtx.Err(); err != nil {
			if req.Snapshot != "" && node.MachineID == req.AfterMachine {
				answers[i].err = err
				return
			}
			answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: err.Error()}
			return
		}
		request := &pb.ListFilesRequest{
			Source: req.Source, Name: req.Name, Contains: req.Contains,
			StartUnix: req.TimeRange.Start, EndUnix: req.TimeRange.End,
			PageSize: fileListPageSize, IncludeFingerprint: req.IncludeFingerprint, TrackSnapshot: req.TrackSnapshot,
		}
		after := ""
		if node.MachineID == req.AfterMachine {
			after = req.After
			request.Snapshot = req.Snapshot
		}
		for {
			if req.Limit > 0 {
				request.PageSize = uint32(min(fileListPageSize, req.Limit-len(answers[i].files)))
			}
			var resp *pb.ListFilesResponse
			var trailer metadata.MD
			err := c.call(filesCtx, node, func(ctx context.Context, agent pb.AgentServiceClient) (err error) {
				request.After = []byte(after)
				resp, err = agent.ListFiles(ctx, request, grpc.Trailer(&trailer))
				return err
			})
			if err != nil {
				if request.Snapshot != "" || errors.Is(err, strata.ErrFileSnapshotExpired) {
					answers[i].err = err
					cancelFiles()
					return
				}
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: err.Error(), IncompleteFileList: after != ""}
				return
			}
			if warnings := trailer.Get(fileListWarningTrailer); len(warnings) > 0 {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: warnings[0], IncompleteFileList: true}
			}
			for _, f := range resp.GetFiles() {
				if strata.LocalFileCursor(f.GetSource(), f.GetName()) <= after {
					continue
				}
				file := fileFromPB(f, node.MachineID)
				version := resp.GetSourceSnapshots()[file.Source]
				if version == "" && (req.TrackSnapshot || request.Snapshot != "") {
					answers[i].err = fmt.Errorf("node %s: file listing for source %q has no snapshot version", node.MachineID, file.Source)
					cancelFiles()
					return
				}
				if previous := answers[i].snapshots[file.Source]; previous != "" && previous != version {
					answers[i].err = strata.ErrFileSnapshotExpired
					cancelFiles()
					return
				}
				if version != "" {
					if answers[i].snapshots == nil {
						answers[i].snapshots = make(map[string]string)
					}
					answers[i].snapshots[file.Source] = version
				}
				answers[i].files = append(answers[i].files, file)
				if req.Limit > 0 && len(answers[i].files) == req.Limit {
					return
				}
			}
			next := string(resp.GetNext())
			if next == "" {
				return
			}
			if next <= after {
				answers[i].warn = &strata.NodeWarning{MachineID: node.MachineID, Error: "agent returned a non-advancing file cursor", IncompleteFileList: true}
				return
			}
			after = next
			source, _, valid := strata.CutFileCursor(next)
			if !valid || len(resp.GetFiles()) == 0 {
				answers[i].err = strata.ErrFileSnapshotExpired
				cancelFiles()
				return
			}
			request.Snapshot = resp.GetSourceSnapshots()[source]
		}
	}
	for range min(c.cfg.Concurrency, len(nodes)) {
		wg.Go(func() {
			for {
				i := int(nextNode.Add(1) - 1)
				if i >= len(nodes) {
					return
				}
				node := nodes[i]
				if node.MachineID >= req.AfterMachine {
					fetch(i, node)
				}
			}
		})
	}
	wg.Wait()
	total := 0
	for _, a := range answers {
		if a.err != nil {
			return strata.NodeFileListing{}, a.err
		}
		total += len(a.files)
	}
	var result strata.NodeFileListing
	if total > 0 {
		result.Files = make([]strata.FileInfo, 0, total)
	}
	for i, a := range answers {
		result.Files = append(result.Files, a.files...)
		if len(a.snapshots) > 0 {
			if result.Snapshots == nil {
				result.Snapshots = make(map[string]map[string]string)
			}
			result.Snapshots[nodes[i].MachineID] = a.snapshots
		}
		if a.warn != nil {
			result.Warnings = append(result.Warnings, *a.warn)
		}
	}
	return result, nil
}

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

// conn returns the shared connection to a node instance. A new instance of
// the same machine replaces (and closes) the previous instance's connection.
func (c *Client) conn(node strata.NodeLease) (*grpc.ClientConn, error) {
	if provider, ok := c.nodes.(endpointProvider); ok {
		return provider.nodeConnection(node)
	}
	key := breakerKey(node)
	var evicted []*grpc.ClientConn
	defer func() {
		for _, conn := range evicted {
			_ = conn.Close()
		}
	}()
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
			evicted = append(evicted, conn)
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

func (c *Client) call(ctx context.Context, node strata.NodeLease, rpc func(context.Context, pb.AgentServiceClient) error) error {
	return c.callWithTimeout(ctx, node, c.cfg.NodeTimeout, true, rpc)
}

func (c *Client) callWithTimeout(
	ctx context.Context,
	node strata.NodeLease,
	timeout time.Duration,
	tripBreaker bool,
	rpc func(context.Context, pb.AgentServiceClient) error,
) (err error) {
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
	nodeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := rpc(nodeCtx, pb.NewAgentServiceClient(conn)); err != nil {
		if tripBreaker {
			c.breaker.recordFailure(c.failureKey(node), err, ctx, nodeCtx)
		}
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
		return strata.ErrFileSnapshotExpired
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s", strata.ErrInvalidInput, st.Message())
	case codes.DeadlineExceeded:
		return fmt.Errorf("node %s: %w", node.MachineID, context.DeadlineExceeded)
	}
	return fmt.Errorf("node %s: %s: %s", node.MachineID, st.Code(), st.Message())
}
