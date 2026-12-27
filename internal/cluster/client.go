package cluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/pipeline"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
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
		grpc.WithInitialWindowSize(4 << 20),
		grpc.WithInitialConnWindowSize(16 << 20),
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

// Scan asks one agent to scan one of its live files.
func (c *Client) Scan(ctx context.Context, machineID string, req strata.NodeScanRequest) (strata.ScanResult, error) {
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

// Search runs a node-level newest-first (modify_time DESC) batch search across
// matching agents (1 RPC per node) and merges their results.
func (c *Client) Search(ctx context.Context, machineID string, req strata.NodeSearchRequest) (strata.NodeSearchResult, error) {
	nodes, err := c.Targets(ctx, machineID, req.Source)
	if err != nil {
		return strata.NodeSearchResult{}, err
	}
	slices.SortFunc(nodes, func(a, b strata.NodeLease) int { return cmp.Compare(a.MachineID, b.MachineID) })
	if req.ResumeMachine != "" {
		first, found := slices.BinarySearchFunc(nodes, req.ResumeMachine, func(node strata.NodeLease, machine string) int {
			return cmp.Compare(node.MachineID, machine)
		})
		if !found {
			return strata.NodeSearchResult{}, fmt.Errorf("%w: search agent %q is unavailable", strata.ErrNotFound, req.ResumeMachine)
		}
		nodes = nodes[first:]
	}
	if len(nodes) == 0 {
		return strata.NodeSearchResult{}, nil
	}
	var followingMachine string
	if req.Cursor != "" && req.ResumeMachine != "" && len(nodes) > 1 {
		followingMachine = nodes[1].MachineID
		nodes = nodes[:1]
	}
	timeout := cmp.Or(time.Duration(req.TimeoutMS)*time.Millisecond, 30*time.Second) + 2*time.Second

	type answer struct {
		res strata.NodeSearchResult
		err error
	}
	baseSearchPB := nodeSearchRequestToPB(req)
	var freshSearchPB *pb.SearchRequest
	if req.Cursor != "" && req.ResumeMachine != "" {
		cleared := req
		cleared.Cursor = ""
		freshSearchPB = nodeSearchRequestToPB(cleared)
	}
	out := strata.NodeSearchResult{}
	remaining := cmp.Or(req.MaxMatches, 1000)
	var resumeErr error
	pipeline.RunOrdered(ctx, len(nodes), c.cfg.Concurrency,
		func(runCtx context.Context, i int) answer {
			node := nodes[i]
			pbReq := baseSearchPB
			if freshSearchPB != nil && node.MachineID != req.ResumeMachine {
				pbReq = freshSearchPB
			}
			var nodeRes strata.NodeSearchResult
			var warnings []string
			callErr := c.callWithTimeout(runCtx, node, timeout, false, func(ctx context.Context, agent pb.AgentServiceClient) error {
				stream, err := agent.Search(ctx, pbReq)
				if err != nil {
					return err
				}
				for {
					chunk, recvErr := stream.Recv()
					if errors.Is(recvErr, io.EOF) {
						warnings = stream.Trailer().Get(aggregateWarningTrailer)
						return nil
					}
					if recvErr != nil {
						return recvErr
					}
					part := nodeSearchResponseFromPB(chunk, node.MachineID)
					nodeRes.Files = append(nodeRes.Files, part.Files...)
					nodeRes.ScannedFiles += part.ScannedFiles
					nodeRes.MatchedFiles += part.MatchedFiles
					nodeRes.ScannedBytes += part.ScannedBytes
					if part.Next != "" {
						nodeRes.Next = part.Next
					}
				}
			})
			if callErr != nil {
				return answer{err: callErr}
			}
			for _, warning := range warnings {
				nodeRes.Warnings = append(nodeRes.Warnings, strata.NodeWarning{MachineID: node.MachineID, Error: warning})
			}
			return answer{res: nodeRes}
		},
		func(i int, a answer) bool {
			if a.err != nil {
				machine := nodes[i].MachineID
				if errors.Is(a.err, context.DeadlineExceeded) {
					out.NextMachine, out.TimedOut = machine, true
					if machine == req.ResumeMachine {
						out.Next = req.Cursor
					}
					return false
				}
				if machine == req.ResumeMachine {
					resumeErr = fmt.Errorf("resume search on %q: %w", machine, a.err)
					return false
				}
				out.Warnings = append(out.Warnings, strata.NodeWarning{MachineID: machine, Error: a.err.Error()})
				return true
			}
			out.ScannedFiles += a.res.ScannedFiles
			out.ScannedBytes += a.res.ScannedBytes
			out.Warnings = append(out.Warnings, a.res.Warnings...)
			for _, f := range a.res.Files {
				if f.Error != "" {
					out.Files = append(out.Files, f)
					continue
				}
				if remaining <= 0 {
					break
				}
				if len(f.Hits) > remaining {
					f.Hits = f.Hits[:remaining]
					f.More = true
				}
				remaining -= len(f.Hits)
				out.MatchedFiles++
				out.Files = append(out.Files, f)
			}
			if a.res.Next != "" {
				out.Next, out.NextMachine = a.res.Next, nodes[i].MachineID
				return false
			}
			if remaining <= 0 && i+1 < len(nodes) {
				out.NextMachine = nodes[i+1].MachineID
				return false
			}
			return true
		},
	)
	if err := ctx.Err(); err != nil {
		return strata.NodeSearchResult{}, err
	}
	if resumeErr != nil {
		return strata.NodeSearchResult{}, resumeErr
	}
	if out.NextMachine == "" {
		out.NextMachine = followingMachine
	}
	return out, nil
}

// Read asks one agent for lines of one of its live files.
func (c *Client) Read(ctx context.Context, machineID string, req strata.NodeReadRequest) (strata.ReadResult, error) {
	var result strata.ReadResult
	node, err := c.node(ctx, machineID)
	if err != nil {
		return result, err
	}
	err = c.call(ctx, node, func(ctx context.Context, agent pb.AgentServiceClient) error {
		stream, err := agent.Read(ctx, readRequestToPB(req))
		if err != nil {
			return err
		}
		result = strata.ReadResult{}
		for {
			chunk, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				return nil
			}
			if recvErr != nil {
				return recvErr
			}
			if chunk.GetFile() != nil {
				result.File = fileFromPB(chunk.GetFile(), node.MachineID)
			}
			result.Lines = append(result.Lines, linesFromPB(chunk.GetLines())...)
		}
	})
	return result, err
}

// Aggregate runs a node-level Map+Combine aggregation across matching agents
// (1 RPC per node) and reduces their results.
func (c *Client) Aggregate(ctx context.Context, machineID string, req strata.NodeAggregateRequest) (strata.NodeAggregateResult, error) {
	nodes, err := c.Targets(ctx, machineID, req.Source)
	if err != nil {
		return strata.NodeAggregateResult{}, err
	}
	slices.SortFunc(nodes, func(a, b strata.NodeLease) int { return cmp.Compare(a.MachineID, b.MachineID) })
	if req.ResumeMachine != "" {
		first, found := slices.BinarySearchFunc(nodes, req.ResumeMachine, func(node strata.NodeLease, machine string) int {
			return cmp.Compare(node.MachineID, machine)
		})
		if !found {
			return strata.NodeAggregateResult{}, fmt.Errorf("%w: aggregation agent %q is unavailable", strata.ErrNotFound, req.ResumeMachine)
		}
		nodes = nodes[first:]
	}
	if len(nodes) == 0 {
		return strata.NodeAggregateResult{}, nil
	}
	var followingMachine string
	if req.After != "" && req.ResumeMachine != "" && len(nodes) > 1 {
		followingMachine = nodes[1].MachineID
		nodes = nodes[:1]
	}
	aggKeys, err := content.AggregateKeys(req.Spec)
	if err != nil {
		return strata.NodeAggregateResult{}, err
	}
	timeout := cmp.Or(time.Duration(req.TimeoutMS)*time.Millisecond, 30*time.Second) + 2*time.Second

	type answer struct {
		res strata.NodeAggregateResult
		err error
	}
	baseAggPB := aggregateRequestToPB(req)
	var freshAggPB *pb.AggregateRequest
	if req.After != "" && req.ResumeMachine != "" {
		cleared := req
		cleared.After = ""
		freshAggPB = aggregateRequestToPB(cleared)
	}
	agg := content.NewAggregator(aggKeys, req.Spec.MaxGroups, req.Spec.IncludeSample)
	out := strata.NodeAggregateResult{}
	var resumeErr error
	pipeline.RunOrdered(ctx, len(nodes), c.cfg.Concurrency,
		func(runCtx context.Context, i int) answer {
			node := nodes[i]
			pbReq := baseAggPB
			if freshAggPB != nil && node.MachineID != req.ResumeMachine {
				pbReq = freshAggPB
			}
			var nodeRes strata.NodeAggregateResult
			var trailer metadata.MD
			callErr := c.callWithTimeout(runCtx, node, timeout, false, func(ctx context.Context, agent pb.AgentServiceClient) error {
				resp, err := agent.Aggregate(ctx, pbReq, grpc.Trailer(&trailer))
				if err == nil {
					nodeRes = aggregateResponseFromPB(resp, node.MachineID)
				}
				return err
			})
			if callErr != nil {
				return answer{err: callErr}
			}
			for _, warning := range trailer.Get(aggregateWarningTrailer) {
				nodeRes.Warnings = append(nodeRes.Warnings, strata.NodeWarning{MachineID: node.MachineID, Error: warning})
			}
			return answer{res: nodeRes}
		},
		func(i int, a answer) bool {
			if a.err != nil {
				machine := nodes[i].MachineID
				if errors.Is(a.err, context.DeadlineExceeded) {
					out.NextMachine, out.TimedOut = machine, true
					if machine == req.ResumeMachine {
						out.Next = req.After
					}
					return false
				}
				if machine == req.ResumeMachine {
					resumeErr = fmt.Errorf("resume aggregation on %q: %w", machine, a.err)
					return false
				}
				out.Warnings = append(out.Warnings, strata.NodeWarning{MachineID: machine, Error: a.err.Error()})
				return true
			}
			out.ScannedFiles += a.res.ScannedFiles
			out.MatchedFiles += a.res.MatchedFiles
			out.ScannedBytes += a.res.ScannedBytes
			out.Fingerprints = append(out.Fingerprints, a.res.Fingerprints...)
			out.Warnings = append(out.Warnings, a.res.Warnings...)
			agg.Merge(a.res.Aggregate)
			if a.res.Next != "" {
				out.Next, out.NextMachine = a.res.Next, nodes[i].MachineID
				return false
			}
			return true
		},
	)
	if err := ctx.Err(); err != nil {
		return strata.NodeAggregateResult{}, err
	}
	if resumeErr != nil {
		return strata.NodeAggregateResult{}, resumeErr
	}
	if out.NextMachine == "" {
		out.NextMachine = followingMachine
	}
	out.Aggregate = agg.Snapshot(0)
	return out, nil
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
