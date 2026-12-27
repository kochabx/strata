package cluster

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/kochabx/kit/fault"
	kitgrpc "github.com/kochabx/kit/x/transport/grpc"
	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// NodeReader executes live reads on this agent, inside the source sandbox.
type NodeReader interface {
	Files(context.Context, strata.NodeFilesRequest) (strata.LiveFileListing, error)
	Scan(context.Context, strata.NodeScanRequest) (strata.ScanResult, error)
	Read(context.Context, strata.NodeReadRequest) (strata.ReadResult, error)
	Aggregate(context.Context, strata.NodeAggregateRequest) (strata.NodeAggregateResult, error)
}

// ServerConfig configures the agent's internal gRPC listener, isolated from
// the public monitoring port.
type ServerConfig struct {
	MachineID  string
	InstanceID string
	Sources    []string
	Version    string
	Address    string
	Token      string
	TLS        TLSConfig

	// Debug enables gRPC server reflection for grpcurl.
	Debug           bool
	Logger          *slog.Logger
	ShutdownTimeout time.Duration
}

// maxMessageBytes bounds one RPC message; scan slices with long lines and
// context can exceed gRPC's 4 MiB default.
const maxMessageBytes = 64 << 20

// Server is the agent side of the internal RPC.
type Server struct {
	grpc *kitgrpc.Server
}

func NewServer(cfg ServerConfig, reader NodeReader) (*Server, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("cluster server: internal token is empty")
	}
	serverOpts := []grpc.ServerOption{
		grpc.MaxSendMsgSize(maxMessageBytes),
		grpc.MaxConcurrentStreams(64),
		// Servers keep connections alive with pings; allow them.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	}
	if cfg.TLS.Enabled {
		tlsCfg, err := cfg.TLS.serverTLS()
		if err != nil {
			return nil, err
		}
		serverOpts = append(serverOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	opts := []kitgrpc.Option{
		kitgrpc.WithAddr(cfg.Address),
		kitgrpc.WithLogger(cfg.Logger),
		kitgrpc.WithOTel(false),
		kitgrpc.WithReflection(cfg.Debug),
		kitgrpc.WithHealthServer(true),
		kitgrpc.WithShutdownTimeout(cfg.ShutdownTimeout),
		kitgrpc.WithUnaryInterceptor(unaryAuth(cfg.Token)),
		kitgrpc.WithStreamInterceptor(streamAuth(cfg.Token)),
		kitgrpc.WithServerOptions(serverOpts...),
	}
	server := kitgrpc.NewServer(opts...)
	if cfg.InstanceID == "" {
		cfg.InstanceID = uuid.NewV7().String()
	}
	pb.RegisterAgentServiceServer(server.GRPCServer(), agentService{
		reader:  reader,
		info:    &pb.InfoResponse{MachineId: cfg.MachineID, InstanceId: cfg.InstanceID, Sources: slices.Clone(cfg.Sources), Version: cfg.Version},
		sem:     make(chan struct{}, 24),
		fastSem: make(chan struct{}, 16),
	})
	return &Server{grpc: server}, nil
}

// Start binds the listener synchronously so address errors fail startup.
func (s *Server) Start(ctx context.Context) error {
	if err := s.grpc.Start(ctx); err != nil {
		return fmt.Errorf("cluster listen: %w", err)
	}
	return nil
}

// Addr is the bound address once started.
func (s *Server) Addr() string { return s.grpc.Addr() }

func (s *Server) Stop(ctx context.Context) error { return s.grpc.Stop(ctx) }
func (s *Server) Done() <-chan struct{}          { return s.grpc.Done() }
func (s *Server) Err() error                     { return s.grpc.Err() }

// authorized compares the bearer token in constant time.
func authorized(ctx context.Context, expected []byte) error {
	md, _ := metadata.FromIncomingContext(ctx)
	for _, value := range md.Get(authorizationMetadata) {
		if subtle.ConstantTimeCompare([]byte(value), expected) == 1 {
			return nil
		}
	}
	return status.Error(codes.Unauthenticated, "invalid internal token")
}

func unaryAuth(token string) grpc.UnaryServerInterceptor {
	expected := []byte(bearerPrefix + token)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}
		if err := authorized(ctx, expected); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func streamAuth(token string) grpc.StreamServerInterceptor {
	expected := []byte(bearerPrefix + token)
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(srv, ss)
		}
		if err := authorized(ss.Context(), expected); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

// agentService adapts NodeReader to the generated service; Follow stays
// unimplemented until tail -f ships.
type agentService struct {
	pb.UnimplementedAgentServiceServer
	reader NodeReader
	info    *pb.InfoResponse
	sem     chan struct{} // heavy Scan / Search / Aggregate
	fastSem chan struct{} // lightweight ListFiles / Read
}

func (s agentService) acquire(ctx context.Context) error {
	return acquireSem(ctx, s.sem)
}

func (s agentService) release() {
	releaseSem(s.sem)
}

func (s agentService) acquireFast(ctx context.Context) error {
	return acquireSem(ctx, s.fastSem)
}

func (s agentService) releaseFast() {
	releaseSem(s.fastSem)
}

func acquireSem(ctx context.Context, sem chan struct{}) error {
	if sem == nil {
		return nil
	}
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return toFault(ctx.Err())
	}
}

func releaseSem(sem chan struct{}) {
	if sem != nil {
		<-sem
	}
}

func (s agentService) Info(context.Context, *pb.InfoRequest) (*pb.InfoResponse, error) {
	return s.info, nil
}

const (
	aggregateWarningTrailer = "strata-aggregate-warning-bin"
	fileListWarningTrailer  = "strata-file-list-warning"
	fileListPageSize        = 512
)

func (s agentService) ListFiles(req *pb.ListFilesRequest, stream grpc.ServerStreamingServer[pb.ListFilesResponse]) error {
	ctx := stream.Context()
	if err := s.acquireFast(ctx); err != nil {
		return err
	}
	defer s.releaseFast()
	request := strata.NodeFilesRequest{
		Source:    req.GetSource(),
		Name:      req.GetName(),
		Contains:  req.GetContains(),
		TimeRange: strata.TimeRange{Start: req.GetStartUnix(), End: req.GetEndUnix()},
	}
	request.After = string(req.GetAfter())
	request.IncludeFingerprint = req.GetIncludeFingerprint()
	pageSize := int(min(req.GetPageSize(), fileListPageSize))
	if pageSize > 0 {
		request.Limit = pageSize + 1
	}
	page, err := s.reader.Files(ctx, request)
	files := page.Files
	var next []byte
	if pageSize > 0 && len(files) > pageSize {
		files = files[:pageSize]
		last := files[len(files)-1]
		next = []byte(strata.LiveFileCursor(last.Source, last.Name))
	}
	if errors.Is(err, strata.ErrIncompleteFileList) {
		stream.SetTrailer(metadata.Pairs(fileListWarningTrailer, err.Error()))
	} else if err != nil {
		return toFault(err)
	}
	if len(files) == 0 {
		return stream.Send(&pb.ListFilesResponse{Next: next})
	}
	for i := 0; i < len(files); i += fileListPageSize {
		end := min(i+fileListPageSize, len(files))
		batch := make([]*pb.FileInfo, 0, end-i)
		for _, f := range files[i:end] {
			batch = append(batch, fileToPB(f))
		}
		var batchNext []byte
		if end == len(files) {
			batchNext = next
		}
		if err := stream.Send(&pb.ListFilesResponse{Files: batch, Next: batchNext}); err != nil {
			return err
		}
	}
	return nil
}

func (s agentService) Scan(ctx context.Context, req *pb.ScanRequest) (*pb.ScanResponse, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	result, err := s.reader.Scan(ctx, scanRequestFromPB(req))
	if err != nil {
		return nil, toFault(err)
	}
	return scanResultToPB(result), nil
}

func (s agentService) Search(req *pb.SearchRequest, stream grpc.ServerStreamingServer[pb.SearchResponse]) error {
	ctx := stream.Context()
	searcher, ok := s.reader.(interface {
		Search(context.Context, strata.NodeSearchRequest) (strata.NodeSearchResult, error)
	})
	if !ok {
		return status.Error(codes.Unimplemented, "batch search is not supported")
	}
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.release()
	result, err := searcher.Search(ctx, nodeSearchRequestFromPB(req))
	if err != nil {
		return toFault(err)
	}
	if len(result.Warnings) > 0 {
		stream.SetTrailer(metadata.Pairs(aggregateWarningTrailer, result.Warnings[0].Error))
	}
	pbResp := nodeSearchResponseToPB(result)
	for _, f := range pbResp.GetFiles() {
		if err := stream.Send(&pb.SearchResponse{Files: []*pb.SearchFileResult{f}}); err != nil {
			return err
		}
	}
	return stream.Send(&pb.SearchResponse{
		ScannedFiles: pbResp.GetScannedFiles(),
		MatchedFiles: pbResp.GetMatchedFiles(),
		ScannedBytes: pbResp.GetScannedBytes(),
		Next:         pbResp.GetNext(),
	})
}

func (s agentService) Read(req *pb.ReadRequest, stream grpc.ServerStreamingServer[pb.ReadResponse]) error {
	ctx := stream.Context()
	if err := s.acquireFast(ctx); err != nil {
		return err
	}
	defer s.releaseFast()
	result, err := s.reader.Read(ctx, readRequestFromPB(req))
	if err != nil {
		return toFault(err)
	}
	filePB := fileToPB(result.File)
	linesPB := linesToPB(result.Lines)
	if len(linesPB) == 0 {
		return stream.Send(&pb.ReadResponse{File: filePB})
	}
	const chunkSize = 256
	for i := 0; i < len(linesPB); i += chunkSize {
		end := min(i+chunkSize, len(linesPB))
		var chunkFile *pb.FileInfo
		if i == 0 {
			chunkFile = filePB
		}
		if err := stream.Send(&pb.ReadResponse{File: chunkFile, Lines: linesPB[i:end]}); err != nil {
			return err
		}
	}
	return nil
}

func (s agentService) Aggregate(ctx context.Context, req *pb.AggregateRequest) (*pb.AggregateResponse, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	result, err := s.reader.Aggregate(ctx, aggregateRequestFromPB(req))
	if err != nil {
		return nil, toFault(err)
	}
	if len(result.Warnings) > 0 {
		_ = grpc.SetTrailer(ctx, metadata.Pairs(aggregateWarningTrailer, result.Warnings[0].Error))
	}
	return aggregateResponseToPB(result), nil
}

// toFault maps domain errors to faults, which kit's interceptor turns into
// gRPC status codes the client maps back.
func toFault(err error) error {
	message := strings.TrimSpace(err.Error())
	switch {
	case errors.Is(err, strata.ErrNotFound):
		return fault.NotFound(message)
	case errors.Is(err, strata.ErrOnlineFileChanged):
		return status.Error(codes.FailedPrecondition, message)
	case errors.Is(err, strata.ErrInvalidInput):
		return fault.InvalidArgument(message)
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, message)
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, message)
	}
	return status.Error(codes.Internal, message)
}
