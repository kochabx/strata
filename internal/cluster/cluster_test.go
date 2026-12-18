package cluster

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const token = "0123456789abcdef0123456789abcdef"

type fakeLocal struct {
	name  string
	scan  strata.LocalScanRequest
	mu    sync.Mutex
	calls int
}

func (f *fakeLocal) Files(ctx context.Context, req strata.LocalFilesRequest) ([]strata.FileInfo, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	return []strata.FileInfo{{Source: cmpOr(req.Source, "api"), Name: f.name, Size: 3, ModifyTime: modified}}, nil
}

func (f *fakeLocal) Scan(_ context.Context, req strata.LocalScanRequest) (strata.ScanResult, error) {
	f.mu.Lock()
	f.scan = req
	f.mu.Unlock()
	switch req.Name {
	case "missing":
		return strata.ScanResult{}, strata.ErrNotFound
	case "bad":
		return strata.ScanResult{}, strata.ErrInvalidInput
	}
	return strata.ScanResult{
		Hits: []strata.Match{{
			Line:   7,
			Text:   req.Text,
			Before: []strata.TextLine{{Number: 6, Text: "before"}},
			After:  []strata.TextLine{{Number: 8, Text: "after", Truncated: true}},
		}},
		More:    true,
		Next:    &strata.ScanPosition{Offset: 4096, Line: 90},
		Scanned: 4096,
	}, nil
}

func (f *fakeLocal) Read(_ context.Context, req strata.LocalReadRequest) (strata.ReadResult, error) {
	return strata.ReadResult{
		File:  strata.FileInfo{Source: req.Source, Name: req.Name, Size: 10},
		Lines: []strata.TextLine{{Number: 1, Text: "x"}},
	}, nil
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

type staticNodes []strata.NodeLease

func (n staticNodes) ListActiveNodes(context.Context) ([]strata.NodeLease, error) { return n, nil }

// agent starts a real agent gRPC server on a loopback port.
func agent(t *testing.T, local Local, mutate ...func(*ServerConfig)) string {
	t.Helper()
	cfg := ServerConfig{Address: "127.0.0.1:0", Token: token}
	for _, m := range mutate {
		m(&cfg)
	}
	srv, err := NewServer(cfg, local)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })
	return srv.Addr()
}

func deadAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // connection refused from now on
	return addr
}

func newClient(t *testing.T, cfg ClientConfig, nodes NodeLister) *Client {
	t.Helper()
	client, err := NewClient(cfg, nodes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestFanOutPrunesBySourceAndToleratesDeadNodes(t *testing.T) {
	a, b := &fakeLocal{name: "a.log"}, &fakeLocal{name: "b.log"}
	nodes := staticNodes{
		{MachineID: "m-a", InstanceID: "1", AdvertiseURL: agent(t, a), Sources: []string{"api"}},
		{MachineID: "m-b", InstanceID: "1", AdvertiseURL: agent(t, b), Sources: []string{"web"}},
		{MachineID: "m-dead", InstanceID: "1", AdvertiseURL: deadAddr(t), Sources: []string{"api"}},
	}
	client := newClient(t, ClientConfig{Token: token}, nodes)
	start := time.Now()
	files, warnings, err := client.Files(t.Context(), "", strata.LocalFilesRequest{Source: "api"})
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("dead node was not a fast failure: %v", time.Since(start))
	}
	if len(files) != 1 || files[0].MachineID != "m-a" || files[0].Location != strata.LocationLocal || files[0].ModifyTime.Year() != 2026 {
		t.Fatalf("files=%+v (web node must be pruned)", files)
	}
	if len(warnings) != 1 || warnings[0].MachineID != "m-dead" {
		t.Fatalf("warnings=%+v", warnings)
	}
	if b.calls != 0 {
		t.Fatal("node without the source was called")
	}
	// The dead node is skipped during the cooldown, then retried.
	_, warnings, _ = client.Files(t.Context(), "m-dead", strata.LocalFilesRequest{})
	if len(warnings) != 1 || !strings.Contains(warnings[0].Error, ErrNodeCoolingDown.Error()) {
		t.Fatalf("expected cooldown, warnings=%+v", warnings)
	}
	client.breaker.now = func() time.Time { return time.Now().Add(time.Minute) }
	_, warnings, _ = client.Files(t.Context(), "m-dead", strata.LocalFilesRequest{})
	if len(warnings) != 1 || strings.Contains(warnings[0].Error, ErrNodeCoolingDown.Error()) {
		t.Fatalf("cooldown not lifted, warnings=%+v", warnings)
	}
	if calls, failures, _ := client.Stats(); calls < 3 || failures < 2 {
		t.Fatalf("stats calls=%d failures=%d", calls, failures)
	}
}

func TestUnicastScanCarriesRequestAndMapsErrors(t *testing.T) {
	local := &fakeLocal{name: "a.log"}
	client := newClient(t, ClientConfig{Token: token}, staticNodes{{MachineID: "m", AdvertiseURL: agent(t, local)}})
	rules := []strata.RedactRule{{Name: "phone", Searchable: true, Pattern: `\d+`, KeepPrefix: 3, KeepSuffix: 4, Sources: []string{"api"}}}
	req := strata.LocalScanRequest{
		Source: "api", Name: "a.log", Text: "ERR", Before: 2, After: 3, MaxMatches: 5,
		Redact: rules, TimeoutMS: 30000, MaxBytes: 1 << 20, Start: strata.ScanPosition{Offset: 10, Line: 2},
	}
	result, err := client.Scan(t.Context(), "m", req)
	if err != nil {
		t.Fatal(err)
	}
	hit := result.Hits[0]
	if hit.Line != 7 || hit.Text != "ERR" || hit.Before[0].Text != "before" || !hit.After[0].Truncated {
		t.Fatalf("hit=%+v", hit)
	}
	if !result.More || result.Next == nil || *result.Next != (strata.ScanPosition{Offset: 4096, Line: 90}) || result.Scanned != 4096 {
		t.Fatalf("result=%+v", result)
	}
	got := local.scan
	if got.TimeoutMS != 30000 || got.MaxBytes != 1<<20 || got.Before != 2 || got.After != 3 || got.MaxMatches != 5 ||
		got.Start != req.Start || len(got.Redact) != 1 || got.Redact[0].Sources[0] != "api" || got.Redact[0].KeepPrefix != 3 || got.Redact[0].KeepSuffix != 4 ||
		!got.Redact[0].Searchable {
		t.Fatalf("request not delivered intact: %+v", got)
	}
	if _, err := client.Scan(t.Context(), "m", strata.LocalScanRequest{Name: "missing"}); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("not found err=%v", err)
	}
	if _, err := client.Scan(t.Context(), "m", strata.LocalScanRequest{Name: "bad"}); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("invalid err=%v", err)
	}
	if _, err := client.Scan(t.Context(), "other", strata.LocalScanRequest{}); !errors.Is(err, strata.ErrNotFound) {
		t.Fatalf("unknown machine err=%v", err)
	}
	read, err := client.Read(t.Context(), "m", strata.LocalReadRequest{Source: "api", Name: "x"})
	if err != nil || read.File.MachineID != "m" || read.File.Location != strata.LocationLocal || read.Lines[0].Text != "x" {
		t.Fatalf("read=%+v err=%v", read, err)
	}
	// Not-found answers are not node failures.
	if _, failures, _ := client.Stats(); failures != 0 {
		t.Fatalf("failures=%d", failures)
	}
}

func TestInternalRPCRequiresToken(t *testing.T) {
	addr := agent(t, &fakeLocal{})
	client := newClient(t, ClientConfig{Token: strings.Repeat("x", 32)}, staticNodes{{MachineID: "m", AdvertiseURL: addr}})
	if _, err := client.Scan(t.Context(), "m", strata.LocalScanRequest{}); err == nil || !strings.Contains(err.Error(), "Unauthenticated") {
		t.Fatalf("wrong token accepted: %v", err)
	}
	// Streams are guarded too, and Follow is reserved.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	agentClient := pb.NewAgentServiceClient(conn)
	for name, ctx := range map[string]context.Context{
		"anonymous": t.Context(),
		"token":     metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+token),
	} {
		stream, err := agentClient.Follow(ctx, &pb.FollowRequest{Source: "api", Name: "a.log"})
		if err == nil {
			_, err = stream.Recv()
		}
		want := codes.Unauthenticated
		if name == "token" {
			want = codes.Unimplemented
		}
		if status.Code(err) != want {
			t.Fatalf("%s follow: %v, want %s", name, err, want)
		}
	}
	// gRPC Health v1 answers for probes.
	ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+token)
	health, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || health.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health=%v err=%v", health, err)
	}
}

func TestClientReusesConnectionPerInstance(t *testing.T) {
	addr := agent(t, &fakeLocal{name: "a.log"})
	nodes := staticNodes{{MachineID: "m", InstanceID: "1", AdvertiseURL: addr}}
	client := newClient(t, ClientConfig{Token: token}, nodes)
	for range 3 {
		if _, err := client.Read(t.Context(), "m", strata.LocalReadRequest{Source: "api", Name: "a.log"}); err != nil {
			t.Fatal(err)
		}
	}
	if len(client.conns) != 1 {
		t.Fatalf("conns=%d, want 1", len(client.conns))
	}
	first := client.conns["m/1"]
	// A restarted agent (new instance) replaces the old connection.
	client.nodes = staticNodes{{MachineID: "m", InstanceID: "2", AdvertiseURL: addr}}
	if _, err := client.Read(t.Context(), "m", strata.LocalReadRequest{Source: "api", Name: "a.log"}); err != nil {
		t.Fatal(err)
	}
	if len(client.conns) != 1 || client.conns["m/2"] == nil || client.conns["m/2"] == first {
		t.Fatalf("conns=%v", client.conns)
	}
}

type memoryNodes struct {
	mu      sync.Mutex
	renews  int
	current map[string]string
}

func (m *memoryNodes) RenewNode(_ context.Context, n strata.NodeLease, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.renews++
	m.current[n.MachineID] = n.InstanceID
	return nil
}

func (m *memoryNodes) ReleaseNode(_ context.Context, machine, instance string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current[machine] == instance {
		delete(m.current, machine)
	}
	return nil
}

func TestHeartbeatRenewsAndReleasesOwnInstanceOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryNodes{current: map[string]string{}}
		cfg := HeartbeatConfig{MachineID: "m", AdvertiseURL: "10.0.0.1:9090", Interval: 10 * time.Second}
		old, _ := NewHeartbeat(cfg, store)
		ctx, cancel := context.WithCancel(t.Context())
		if err := old.Start(ctx); err != nil {
			t.Fatal(err)
		}
		cancel() // canceling the start context must not stop renewal
		time.Sleep(35 * time.Second)
		synctest.Wait()
		if store.renews != 4 {
			t.Fatalf("renews=%d, want 4", store.renews)
		}
		successor, _ := NewHeartbeat(cfg, store)
		if err := successor.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := old.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if store.current["m"] != successor.Lease().InstanceID {
			t.Fatal("old instance released its successor's lease")
		}
		if err := successor.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, ok := store.current["m"]; ok {
			t.Fatal("lease not released")
		}
	})
}

func TestResolveAdvertiseURL(t *testing.T) {
	for in, want := range map[string]string{
		"10.1.2.3:9090":    "10.1.2.3:9090",
		"agent.local:9443": "agent.local:9443",
	} {
		if got, err := ResolveAdvertiseURL(in, ":9090"); err != nil || got != want {
			t.Fatalf("%q: got=%q err=%v", in, got, err)
		}
	}
	if got, err := ResolveAdvertiseURL("", "127.0.0.1:9090"); err != nil || got != "127.0.0.1:9090" {
		t.Fatalf("got=%q err=%v", got, err)
	}
	if got, err := ResolveAdvertiseURL("", ":9090"); err == nil && (strings.Contains(got, "://") || strings.Contains(got, "127.0.0.1")) {
		t.Fatalf("auto-detected %q", got)
	}
	for _, bad := range []string{"http://10.0.0.1:9090", "ftp://x", "agent-without-port", ":9090"} {
		if _, err := ResolveAdvertiseURL(bad, ":9090"); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

type countingNodeLister struct {
	calls int
}

func (l *countingNodeLister) ListActiveNodes(context.Context) ([]strata.NodeLease, error) {
	l.calls++
	return []strata.NodeLease{{MachineID: "node", Sources: []string{"api"}}}, nil
}

func TestNodeSnapshotSharesRegistryLookup(t *testing.T) {
	lister := &countingNodeLister{}
	client := &Client{nodes: lister}
	ctx := client.WithNodeSnapshot(t.Context())
	if files, err := client.Targets(ctx, "", "api"); err != nil || len(files) != 1 {
		t.Fatalf("targets=%v err=%v", files, err)
	}
	if node, err := client.node(ctx, "node"); err != nil || node.MachineID != "node" {
		t.Fatalf("node=%v err=%v", node, err)
	}
	if lister.calls != 1 {
		t.Fatalf("registry calls=%d", lister.calls)
	}
}
