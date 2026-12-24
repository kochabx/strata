package cluster

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"iter"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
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

func (f *fakeLocal) Files(ctx context.Context, req strata.LocalFilesRequest) (strata.LocalFileListing, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	return strata.LocalFileListing{Files: []strata.FileInfo{{Source: cmpOr(req.Source, "api"), Name: f.name, Size: 3, ModifyTime: modified}}}, nil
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
	if req.SummaryOnly {
		return strata.ScanResult{Summary: &strata.ScanSummary{Count: 2, FirstLine: 7, LastLine: 10}}, nil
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
func agent(t testing.TB, local Local, mutate ...func(*ServerConfig)) string {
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
	listing, err := client.Files(t.Context(), "", strata.LocalFilesRequest{Source: "api"})
	files, warnings := listing.Files, listing.Warnings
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
	listing, _ = client.Files(t.Context(), "m-dead", strata.LocalFilesRequest{})
	warnings = listing.Warnings
	if len(warnings) != 1 || !strings.Contains(warnings[0].Error, ErrNodeCoolingDown.Error()) {
		t.Fatalf("expected cooldown, warnings=%+v", warnings)
	}
	client.breaker.now = func() time.Time { return time.Now().Add(time.Minute) }
	listing, _ = client.Files(t.Context(), "m-dead", strata.LocalFilesRequest{})
	warnings = listing.Warnings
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

func TestUnicastScanSummary(t *testing.T) {
	local := &fakeLocal{name: "a.log"}
	client := newClient(t, ClientConfig{Token: token}, staticNodes{{MachineID: "m", AdvertiseURL: agent(t, local)}})
	req := strata.LocalScanRequest{Source: "api", Name: "a.log", Text: "ERR", SummaryOnly: true, SkipThroughLine: 6}
	result, err := client.Scan(t.Context(), "m", req)
	want := strata.ScanSummary{Count: 2, FirstLine: 7, LastLine: 10}
	if err != nil || len(result.Hits) != 0 || result.Summary == nil || *result.Summary != want {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	local.mu.Lock()
	defer local.mu.Unlock()
	if !local.scan.SummaryOnly || local.scan.SkipThroughLine != 6 {
		t.Fatalf("request=%+v", local.scan)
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
	first := client.conns["m"].client
	// A restarted agent (new instance) replaces the old connection.
	client.nodes = staticNodes{{MachineID: "m", InstanceID: "2", AdvertiseURL: addr}}
	if _, err := client.Read(t.Context(), "m", strata.LocalReadRequest{Source: "api", Name: "a.log"}); err != nil {
		t.Fatal(err)
	}
	if len(client.conns) != 1 || client.conns["m"].instance != "2" || client.conns["m"].client == first || first.GetState() != connectivity.Shutdown {
		t.Fatalf("conns=%v", client.conns)
	}
}

func TestClientConcurrentConnectionClose(t *testing.T) {
	client := newClient(t, ClientConfig{Token: token}, staticNodes(nil))
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			node := strata.NodeLease{MachineID: "m", InstanceID: fmt.Sprint(i), AdvertiseURL: "localhost:4000"}
			if _, err := client.conn(node); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Error(err)
			}
		})
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if _, err := client.conn(strata.NodeLease{MachineID: "m"}); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("connection after close: %v", err)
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

type largeFileStore struct{ query.HotStore }

func (largeFileStore) List(_ context.Context, _ strata.LocalFilesRequest, _ func(string, string)) iter.Seq2[strata.FileInfo, error] {
	return func(yield func(strata.FileInfo, error) bool) {
		for i := 10024; i >= 0; i-- {
			if !yield(strata.FileInfo{Source: "api", Name: fmt.Sprintf("%05d.log", i)}, nil) {
				return
			}
		}
	}
}

func TestAgentFilePagesCoverMoreThanLegacyLimit(t *testing.T) {
	local := query.NewLocal("m1", largeFileStore{})
	nodes := staticNodes{{MachineID: "m1", InstanceID: "1", AdvertiseURL: agent(t, local), Sources: []string{"api"}}}
	client := newClient(t, ClientConfig{Token: token}, nodes)
	listing, err := client.Files(t.Context(), "m1", strata.LocalFilesRequest{Source: "api"})
	files, warnings := listing.Files, listing.Warnings
	if err != nil || len(warnings) != 0 || len(files) != 10025 {
		t.Fatalf("listed %d files with warnings %v: %v", len(files), warnings, err)
	}
	for i, file := range files {
		if want := fmt.Sprintf("%05d.log", i); file.Name != want {
			t.Fatalf("file %d = %q, want %q", i, file.Name, want)
		}
	}
}

func TestFileContinuationSkipsEarlierNodesAndBoundsTransfers(t *testing.T) {
	earlier := &fakeLocal{name: "old.log"}
	active := query.NewLocal("m2", largeFileStore{})
	nodes := staticNodes{
		{MachineID: "m1", InstanceID: "1", AdvertiseURL: agent(t, earlier), Sources: []string{"api"}},
		{MachineID: "m2", InstanceID: "1", AdvertiseURL: agent(t, active), Sources: []string{"api"}},
	}
	client := newClient(t, ClientConfig{Token: token}, nodes)
	listing, err := client.Files(t.Context(), "", strata.LocalFilesRequest{
		Source: "api", AfterMachine: "m2", After: "api\x0000999.log", Limit: 2,
	})
	files, warnings := listing.Files, listing.Warnings
	if err != nil || len(warnings) != 0 || len(files) != 2 || files[0].Name != "01000.log" || files[1].Name != "01001.log" {
		t.Fatalf("files=%v warnings=%v err=%v", files, warnings, err)
	}
	earlier.mu.Lock()
	defer earlier.mu.Unlock()
	if earlier.calls != 0 {
		t.Fatalf("completed node received %d calls", earlier.calls)
	}
}

type snapshotAgent struct {
	fakeLocal
	version string
}

func (f *snapshotAgent) Files(_ context.Context, req strata.LocalFilesRequest) (strata.LocalFileListing, error) {
	version := cmpOr(f.version, "snapshot-v1")
	switch req.After {
	case "":
		return strata.LocalFileListing{Files: []strata.FileInfo{
			{Source: "api", Name: "a.log"},
			{Source: "api", Name: "b.log"},
		}, Snapshots: map[string]string{"api": version}}, nil
	case "api\x00a.log":
		if req.Snapshot == version {
			return strata.LocalFileListing{}, strata.ErrFileSnapshotExpired
		}
	}
	return strata.LocalFileListing{}, fmt.Errorf("unexpected cursor position %q, version %q", req.After, req.Snapshot)
}

func TestFileSnapshotExpirationPropagatesThroughGRPC(t *testing.T) {
	addr := agent(t, &snapshotAgent{})
	client, err := NewClient(ClientConfig{Token: token}, staticNodes{
		{MachineID: "m1", InstanceID: "i1", AdvertiseURL: addr, Sources: []string{"api"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{Nodes: client})
	req := query.FilesRequest{Limit: 1, Filter: strata.Filter{SourceName: "api"}}
	first, err := router.Files(t.Context(), req)
	if err != nil || first.NextCursor == "" {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	req.Cursor = first.NextCursor
	if next, err := router.Files(t.Context(), req); !errors.Is(err, strata.ErrFileSnapshotExpired) || len(next.Files) != 0 || len(next.Warnings) != 0 {
		t.Fatalf("expired snapshot became a partial result: %+v, %v", next, err)
	}
}

type sourceSnapshotAgent struct{ fakeLocal }

func (f *sourceSnapshotAgent) Files(_ context.Context, req strata.LocalFilesRequest) (strata.LocalFileListing, error) {
	if req.After != "" {
		if req.After != strata.LocalFileCursor("logs", "a.log") || req.Snapshot != "logs-version" {
			return strata.LocalFileListing{}, fmt.Errorf("unexpected continuation %q with snapshot %q", req.After, req.Snapshot)
		}
		return strata.LocalFileListing{Files: []strata.FileInfo{{Source: "logs", Name: "b.log"}}, Snapshots: map[string]string{"logs": "logs-version"}}, nil
	}
	files := make([]strata.FileInfo, 0, fileListPageSize+1)
	for i := range fileListPageSize - 1 {
		files = append(files, strata.FileInfo{Source: "api", Name: fmt.Sprintf("%03d.log", i)})
	}
	return strata.LocalFileListing{Files: append(files,
		strata.FileInfo{Source: "logs", Name: "a.log"},
		strata.FileInfo{Source: "logs", Name: "b.log"},
	), Snapshots: map[string]string{"api": "api-version", "logs": "logs-version"}}, nil
}

func TestListFilesSourceSnapshots(t *testing.T) {
	local := &sourceSnapshotAgent{}
	svc := agentService{local: local}
	page, err := svc.ListFiles(t.Context(), &pb.ListFilesRequest{PageSize: fileListPageSize})
	if err != nil {
		t.Fatal(err)
	}
	versions := page.GetSourceSnapshots()
	if len(page.GetFiles()) != fileListPageSize || len(versions) != 2 ||
		versions["api"] != "api-version" || versions["logs"] != "logs-version" {
		t.Fatalf("files=%d, source snapshots=%v", len(page.GetFiles()), versions)
	}

	addr := agent(t, local)
	client, err := NewClient(ClientConfig{Token: token}, staticNodes{
		{MachineID: "m1", InstanceID: "i1", AdvertiseURL: addr, Sources: []string{"api", "logs"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	listing, err := client.Files(t.Context(), "m1", strata.LocalFilesRequest{TrackSnapshot: true})
	files, warnings := listing.Files, listing.Warnings
	if err != nil || len(warnings) != 0 || len(files) != fileListPageSize+1 {
		t.Fatalf("files=%d, warnings=%v, error=%v", len(files), warnings, err)
	}
	for _, f := range files {
		if listing.SnapshotOf(f) != versions[f.Source] {
			t.Fatalf("%s/%s snapshot=%q, want %q", f.Source, f.Name, listing.SnapshotOf(f), versions[f.Source])
		}
	}
}

func TestFileSnapshotsAreScopedByAgentAndSource(t *testing.T) {
	nodes := staticNodes{
		{MachineID: "m1", InstanceID: "i1", AdvertiseURL: agent(t, &snapshotAgent{version: "v1"}), Sources: []string{"api"}},
		{MachineID: "m2", InstanceID: "i2", AdvertiseURL: agent(t, &snapshotAgent{version: "v2"}), Sources: []string{"api"}},
	}
	client := newClient(t, ClientConfig{Token: token}, nodes)
	listing, err := client.Files(t.Context(), "", strata.LocalFilesRequest{TrackSnapshot: true})
	if err != nil || len(listing.Warnings) != 0 || len(listing.Files) != 4 || len(listing.Snapshots) != 2 {
		t.Fatalf("listing=%+v err=%v", listing, err)
	}
	want := map[string]string{"m1": "v1", "m2": "v2"}
	for _, f := range listing.Files {
		if got := listing.SnapshotOf(f); got != want[f.MachineID] {
			t.Fatalf("%s/%s snapshot %q, want %q", f.MachineID, f.Source, got, want[f.MachineID])
		}
	}
}

func TestFromStatusMapsCanceled(t *testing.T) {
	err := fromStatus(strata.NodeLease{MachineID: "m1"}, status.Error(codes.Canceled, "canceled"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("fromStatus(codes.Canceled) = %v, want context.Canceled", err)
	}
}

func TestClusterMTLS(t *testing.T) {
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "strata-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0600); err != nil {
		t.Fatal(err)
	}
	writeLeaf := func(prefix string, usage x509.ExtKeyUsage) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(2),
			Subject:      pkix.Name{CommonName: prefix},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caTmpl, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		certPath := filepath.Join(dir, prefix+".crt")
		keyPath := filepath.Join(dir, prefix+".key")
		if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
			t.Fatal(err)
		}
		return certPath, keyPath
	}
	srvCert, srvKey := writeLeaf("server", x509.ExtKeyUsageServerAuth)
	cliCert, cliKey := writeLeaf("client", x509.ExtKeyUsageClientAuth)

	local := &fakeLocal{name: "tls.log"}
	addr := agent(t, local, func(cfg *ServerConfig) {
		cfg.TLS = TLSConfig{Enabled: true, CertFile: srvCert, KeyFile: srvKey, CAFile: caFile}
	})
	nodes := staticNodes{{MachineID: "m-tls", InstanceID: "1", AdvertiseURL: addr, Sources: []string{"api"}}}
	client := newClient(t, ClientConfig{
		Token: token,
		TLS:   TLSConfig{Enabled: true, CertFile: cliCert, KeyFile: cliKey, CAFile: caFile},
	}, nodes)
	listing, err := client.Files(t.Context(), "", strata.LocalFilesRequest{Source: "api"})
	if err != nil || len(listing.Files) != 1 || listing.Files[0].Name != "tls.log" {
		t.Fatalf("mTLS Files = %+v, err=%v", listing, err)
	}
}
