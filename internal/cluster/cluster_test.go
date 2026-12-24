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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
		FileIdentity: req.FileIdentity,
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

func (f *fakeLocal) Aggregate(_ context.Context, req strata.NodeAggregateRequest) (strata.NodeAggregateResult, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if req.Name == "missing" {
		return strata.NodeAggregateResult{}, strata.ErrNotFound
	}
	return strata.NodeAggregateResult{
		Aggregate: strata.ScanAggregate{
			Keys:         req.Spec.GroupBy,
			TotalMatched: 2,
			Buckets: []strata.AggregateBucket{{
				Values: []string{"500"},
				Count:  2,
				Files:  1,
				Sample: `{"errno":500}`,
			}},
		},
		ScannedFiles: 1,
		MatchedFiles: 1,
		ScannedBytes: 128,
		Fingerprints: []strata.ArchiveIdentity{{SourceName: req.Source, Name: f.name, Fingerprint: "fp-1"}},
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
		Source: "api", Name: "a.log", Text: "ERR", FileIdentity: "open-file-checkpoint", Before: 2, After: 3, MaxMatches: 5,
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
	if !result.More || result.Next == nil || *result.Next != (strata.ScanPosition{Offset: 4096, Line: 90}) || result.Scanned != 4096 || result.FileIdentity != req.FileIdentity {
		t.Fatalf("result=%+v", result)
	}
	got := local.scan
	if got.TimeoutMS != 30000 || got.MaxBytes != 1<<20 || got.Before != 2 || got.After != 3 || got.MaxMatches != 5 ||
		got.Start != req.Start || got.FileIdentity != req.FileIdentity || len(got.Redact) != 1 || got.Redact[0].Sources[0] != "api" || got.Redact[0].KeepPrefix != 3 || got.Redact[0].KeepSuffix != 4 ||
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

func (largeFileStore) List(_ context.Context, _ strata.LocalFilesRequest) iter.Seq2[strata.FileInfo, error] {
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

type changedFileAgent struct{ fakeLocal }

func (f *changedFileAgent) Scan(_ context.Context, _ strata.LocalScanRequest) (strata.ScanResult, error) {
	return strata.ScanResult{}, strata.ErrOnlineFileChanged
}

type pagedKeysetAgent struct{ fakeLocal }

func (f *pagedKeysetAgent) Files(_ context.Context, req strata.LocalFilesRequest) (strata.LocalFileListing, error) {
	all := []strata.FileInfo{
		{Source: "api", Name: "a.log"},
		{Source: "logs", Name: "b.log"},
		{Source: "logs", Name: "c.log"},
	}
	var out []strata.FileInfo
	for _, file := range all {
		if strata.LocalFileCursor(file.Source, file.Name) > req.After {
			out = append(out, file)
		}
	}
	return strata.LocalFileListing{Files: out}, nil
}

func TestListFilesKeysetAndOnlineFileChangedThroughGRPC(t *testing.T) {
	client, err := NewClient(ClientConfig{Token: token}, staticNodes{
		{MachineID: "m1", InstanceID: "i1", AdvertiseURL: agent(t, &pagedKeysetAgent{}), Sources: []string{"api", "logs"}},
		{MachineID: "m2", InstanceID: "i2", AdvertiseURL: agent(t, &changedFileAgent{}), Sources: []string{"api"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	router := query.NewRouter(query.Config{Mode: strata.ModeOnline}, query.Deps{Nodes: client})
	req := query.FilesRequest{Filter: strata.Filter{MachineID: "m1"}, Limit: 2}
	first, err := router.Files(t.Context(), req)
	if err != nil || len(first.Files) != 2 || first.Files[0].Name != "a.log" || first.Files[1].Name != "b.log" || first.NextCursor == "" {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	req.Cursor = first.NextCursor
	second, err := router.Files(t.Context(), req)
	if err != nil || len(second.Files) != 1 || second.Files[0].Name != "c.log" || second.NextCursor != "" {
		t.Fatalf("second page: %+v, %v", second, err)
	}

	_, err = client.Scan(t.Context(), "m2", strata.LocalScanRequest{Source: "api", Name: "a.log", FileIdentity: "prev"})
	if !errors.Is(err, strata.ErrOnlineFileChanged) {
		t.Fatalf("Scan error = %v, want ErrOnlineFileChanged", err)
	}
	if _, failures, _ := client.Stats(); failures != 0 {
		t.Fatalf("ErrOnlineFileChanged counted as node failure: failures=%d", failures)
	}
	// Node breaker must not trip on ErrOnlineFileChanged.
	if _, err := client.Read(t.Context(), "m2", strata.LocalReadRequest{Source: "api", Name: "a.log"}); err != nil {
		t.Fatalf("Read after ErrOnlineFileChanged failed: %v", err)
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

type countingLocal struct {
	fakeLocal
	filesCalls atomic.Int32
}

func (c *countingLocal) Files(ctx context.Context, req strata.LocalFilesRequest) (strata.LocalFileListing, error) {
	c.filesCalls.Add(1)
	return c.fakeLocal.Files(ctx, req)
}

type mutableNodes struct {
	mu    sync.Mutex
	nodes []strata.NodeLease
}

func (m *mutableNodes) ListActiveNodes(context.Context) ([]strata.NodeLease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.nodes), nil
}

func TestClientFilesPropagatesCancelAndStopsAtLimitInMachineOrder(t *testing.T) {
	l1 := &countingLocal{fakeLocal: fakeLocal{name: "a.log"}}
	l2 := &countingLocal{fakeLocal: fakeLocal{name: "b.log"}}
	a1 := agent(t, l1)
	a2 := agent(t, l2)
	nodes := staticNodes{
		{MachineID: "m2", AdvertiseURL: a2, Sources: []string{"api"}},
		{MachineID: "m1", AdvertiseURL: a1, Sources: []string{"api"}},
	}
	client := newClient(t, ClientConfig{Token: token, Concurrency: 4}, nodes)

	// Limit=1 should be satisfied by m1 and never call m2.
	listing, err := client.Files(t.Context(), "", strata.LocalFilesRequest{Source: "api", Limit: 1})
	if err != nil || len(listing.Files) != 1 || listing.Files[0].MachineID != "m1" {
		t.Fatalf("Files(Limit=1) = %+v, err=%v", listing, err)
	}
	if l1.filesCalls.Load() != 1 || l2.filesCalls.Load() != 0 {
		t.Fatalf("expected only m1 called, got m1=%d m2=%d", l1.filesCalls.Load(), l2.filesCalls.Load())
	}

	// Canceled context must return ctx.Err() rather than swallowing into warnings.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.Files(ctx, "", strata.LocalFilesRequest{Source: "api"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Files(canceled) err = %v, want context.Canceled", err)
	}
}

func TestClientPrunesRemovedNodeConnections(t *testing.T) {
	a1 := agent(t, &fakeLocal{name: "a.log"})
	a2 := agent(t, &fakeLocal{name: "b.log"})
	reg := &mutableNodes{nodes: []strata.NodeLease{
		{MachineID: "m1", InstanceID: "i1", AdvertiseURL: a1, Sources: []string{"api"}},
		{MachineID: "m2", InstanceID: "i2", AdvertiseURL: a2, Sources: []string{"api"}},
	}}
	client := newClient(t, ClientConfig{Token: token}, reg)
	if _, err := client.Files(t.Context(), "", strata.LocalFilesRequest{Source: "api"}); err != nil {
		t.Fatal(err)
	}
	client.mu.Lock()
	initialConns := len(client.conns)
	client.mu.Unlock()
	if initialConns != 2 {
		t.Fatalf("expected 2 cached conns, got %d", initialConns)
	}

	reg.mu.Lock()
	reg.nodes = reg.nodes[:1]
	reg.mu.Unlock()

	if _, err := client.Files(t.Context(), "", strata.LocalFilesRequest{Source: "api"}); err != nil {
		t.Fatal(err)
	}
	client.mu.Lock()
	_, hasM1 := client.conns["m1"]
	_, hasM2 := client.conns["m2"]
	client.mu.Unlock()
	if !hasM1 || hasM2 {
		t.Fatalf("expected m1 kept and m2 pruned, got hasM1=%v hasM2=%v", hasM1, hasM2)
	}
}

func TestClientAggregateNodeLevelMapReduce(t *testing.T) {
	l1 := &fakeLocal{name: "a.log"}
	l2 := &fakeLocal{name: "b.log"}
	a1 := agent(t, l1)
	a2 := agent(t, l2)
	nodes := staticNodes{
		{MachineID: "m1", AdvertiseURL: a1, Sources: []string{"api"}},
		{MachineID: "m2", AdvertiseURL: a2, Sources: []string{"api"}},
	}
	client := newClient(t, ClientConfig{Token: token, Concurrency: 2}, nodes)
	res, err := client.Aggregate(t.Context(), "", strata.NodeAggregateRequest{
		Source:              "api",
		IncludeFingerprints: true,
		Spec:                strata.AggregateSpec{GroupBy: []string{"errno"}, IncludeSample: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.ScannedFiles != 2 || res.MatchedFiles != 2 || res.ScannedBytes != 256 {
		t.Fatalf("unexpected stats: %+v", res)
	}
	if res.Aggregate.TotalMatched != 4 || len(res.Aggregate.Buckets) != 1 || res.Aggregate.Buckets[0].Count != 4 || res.Aggregate.Buckets[0].Files != 2 {
		t.Fatalf("unexpected merged aggregate: %+v", res.Aggregate)
	}
	if len(res.Fingerprints) != 2 {
		t.Fatalf("expected 2 fingerprints, got %+v", res.Fingerprints)
	}
}

type splitAggregateAgent struct {
	fakeLocal
	timedOut atomic.Bool
}

func (f *splitAggregateAgent) Aggregate(ctx context.Context, req strata.NodeAggregateRequest) (strata.NodeAggregateResult, error) {
	if f.timedOut.CompareAndSwap(false, true) {
		return strata.NodeAggregateResult{}, context.DeadlineExceeded
	}
	result, err := f.fakeLocal.Aggregate(ctx, req)
	switch req.After {
	case "":
		result.Next = "agent-resume"
	case "agent-resume":
	default:
		return strata.NodeAggregateResult{}, fmt.Errorf("unexpected continuation %q", req.After)
	}
	return result, err
}

func TestClientAggregateResumesOrderedAgentPrefix(t *testing.T) {
	first := &fakeLocal{name: "first"}
	middle := &splitAggregateAgent{fakeLocal: fakeLocal{name: "middle"}}
	last := &fakeLocal{name: "last"}
	client := newClient(t, ClientConfig{Token: token, Concurrency: 3}, staticNodes{
		{MachineID: "m3", AdvertiseURL: agent(t, last), Sources: []string{"api"}},
		{MachineID: "m2", AdvertiseURL: agent(t, middle), Sources: []string{"api"}},
		{MachineID: "m1", AdvertiseURL: agent(t, first), Sources: []string{"api"}},
	})
	req := strata.NodeAggregateRequest{Source: "api", Spec: strata.AggregateSpec{GroupBy: []string{"errno"}}}
	var count int64
	for i, want := range []struct {
		machine string
		after   string
		count   int64
		timeout bool
	}{
		{"m2", "", 2, true},
		{"m2", "agent-resume", 2, false},
		{"m3", "", 2, false},
		{"", "", 2, false},
	} {
		result, err := client.Aggregate(t.Context(), "", req)
		if err != nil {
			t.Fatal(err)
		}
		if result.NextMachine != want.machine || result.Next != want.after || result.Aggregate.TotalMatched != want.count ||
			result.TimedOut != want.timeout || len(result.Warnings) != 0 {
			t.Fatalf("page %d: %+v", i, result)
		}
		req.ResumeMachine, req.After = result.NextMachine, result.Next
		count += result.Aggregate.TotalMatched
	}
	if count != 8 {
		t.Fatalf("count = %d, want 8", count)
	}
}
