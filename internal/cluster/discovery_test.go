package cluster

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func TestEndpointDiscovery(t *testing.T) {
	agent := func(id string) *Server {
		t.Helper()
		srv, err := NewServer(ServerConfig{Address: "127.0.0.1:0", Token: token, MachineID: id, Sources: []string{"api"}, Version: "test"}, &fakeNodeReader{name: id + ".log"})
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Stop(context.Background()) })
		return srv
	}
	static, dns := agent("static"), agent("dns")
	_, port, err := net.SplitHostPort(dns.Addr())
	if err != nil {
		t.Fatal(err)
	}
	includeDNS := true
	lookups := 0
	cfg := ClientConfig{Token: token, NodeTimeout: time.Second}
	discovery, err := NewEndpointDiscovery(DiscoveryConfig{
		Client:    cfg,
		Endpoints: []string{static.Addr(), "dns:///agents.test:" + port, "127.0.0.1:1"},
		Resolver: func(_ context.Context, host string) ([]string, error) {
			lookups++
			if host != "agents.test" {
				t.Errorf("unexpected host %q", host)
			}
			if includeDNS {
				return []string{"127.0.0.1"}, nil
			}
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer discovery.Close()
	client, err := NewClient(cfg, discovery)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	nodes, err := client.Nodes(t.Context())
	if err != nil || len(nodes) != 2 || nodes[0].MachineID != "static" || nodes[1].MachineID != "dns" ||
		nodes[1].InstanceID == "" || nodes[1].Version != "test" || !slices.Equal(nodes[1].Sources, []string{"api"}) {
		t.Fatalf("nodes=%+v err=%v", nodes, err)
	}
	listing, err := client.Files(t.Context(), "dns", strata.NodeFilesRequest{Source: "api"})
	files, warnings := listing.Files, listing.Warnings
	if err != nil || len(warnings) != 0 || len(files) != 1 || files[0].Name != "dns.log" || lookups != 1 {
		t.Fatalf("files=%+v warnings=%+v lookups=%d err=%v", files, warnings, lookups, err)
	}
	if len(discovery.conns) != 2 {
		t.Fatalf("connections=%d", len(discovery.conns))
	}
	includeDNS = false
	discovery.expires = time.Time{}
	nodes, err = client.Nodes(t.Context())
	if err != nil || len(nodes) != 1 || nodes[0].MachineID != "static" || len(discovery.conns) != 1 {
		t.Fatalf("nodes=%+v connections=%d err=%v", nodes, len(discovery.conns), err)
	}
	if err := discovery.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Nodes(t.Context()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
}
