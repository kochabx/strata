package cluster

import (
	"fmt"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func BenchmarkMultiNodeFiles(b *testing.B) {
	for _, count := range []int{8, 32} {
		b.Run(fmt.Sprintf("nodes=%d", count), func(b *testing.B) {
			nodes := make(staticNodes, 0, count)
			for i := range count {
				id := fmt.Sprintf("node-%02d", i)
				nodes = append(nodes, strata.NodeLease{MachineID: id, InstanceID: id, AdvertiseURL: agent(b, &fakeLocal{name: "app.log"}), Sources: []string{"api"}})
			}
			client, err := NewClient(ClientConfig{Token: token, Concurrency: 8}, nodes)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = client.Close() })
			req := strata.LocalFilesRequest{Source: "api", Limit: 32}
			call := func() {
				listing, err := client.Files(b.Context(), "", req)
				files, warnings := listing.Files, listing.Warnings
				if err != nil || len(warnings) != 0 || len(files) != count {
					b.Fatalf("files=%d warnings=%v err=%v", len(files), warnings, err)
				}
			}
			call()
			b.ReportAllocs()
			for b.Loop() {
				call()
			}
		})
	}
}
