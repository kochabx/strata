package config

import (
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func TestModeScopedSettings(t *testing.T) {
	t.Setenv("MODE", "")
	path := writeSettings(t, "database:\n  port: -1\nstorage:\n  s3:\n    storageClass: invalid\nsources:\n  - name: logs\n    path: /tmp\n")
	if mode, err := LoadMode(t.Context(), path); err != nil || mode != strata.ModeOnline {
		t.Fatalf("mode=%q err=%v", mode, err)
	}
	if _, err := Load(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAgent(t.Context(), path); err == nil || !strings.Contains(err.Error(), "cluster.enabled") {
		t.Fatalf("agent err=%v", err)
	}
	invalid := writeSettings(t, "sources:\n  - name: logs\n    path: relative\n")
	if _, err := LoadQuery(t.Context(), invalid); err == nil {
		t.Fatal("invalid source accepted")
	}
	if _, err := LoadQuery(t.Context(), invalid); err == nil {
		t.Fatal("invalid MCP source accepted")
	}
	archive := writeSettings(t, "mode: archive\ndatabase:\n  password: test\nstorage: {s3: {bucket: archives}}\ncluster:\n  enabled: true\n  agent:\n    heartbeatInterval: -1s\n  server:\n    discovery:\n      endpoints: ['bad']\nsources:\n  - name: logs\n    path: relative\n")
	if cfg, err := LoadQuery(t.Context(), archive); err != nil || cfg.Mode != strata.ModeArchive {
		t.Fatalf("archive cfg=%+v err=%v", cfg, err)
	}
	hybrid := writeSettings(t, "mode: hybrid\ndatabase:\n  password: test\nstorage: {s3: {bucket: archives}}\ncluster:\n  enabled: true\n  token: "+strings.Repeat("a", 32)+"\n  tls:\n    ca: ca.pem\nsources:\n  - name: logs\n    path: /tmp\n")
	if _, err := Load(t.Context(), hybrid); err == nil || !strings.Contains(err.Error(), "tls") {
		t.Fatalf("hybrid err=%v", err)
	}
}

func TestArchiveBucketAndScheduleValidation(t *testing.T) {
	for _, mode := range []strata.Mode{strata.ModeArchive, strata.ModeHybrid} {
		t.Run(string(mode), func(t *testing.T) {
			base := "mode: " + string(mode) + "\n" + baseConfig
			if _, err := Load(t.Context(), writeConfig(t, base)); err == nil || !strings.Contains(err.Error(), "bucket") {
				t.Fatalf("missing bucket: %v", err)
			}
			base += "storage: {s3: {bucket: archives}}\n"
			for _, task := range []string{"push", "disk"} {
				for _, interval := range []string{"''", "'every so often'"} {
					body := base + "archive:\n  schedule:\n    " + task + ": {enabled: true, interval: " + interval + "}\n"
					path := writeConfig(t, body)
					if _, err := Load(t.Context(), path); err == nil || !strings.Contains(err.Error(), "interval") {
						t.Fatalf("%s %s: %v", task, interval, err)
					}
					if _, err := LoadArchive(t.Context(), path); err == nil || !strings.Contains(err.Error(), "interval") {
						t.Fatalf("push %s %s: %v", task, interval, err)
					}
				}
			}
		})
	}
	if _, err := Load(t.Context(), writeConfig(t, "mode: online\n"+baseConfig+"archive: {shutdownTimeout: -1s}\n")); err != nil {
		t.Fatalf("online validated archive-only sections: %v", err)
	}
}

func TestOnlineRoleQueryAndDiscoverySettings(t *testing.T) {
	t.Setenv("STRATA_CLUSTER_TOKEN", testToken)
	base := baseConfig + "cluster:\n  enabled: true\n  server:\n    discovery:\n      endpoints: ['dns:///agents.test:9090', '127.0.0.1:9090']\n      ttl: 2s\n"
	path := writeConfig(t, base+"query: {readBytesPerSecond: 5MiB}\n")
	if cfg, err := LoadAgent(t.Context(), path); err != nil || cfg.Query.ReadBytesPerSecond.Int64() != 5<<20 {
		t.Fatalf("agent=%+v err=%v", cfg, err)
	}
	if cfg, err := LoadServer(t.Context(), path); err != nil || len(cfg.Cluster.Server.Discovery.Endpoints) != 2 ||
		cfg.Cluster.Server.Discovery.TTL != 2*time.Second {
		t.Fatalf("server=%+v err=%v", cfg, err)
	}
	for _, bad := range []string{
		strings.Replace(base, "ttl: 2s", "ttl: -2s", 1),
		strings.Replace(base, "dns:///agents.test:9090", "https://agents.test:9090", 1),
		strings.Replace(base, "127.0.0.1:9090", "127.0.0.1:65536", 1),
	} {
		if _, err := LoadServer(t.Context(), writeConfig(t, bad)); err == nil {
			t.Fatalf("invalid discovery configuration accepted: %q", bad)
		}
	}
	if _, err := Load(t.Context(), writeConfig(t, baseConfig+"query: {redact: {enabled: true}}\n")); err == nil || !strings.Contains(err.Error(), "rule") {
		t.Fatalf("empty redaction: %v", err)
	}
}

func TestRestoreDecompressDefaultsAndOverride(t *testing.T) {
	base := baseConfig + "storage: {s3: {bucket: archives}}\n"
	for _, tc := range []struct {
		config string
		want   bool
	}{
		{"", true}, {"restore: {decompress: false}\n", false}, {"restore: {decompress: true}\n", true},
	} {
		cfg, err := LoadRestore(t.Context(), writeConfig(t, base+tc.config))
		if err != nil || cfg.Restore.DecompressEnabled() != tc.want {
			t.Fatalf("%q: cfg=%+v err=%v", tc.config, cfg, err)
		}
	}
}

func TestExampleConfigurations(t *testing.T) {
	t.Setenv("STRATA_EXAMPLE_DIR", t.TempDir())
	t.Setenv("DATABASE_PASSWORD", "example-only")
	t.Setenv("STORAGE_S3_BUCKET", "strata-example")
	t.Setenv("CLUSTER_TOKEN", strings.Repeat("a", 32))
	for _, name := range []string{"online", "hybrid"} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(t.Context(), "../../examples/local/"+name+".yaml")
			if err != nil || string(cfg.Mode) != name {
				t.Fatalf("mode %q: cfg=%v err=%v", name, cfg, err)
			}
		})
	}
	t.Run("archive override", func(t *testing.T) {
		t.Setenv("STRATA_MODE", "archive")
		cfg, err := Load(t.Context(), "../../examples/local/hybrid.yaml")
		if err != nil || cfg.Mode != strata.ModeArchive {
			t.Fatalf("archive config=%v err=%v", cfg, err)
		}
	})
	for _, mode := range []strata.Mode{strata.ModeOnline, strata.ModeHybrid} {
		t.Run(string(mode)+" cluster", func(t *testing.T) {
			t.Setenv("STRATA_CLUSTER_ENABLED", "true")
			t.Setenv("STRATA_SERVER_HTTP_ADDRESS", "127.0.0.1:18081")
			path := "../../examples/local/" + string(mode) + ".yaml"
			agent, err := LoadAgent(t.Context(), path)
			if err != nil || agent.Mode != mode || !agent.Cluster.Enabled || agent.Server.HTTP.Address != "127.0.0.1:18081" {
				t.Fatalf("agent mode %q: cfg=%v err=%v", mode, agent, err)
			}
			server, err := LoadServer(t.Context(), path)
			if err != nil || server.Mode != mode || !server.Cluster.Enabled {
				t.Fatalf("server mode %q: cfg=%v err=%v", mode, server, err)
			}
		})
	}
	cfg, err := Load(t.Context(), "../../config.yaml")
	if err != nil || cfg.Mode != strata.ModeOnline || cfg.Server.HTTP.QueryTimeout != time.Minute {
		t.Fatalf("root config=%v err=%v", cfg, err)
	}
}
