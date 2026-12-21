package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testToken = "test-only-0123456789abcdef0123456789abcdef"

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

const baseConfig = "database:\n  password: test-only\nsources:\n  - name: files\n    path: /tmp\n"

func TestTokenScopes(t *testing.T) {
	cases := []struct {
		name, server, want string
	}{
		{"mcp-scoped token enables MCP", "  auth:\n    tokens:\n      - {name: ai, value: " + testToken + ", scopes: [mcp]}\n", ""},
		{"api-only token", "  auth:\n    tokens:\n      - {name: ops, value: " + testToken + ", scopes: [api]}\n", ""},
		{"auth needs an api token", "  auth:\n    enabled: true\n    tokens:\n      - {name: ai, value: " + testToken + ", scopes: [mcp]}\n", "scope api"},
		{"unknown scope", "  auth:\n    tokens:\n      - {name: x, value: " + testToken + ", scopes: [admin]}\n", "must be one of"},
		{"mcp.tokens was removed", "  mcp:\n    tokens: []\n", "mcp"},
		{"shortcut was removed", "  mcp:\n    token: " + testToken + "\n", "invalid keys"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(t.Context(), writeConfig(t, "server:\n"+tc.server+baseConfig))
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("err=%v, want %q", err, tc.want)
			}
		})
	}
	scoped := Token{Scopes: []string{ScopeMCP}}
	if scoped.Allows(ScopeAPI) || !scoped.Allows(ScopeMCP) || !(Token{}).Allows(ScopeAPI) {
		t.Fatal("Allows")
	}
}

func TestClusterLeaseValidation(t *testing.T) {
	cluster := "cluster:\n  enabled: true\n  token: " + testToken + "\n"
	cases := []struct {
		name, extra, want string
	}{
		{"defaults", "", ""},
		{"removed tls field", "  tls: {ca: /ca.pem}\n", "tls"},
		{"lease too short", "  agent:\n    heartbeatInterval: 10s\n    leaseTTL: 15s\n", "at least twice"},
		{"lease against default heartbeat", "  agent:\n    leaseTTL: 19s\n", "at least twice"},
		{"lease exactly twice", "  agent:\n    heartbeatInterval: 5s\n    leaseTTL: 10s\n", ""},
		{"old flat field", "  tlsCert: /c.pem\n", "tlscert"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadAgent(t.Context(), writeConfig(t, baseConfig+cluster+tc.extra))
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("err=%v, want %q", err, tc.want)
			}
		})
	}

}

func TestReadCommandsValidateCluster(t *testing.T) {
	path := writeConfig(t, baseConfig+"cluster:\n  enabled: true\n")
	if _, err := LoadQuery(t.Context(), path); err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("query: %v", err)
	}
	if _, err := LoadQuery(t.Context(), path); err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("mcp: %v", err)
	}
}

func TestByteSize(t *testing.T) {
	for in, want := range map[string]ByteSize{
		"0": 0, "1048576": 1 << 20, "256MiB": 256 << 20, "256mib": 256 << 20, "1GiB": 1 << 30,
		"2Mi": 2 << 20, "512KB": 512000, "1 GB": 1e9, "64K": 64 << 10, "1_000": 1000, "7B": 7,
	} {
		got, err := ParseByteSize(in)
		if err != nil || got != want {
			t.Errorf("%q = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "MiB", "-1", "1.5GiB", "1PB", "9999999999TiB"} {
		if _, err := ParseByteSize(in); err == nil {
			t.Errorf("%q must fail", in)
		}
	}
	if s := ByteSize(256 << 20).String(); s != "256MiB" {
		t.Fatal(s)
	}

	path := writeConfig(t, baseConfig+"query:\n  scanChunkBytes: 64MiB\n  cache:\n    maxBytes: 1073741824\narchive:\n  limits:\n    readBytesPerSecond: 10MB\n")
	t.Setenv("STRATA_RESTORE_MINFREEBYTES", "2GiB")
	cfg, err := Load(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Query.ScanChunkBytes != 64<<20 || cfg.Query.Cache.MaxBytes != 1<<30 || cfg.Archive.Limits.ReadBytesPerSecond != 10e6 {
		t.Fatalf("decoded %+v %+v", cfg.Query, cfg.Archive.Limits)
	}
	if cfg.Restore.MinFreeBytes != 2<<30 {
		t.Fatalf("environment size %d", cfg.Restore.MinFreeBytes)
	}
	if _, err := Load(t.Context(), writeConfig(t, baseConfig+"query:\n  scanChunkBytes: lots\n")); err == nil {
		t.Fatal("invalid size must fail")
	}
}

func TestRedactKeepFields(t *testing.T) {
	const head = "database:\n  password: test-only\nquery:\n  redact:\n    enabled: true\n    rules:\n      - name: phone\n        pattern: '1[3-9]\\d{9}'\n"
	cfg, err := LoadServer(t.Context(), writeSettings(t, head+"        searchable: true\n        keepPrefix: 3\n        keepSuffix: 4\n"))
	if err != nil {
		t.Fatal(err)
	}
	if rule := cfg.Query.Redact.Rules[0]; rule.KeepPrefix != 3 || rule.KeepSuffix != 4 || rule.Replacement != "" || !rule.Searchable {
		t.Fatalf("rule=%+v", rule)
	}
	for body, want := range map[string]string{
		"        keepPrefix: 3\n        replacement: x\n": "cannot be combined",
		"        keepSuffix: -1\n":                        "keepSuffix",
	} {
		if _, err := LoadServer(t.Context(), writeSettings(t, head+body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%q: err=%v, want %q", body, err, want)
		}
	}
}
