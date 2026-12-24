package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeSettings(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestAllCommandsRejectUnknownFields(t *testing.T) {
	loaders := map[string]func(context.Context, string) error{
		"run": func(c context.Context, p string) error {
			_, err := Load(c, p)
			return err
		},
		"migrate": func(c context.Context, p string) error {
			_, err := LoadDatabase(c, p)
			return err
		},
		"query": func(c context.Context, p string) error {
			_, err := LoadQuery(c, p)
			return err
		},
		"push": func(c context.Context, p string) error {
			_, err := LoadArchive(c, p)
			return err
		},
		"restore": func(c context.Context, p string) error {
			_, err := LoadRestore(c, p)
			return err
		},
		"storage": func(c context.Context, p string) error {
			_, err := LoadStorage(c, p)
			return err
		},
		"reconcile": func(c context.Context, p string) error {
			_, err := LoadDatabaseStorage(c, p)
			return err
		},
		"preview": func(c context.Context, p string) error {
			_, err := LoadPreview(c, p)
			return err
		},
	}
	for _, tc := range []struct{ yaml, field string }{
		{
			"sources:\n  - name: files\n    path: /tmp\n    cleanup:\n      archivedAction: retain\n",
			"sources[0].cleanup",
		},
		{
			"sources:\n  - name: files\n    path: /tmp\n    retention:\n      excludedRetention: 1h\n",
			"sources[0].retention.excludedRetention",
		},

		{"policy:\n  push: {}\n", "policy"},
		{"restore:\n  wokers: 2\n", "restore.wokers"},
		{"archive:\n  buffers: {}\n", "archive.buffers"},
		{"archive:\n  compression: {}\n", "archive.compression"},
		{
			"sources:\n  - name: files\n    path: /tmp\n    retention:\n      enabled: false\n",
			"sources[0].retention.enabled",
		},
		{
			"sources:\n  - name: files\n    path: /tmp\n    match:\n      minIdle: 1h\n",
			"sources[0].match.minidle",
		},
		{
			"sources:\n  - name: files\n    path: /tmp\n    eligibility:\n      minAge: 1h\n",
			"sources[0].eligibility",
		},
		{"unknown: null\n", "unknown"},
		{"unknown: {}\n", "unknown"},
	} {
		for name, load := range loaders {
			t.Run(name+"/"+tc.field, func(t *testing.T) {
				path := writeSettings(t, tc.yaml)
				err := load(context.Background(), path)
				if err == nil {
					t.Fatalf("accepted unknown field %s", tc.field)
				}
				message := strings.ToLower(err.Error())
				parent, key := "", strings.ToLower(tc.field)
				if i := strings.LastIndex(key, "."); i >= 0 {
					parent, key = key[:i], key[i+1:]
				}
				if !strings.Contains(message, "invalid keys") || !strings.Contains(message, parent) || !strings.Contains(message, key) {
					t.Fatalf("error=%v want unknown field %s", err, tc.field)
				}
			})
		}
	}
}

func TestCommandScopesValidateOnlyRequiredSections(t *testing.T) {
	path := writeSettings(
		t,
		"mode: archive\ndatabase:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nserver:\n  http:\n    queryTimeout: -1s\nsources:\n  - name: files\n    path: relative-unused-root\nrestore:\n  mode: invalid-unused-mode\n",
	)
	if _, err := LoadQuery(context.Background(), path); err != nil {
		t.Fatalf("query validated unused settings: %v", err)
	}
	if _, err := LoadDatabase(context.Background(), path); err != nil {
		t.Fatalf("migration validated unused settings: %v", err)
	}
	if _, err := LoadRestore(context.Background(), path); err == nil {
		t.Fatal("restore accepted invalid mode")
	}
	restorePath := writeSettings(t, "database:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nrestore:\n  mode: latest\n")
	if _, err := LoadRestore(context.Background(), restorePath); err != nil {
		t.Fatalf("restore required sources: %v", err)
	}
	archivePath := writeSettings(t, "database:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nsources:\n  - name: files\n    path: /tmp\nrestore:\n  mode: invalid-unused-mode\nserver:\n  http:\n    queryTimeout: -1s\n")
	if _, err := LoadArchive(context.Background(), archivePath); err != nil {
		t.Fatalf("push validated unused settings: %v", err)
	}
}

func TestSourceDefaultsAndIndependentRetention(t *testing.T) {
	path := writeSettings(t, "sources:\n  - name: files\n    path: /tmp\n    retention:\n      excludedMaxAge: 24h\n")
	cfg, err := LoadPreview(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	source := cfg.Sources[0]
	if source.Retention.ArchivedAction != "retain" || source.Retention.ExcludedMaxAge == 0 || source.Compression != 0 {
		t.Fatalf("defaults=%+v", source)
	}
}

func TestExpandEnvironmentBeforeStrictValidation(t *testing.T) {
	t.Setenv("STRATA_CONFIG_TEST_COMPRESSION", "3")
	path := writeSettings(t, "sources:\n  - name: files\n    path: /tmp\n    compression: ${STRATA_CONFIG_TEST_COMPRESSION}\n")
	cfg, err := LoadPreview(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sources[0].Compression != 3 {
		t.Fatalf("compression=%+v", cfg.Sources[0].Compression)
	}
}

func TestThawSharesRestoreModeWithoutOutputValidation(t *testing.T) {
	path := writeSettings(t, "database:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nrestore:\n  mode: merge\n  workers: -1\n  output: unused\n")
	cfg, err := LoadThaw(context.Background(), path)
	if err != nil || cfg.Restore.Mode != "merge" {
		t.Fatalf("cfg=%+v err=%v", cfg, err)
	}
}

func TestDisplayCaptureTemplatesSurviveEnvironmentExpansion(t *testing.T) {
	t.Setenv("STRATA_DISPLAY_TEST_ROOT", t.TempDir())
	path := writeSettings(t, "sources:\n  - name: logs\n    path: ${STRATA_DISPLAY_TEST_ROOT}\n    display:\n      match: '^([^/]+)/([^/]+)/'\n      group: '${1}_$2'\n")
	cfg, err := LoadPreview(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sources[0].Display.Group != "${1}_$2" || cfg.Sources[0].Path != os.Getenv("STRATA_DISPLAY_TEST_ROOT") {
		t.Fatalf("unexpected source: %+v", cfg.Sources[0])
	}
}

func TestEnvironmentExpansionUsesOnlyBracedIdentifiers(t *testing.T) {
	t.Setenv("DISPLAY_PREFIX", "team")
	const value = "${DISPLAY_PREFIX}/$DISPLAY_PREFIX/${1}/$${DISPLAY_PREFIX}"
	if got := expandConfigValues(value, "sources.path"); got != "team/$DISPLAY_PREFIX/${1}/${DISPLAY_PREFIX}" {
		t.Fatalf("expanded path = %q", got)
	}
	if got := expandConfigValues(value, "sources.display.group"); got != value {
		t.Fatalf("display template = %q", got)
	}
}

func TestEnvironmentValuesCannotChangeConfigurationStructure(t *testing.T) {
	t.Setenv("STRATA_TEST_PASSWORD", "line one\nline two: 'quoted' # literal")
	path := writeSettings(t, "database:\n  password: ${STRATA_TEST_PASSWORD}\n")
	cfg, err := LoadDatabase(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.Password != os.Getenv("STRATA_TEST_PASSWORD") {
		t.Fatalf("environment value altered: %q", cfg.Database.Password)
	}
}

func TestServerLoadsWithoutSources(t *testing.T) {
	path := writeSettings(t, "database:\n  password: test-only\nquery:\n  redact:\n    enabled: true\n    builtins: [bearer]\n    rules:\n      - name: phone\n        searchable: true\n        pattern: '(1[3-9]\\d)\\d{4}(\\d{4})'\n        replacement: '${1}****$2'\n")
	cfg, err := LoadServer(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	rule := cfg.Query.Redact.Rules[0]
	if rule.Replacement != "${1}****$2" || !rule.Searchable {
		t.Fatalf("redact rule = %+v", rule)
	}
	if cfg.Query.Cache.MaxBytes != 256<<20 || cfg.Cluster.Agent.Address != ":9090" {
		t.Fatalf("defaults not applied: %+v %+v", cfg.Query.Cache, cfg.Cluster)
	}
}

func TestServerRejectsInvalidRedactPattern(t *testing.T) {
	path := writeSettings(t, "database:\n  password: test-only\nquery:\n  redact:\n    rules:\n      - name: bad\n        pattern: '('\n")
	if _, err := LoadServer(context.Background(), path); err == nil {
		t.Fatal("invalid RE2 pattern accepted")
	}
}

func TestAgentLoadsWithoutServerMCP(t *testing.T) {
	t.Setenv("STRATA_AGENT_ROOT", t.TempDir())
	path := writeSettings(t, "mode: archive\ndatabase:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nsources:\n  - name: logs\n    path: ${STRATA_AGENT_ROOT}\n")
	cfg, err := LoadAgent(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sources[0].Path != os.Getenv("STRATA_AGENT_ROOT") {
		t.Fatalf("source path = %q", cfg.Sources[0].Path)
	}
}

func TestSharedConfigSnapshotPreservesRoleSettings(t *testing.T) {
	t.Setenv("STRATA_CLUSTER_TOKEN", strings.Repeat("t", 32))
	path := writeSettings(t, `
mode: hybrid
server:
  http: {address: ":18080"}
database: {password: test-only}
storage:
  s3: {bucket: archives}
cluster:
  enabled: true
  server:
    discovery:
      endpoints: ["dns:///strata-agent:9090"]
query: {readBytesPerSecond: 4MiB}
archive:
  schedule:
    push: {enabled: true, interval: "@every 1h"}
restore: {decompress: false}
sources:
  - name: logs
    path: /tmp
    display: {match: "^(.*)$", group: "${1}"}
`)
	ctx, err := WithSnapshot(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	run, err := Load(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	agent, err := LoadAgent(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	server, err := LoadServer(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := LoadRestore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if run.Mode != agent.Mode || run.Mode != server.Mode ||
		run.Server.HTTP != agent.Server.HTTP || run.Server.HTTP != server.Server.HTTP ||
		run.Query.ReadBytesPerSecond.Int64() != 4<<20 ||
		agent.Query.ReadBytesPerSecond != run.Query.ReadBytesPerSecond ||
		server.Query.ReadBytesPerSecond != run.Query.ReadBytesPerSecond {
		t.Fatal("shared role settings diverged")
	}
	if run.Cluster.Token != strings.Repeat("t", 32) || agent.Cluster.Token != run.Cluster.Token || server.Cluster.Token != run.Cluster.Token {
		t.Fatal("environment override diverged across roles")
	}
	if run.Database.Port != 5432 || server.Storage.S3.Region != "us-east-1" ||
		agent.Archive.Schedule.Push.Interval != "@every 1h" || run.Restore.DecompressEnabled() ||
		restore.Restore.DecompressEnabled() || run.Sources[0].Display.Group != "${1}" ||
		agent.Sources[0].Display != run.Sources[0].Display {
		t.Fatal("defaults, explicit false or capture mapping changed")
	}
}

func TestLoadQueryAllowsHybridWithoutClusterOrLocalSources(t *testing.T) {
	path := writeSettings(t, `
mode: hybrid
database:
  password: secret
storage:
  s3:
    bucket: strata-bucket
cluster:
  enabled: false
`)
	cfg, err := LoadQuery(context.Background(), path)
	if err != nil {
		t.Fatalf("LoadQuery(hybrid, cluster=false, no sources) unexpected error: %v", err)
	}
	if len(cfg.Sources) != 0 {
		t.Fatalf("expected empty sources, got %d", len(cfg.Sources))
	}
}
