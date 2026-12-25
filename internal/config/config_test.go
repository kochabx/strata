package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

func TestLoadUsesExactPathAndDecodesDurations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "custom.yml")
	data := []byte(`database:
  password: secret
sources:
- name: logs
  path: /var/log
  match:
    include:
    - \.log$
    exclude:
    - debug
  retention:
    excludedMaxAge: 168h
  ready:
    minAge: 15s
storage:
  s3:
    lifecycle:
      expirationDays: 90
archive:
  timeout: 2m
restore:
  timeout: 30s
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sources[0].Retention.ExcludedMaxAge != 168*time.Hour || len(cfg.Sources[0].Match.Include) != 1 || cfg.Sources[0].Match.Include[0] != `\.log$` {
		t.Fatalf("upload retention configuration not decoded: %+v", cfg.Archive)
	}
	if cfg.Storage.S3.Lifecycle.ExpirationDays != 90 {
		t.Fatalf("lifecycle not decoded: %+v", cfg.Storage.S3.Lifecycle)
	}
	if cfg.Sources[0].Ready.MinAge == nil || *cfg.Sources[0].Ready.MinAge != 15*time.Second || cfg.Archive.Timeout != 2*time.Minute {
		t.Fatalf("durations were not decoded: %+v", cfg)
	}
	if cfg.Storage.S3.StorageClass != "STANDARD_IA" {
		t.Fatalf("StorageClass = %q, want STANDARD_IA", cfg.Storage.S3.StorageClass)
	}
}

func TestConfigValidationAcceptsValidConfig(t *testing.T) {
	cfg := validConfig()

	if err := validateConfigTags(t, cfg); err != nil {
		t.Fatalf("Validate.Struct() error = %v", err)
	}
}

func TestConfigValidationRejectsInvalidConfig(t *testing.T) {
	cfg := validConfig()
	cfg.Archive.Timeout = -time.Second

	if err := validateConfigTags(t, cfg); err == nil {
		t.Fatal("Validate.Struct accepted negative push timeout")
	}
}

func validConfig() *Config {
	return &Config{
		Mode: strata.ModeHybrid,
		Server: Server{
			HTTP: HTTP{
				Address: ":8080",
			},
			OpenAPI: OpenAPI{
				Enabled: true,
			},
		},
		Database: Database{
			Host:     "localhost",
			Port:     5432,
			User:     "admin",
			Name:     "strata",
			Password: "password",
			SSLMode:  "disable",
			TimeZone: "Asia/Shanghai",
		},
		Storage: Storage{
			S3: S3{
				Region:       "us-east-1",
				Bucket:       "strata",
				StorageClass: "STANDARD_IA",
			},
		},
		Sources: []Source{{Name: "files", Path: "/tmp"}},
		Archive: Archive{
			Schedule: Schedule{
				Push: TaskSchedule{Enabled: true, Interval: "@every 1h"},
				Disk: DiskSchedule{
					TaskSchedule: TaskSchedule{Interval: "@every 10m"},
					Threshold:    80,
				},
			},

			Timeout: time.Hour,
			Workers: ArchiveWorkers{Process: 2, Upload: 1},
		},
		Restore: Restore{Mode: "latest", Workers: 1, Timeout: time.Hour, Output: ".strata"},
		Log: Log{
			Level: "info",
		},
	}
}

func TestConfigValidationRejectsInvalidDatabasePoolSettings(t *testing.T) {
	cfg := validConfig()
	cfg.Database.MaxConns = -1

	if err := validateConfigTags(t, cfg); err == nil {
		t.Fatal("Validate.Struct accepted negative database maxConns")
	}

	cfg = validConfig()
	cfg.Database.MaxConns = 4
	cfg.Database.MinConns = 5
	if err := cfg.Validate(t.Context()); err == nil {
		t.Fatal("Validate accepted minConns > maxConns")
	}

	cfg = validConfig()
	cfg.Cluster.Enabled = true
	cfg.Cluster.Token = "0123456789abcdef0123456789abcdef"
	cfg.Cluster.Agent.HeartbeatInterval = 0
	cfg.Cluster.Agent.LeaseTTL = 0
	if err := cfg.Validate(t.Context()); err == nil {
		t.Fatal("Validate accepted zero heartbeatInterval and leaseTTL")
	}
}

func TestConfigValidationValidatesRestoreInRunScope(t *testing.T) {
	cfg := validConfig()
	cfg.Restore.Mode = "invalid"
	if err := cfg.Validate(t.Context()); err == nil {
		t.Fatal("Validate accepted invalid restore.mode in ScopeRun")
	}
}

func TestConfigValidationRejectsPartialS3Credentials(t *testing.T) {
	cfg := validConfig()
	cfg.Storage.S3.AccessKey = "access"
	if err := validateConfigTags(t, cfg); err == nil {
		t.Fatal("Validate accepted an access key without a secret key")
	}
}

func TestConfigValidationAcceptsOneZoneIAStorageClass(t *testing.T) {
	cfg := validConfig()
	cfg.Storage.S3.StorageClass = "ONEZONE_IA"

	if err := validateConfigTags(t, cfg); err != nil {
		t.Fatalf("Validate.Struct() error = %v", err)
	}
}

func TestConfigValidationAcceptsStandardIAStorageClass(t *testing.T) {
	cfg := validConfig()
	cfg.Storage.S3.StorageClass = "STANDARD_IA"

	if err := validateConfigTags(t, cfg); err != nil {
		t.Fatalf("Validate.Struct() error = %v", err)
	}
}

func TestConfigValidationRejectsInvalidS3StorageClass(t *testing.T) {
	cfg := validConfig()
	cfg.Storage.S3.StorageClass = "ONE_ZONE_IA"

	if err := validateConfigTags(t, cfg); err == nil {
		t.Fatal("Validate.Struct accepted an invalid S3 storage class")
	}
}

func TestConfigValidationRejectsInvalidIgnorePattern(t *testing.T) {
	cfg := validConfig()
	cfg.Sources[0].Match.Exclude = []string{"["}
	if err := cfg.Validate(context.Background()); err == nil {
		t.Fatal("Validate accepted an invalid ignore pattern")
	}
}

func TestLifecycleExpirationDaysValidation(t *testing.T) {
	for _, days := range []int32{-1, 0, 90} {
		cfg := validConfig()
		cfg.Storage.S3.Lifecycle.ExpirationDays = days
		err := validateConfigTags(t, cfg)
		if (err != nil) != (days < 0) {
			t.Fatalf("days=%d: %v", days, err)
		}
	}
}

func TestLoadStorageDoesNotRequireDatabaseOrScanner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "storage.yaml")
	if err := os.WriteFile(path, []byte("storage:\n  s3:\n    bucket: archives\n    lifecycle:\n      expirationDays: 90\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadStorage(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Storage.S3.Bucket != "archives" || cfg.Storage.S3.Lifecycle.ExpirationDays != 90 {
		t.Fatalf("config=%+v", cfg)
	}
}

func TestLoadDatabaseStorageRequiresDatabaseButNotScanner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reconcile.yaml")
	if err := os.WriteFile(path, []byte("database:\n  password: test-only\nstorage:\n  s3:\n    bucket: archives\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadDatabaseStorage(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.Password != "test-only" {
		t.Fatal("database configuration lost")
	}
	if err := os.WriteFile(path, []byte("storage:\n  s3:\n    bucket: archives\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDatabaseStorage(context.Background(), path); err == nil {
		t.Fatal("missing database password accepted")
	}
}

func TestUploadSelectionValidation(t *testing.T) {
	for _, kind := range []string{"include", "exclude", "retention"} {
		cfg := validConfig()
		switch kind {
		case "include":
			cfg.Sources[0].Match.Include = []string{"["}
		case "exclude":
			cfg.Sources[0].Match.Exclude = []string{"["}
		case "retention":
			cfg.Sources[0].Retention.ExcludedMaxAge = -time.Second
		}
		if kind == "retention" {
			if err := validateConfigTags(t, cfg); err == nil {
				t.Fatal("negative retention accepted")
			}
		} else if err := cfg.Validate(context.Background()); err == nil {
			t.Fatalf("invalid %s accepted", kind)
		}
	}
}

func TestGroupedConfigurationPreservesExplicitFalseAndZero(t *testing.T) {
	path := filepath.Join(t.TempDir(), "grouped.yaml")
	data := `database:
  password: test-only
sources:
- name: files
  path: /tmp
  ready:
    minAge: 0
    minIdle: 0
  compression: 3
archive:
  workers:
    process: 3
    upload: 4
  timeout: 0
restore:
  workers: 2
`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	push := cfg.Archive
	if cfg.Sources[0].Compression != 3 || cfg.Sources[0].Retention.ArchivedAction == "delete" || push.Timeout != 0 || cfg.Sources[0].Ready.MinIdle == nil || *cfg.Sources[0].Ready.MinIdle != 0 {
		t.Fatalf("explicit false/zero lost: %+v", cfg)
	}
	if push.Workers.Process != 3 || push.Workers.Upload != 4 || cfg.Restore.Workers != 2 {
		t.Fatalf("grouped settings not decoded: %+v", cfg)
	}
}

func TestZstdConfigurationDefaultsAndValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "defaults.yaml")
	if err := os.WriteFile(path, []byte("database:\n  password: test-only\nsources:\n  - name: files\n    path: /tmp\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	source := cfg.Sources[0]
	if source.Compression != 0 || source.Retention.ArchivedAction == "delete" {
		t.Fatal("unsafe source defaults")
	}
	for _, level := range []int{-1, 0, 1, 3, 9, 22, 23} {
		cfg := validConfig()
		cfg.Sources[0].Compression = CompressionLevel(level)
		err := cfg.Validate(context.Background())
		if (err != nil) != (level < 0 || level > 22) {
			t.Fatalf("level %d: %v", level, err)
		}
	}
}

func TestGroupedEnvironmentOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "environment.yaml")
	if err := os.WriteFile(path, []byte("database:\n  password: test-only\nsources:\n  - name: files\n    path: /tmp\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STRATA_ARCHIVE_TIMEOUT", "2m")
	cfg, err := Load(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Archive.Timeout != 2*time.Minute {
		t.Fatal("new environment overrides lost")
	}
}

func TestCredentialPairValidationForAllConfigScopes(t *testing.T) {
	for _, tc := range []struct {
		name, credentials string
		valid             bool
	}{
		{"default chain", "", true},
		{"static pair", "    accessKey: test-access\n    secretKey: test-secret\n", true},
		{"access only", "    accessKey: test-access\n", false},
		{"secret only", "    secretKey: test-secret\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "credentials.yaml")
			data := "mode: hybrid\ndatabase:\n  password: test-only\nsources:\n  - name: files\n    path: /tmp\nstorage:\n  s3:\n    bucket: test-only\n" + tc.credentials
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			for name, load := range map[string]func() error{
				"source": func() error {
					_, err := Load(context.Background(), path)
					return err
				},
				"storage": func() error {
					_, err := LoadStorage(context.Background(), path)
					return err
				},
				"reconcile": func() error {
					_, err := LoadDatabaseStorage(context.Background(), path)
					return err
				},
			} {
				if err := load(); (err == nil) != tc.valid {
					t.Fatalf("%s: valid=%v error=%v", name, tc.valid, err)
				}
			}
		})
	}
}

func TestStorageEnvironmentOnlyCredentials(t *testing.T) {
	path := filepath.Join(t.TempDir(), "storage.yaml")
	if err := os.WriteFile(path, []byte("storage:\n  s3:\n    bucket: archives\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STRATA_STORAGE_S3_ACCESSKEY", "test-access")
	t.Setenv("STRATA_STORAGE_S3_SECRETKEY", "test-secret")
	cfg, err := LoadStorage(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Storage.S3.AccessKey != "test-access" || cfg.Storage.S3.SecretKey != "test-secret" {
		t.Fatal("environment-only credentials lost")
	}
}

func TestPushScheduleExplicitConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name, yaml string
		enabled    bool
		interval   string
	}{
		{name: "omitted"},
		{
			name:     "partial push configuration",
			yaml:     "archive:\n  schedule:\n    push:\n      interval: '@every 5m'\n",
			interval: "@every 5m",
		},
		{
			name: "disabled without interval",
			yaml: "archive:\n  schedule:\n    push:\n      enabled: false\n",
		},
		{
			name:     "disabled",
			yaml:     "archive:\n  schedule:\n    push:\n      enabled: false\n      interval: '@every 30m'\n",
			interval: "@every 30m",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "schedule.yaml")
			data := "mode: hybrid\ndatabase:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nsources:\n  - name: files\n    path: /tmp\n" + tc.yaml
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(context.Background(), path)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Archive.Schedule.Push.Enabled != tc.enabled || cfg.Archive.Schedule.Push.Interval != tc.interval {
				t.Fatalf("schedule=%+v", cfg.Archive.Schedule.Push)
			}
		})
	}
}

func TestConfigValidationAcceptsColdStorageClasses(t *testing.T) {
	for _, class := range []string{"STANDARD", "GLACIER_IR", "GLACIER", "DEEP_ARCHIVE", "INTELLIGENT_TIERING"} {
		t.Run(class, func(t *testing.T) {
			cfg := validConfig()
			cfg.Storage.S3.StorageClass = class
			if err := validateConfigTags(t, cfg); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestQueryTimeoutAndDurableRestoreConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := "database:\n  password: test\nsources:\n  - name: files\n    path: /tmp\nrestore:\n  durable: true\nserver:\n  http:\n    queryTimeout: 25ms\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Restore.Durable || cfg.Server.HTTP.QueryTimeout != 25*time.Millisecond {
		t.Fatalf("unexpected settings: %+v %+v", cfg.Restore, cfg.Server.HTTP)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(body, "25ms", "-1s", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(context.Background(), path); err == nil {
		t.Fatal("negative query timeout accepted")
	}
}

func TestDiskScheduleConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want DiskSchedule
	}{
		{
			name: "defaults",
			want: DiskSchedule{
				TaskSchedule: TaskSchedule{},
				Threshold:    80,
			},
		},
		{
			name: "nested settings",
			yaml: `archive:
  schedule:
    disk:
      enabled: true
      interval: '@every 1s'
      threshold: 90
`,
			want: DiskSchedule{
				TaskSchedule: TaskSchedule{Enabled: true, Interval: "@every 1s"},
				Threshold:    90,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "disk.yaml")
			data := "mode: hybrid\ndatabase:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nsources:\n  - name: files\n    path: /tmp\n" + tc.yaml
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(context.Background(), path)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Archive.Schedule.Disk != tc.want {
				t.Fatalf("disk = %+v, want %+v", cfg.Archive.Schedule.Disk, tc.want)
			}
		})
	}
}

func TestScheduleEnvironmentOverridesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "mode: hybrid\ndatabase:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nsources:\n  - name: files\n    path: /tmp\narchive:\n  schedule:\n    push:\n      enabled: true\n      interval: '@every 5m'\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STRATA_ARCHIVE_SCHEDULE_PUSH_ENABLED", "false")
	t.Setenv("STRATA_ARCHIVE_SCHEDULE_PUSH_INTERVAL", "@every 2h")
	t.Setenv("STRATA_ARCHIVE_SCHEDULE_DISK_ENABLED", "true")
	t.Setenv("STRATA_ARCHIVE_SCHEDULE_DISK_INTERVAL", "@every 3m")
	cfg, err := Load(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Archive.Schedule.Push.Enabled || cfg.Archive.Schedule.Push.Interval != "@every 2h" || !cfg.Archive.Schedule.Disk.Enabled || cfg.Archive.Schedule.Disk.Interval != "@every 3m" {
		t.Fatalf("schedule=%+v", cfg.Archive.Schedule)
	}
}

func TestReliabilityConfigurationLoadsAndValidates(t *testing.T) {
	base := "mode: hybrid\ndatabase:\n  password: test-only\nstorage: {s3: {bucket: archives}}\nsources:\n  - name: files\n    path: /tmp\n"
	body := base + `archive:
  shutdownTimeout: 20s
  schedule:
    disk:
      threshold: 85
`
	path := filepath.Join(t.TempDir(), "reliability.yaml")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Archive.ShutdownTimeout != 20*time.Second {
		t.Fatalf("archive=%+v", cfg.Archive)
	}

	for _, invalid := range []string{
		strings.Replace(body, "shutdownTimeout: 20s", "shutdownTimeout: -1s", 1),
	} {
		if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(t.Context(), path); err == nil {
			t.Fatal("invalid reliability configuration accepted")
		}
	}
}

func validateConfigTags(t *testing.T, cfg any) error {
	t.Helper()
	validator, err := configValidator()
	if err != nil {
		t.Fatal(err)
	}
	if err := validator.Struct(t.Context(), cfg); err != nil {
		return err
	}
	if c, ok := cfg.(*Config); ok {
		return c.Validate(t.Context())
	}
	return nil
}

func TestRemovedMCPSettingsRejected(t *testing.T) {
	path := writeConfig(t, baseConfig+"server:\n  mcp:\n    enabled: true\n")
	if _, err := Load(t.Context(), path); err == nil || !strings.Contains(err.Error(), "mcp") {
		t.Fatalf("removed MCP config: %v", err)
	}
}

func TestSourceTimeConfiguration(t *testing.T) {
	path := writeConfig(t, "mode: online\nsources:\n  - name: gateway\n    path: /tmp\n    time:\n      field: REQUEST_DATE\n      layout: '2006-01-02 15:04:05'\n")
	cfg, err := Load(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.Sources[0].Domain().Time
	if got.Field != "REQUEST_DATE" || got.Layout != "2006-01-02 15:04:05" {
		t.Fatalf("unexpected source time config: %+v", got)
	}

	invalidPath := writeConfig(t, "mode: online\nsources:\n  - name: gateway\n    path: /tmp\n    time:\n      layout: '2006-01-02 15:04:05'\n")
	if _, err := Load(t.Context(), invalidPath); err == nil {
		t.Fatal("expected error when time.layout is set without time.field")
	}
}
