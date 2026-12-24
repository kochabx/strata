package app

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	kitapp "github.com/kochabx/kit/app"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/query"
	"github.com/kochabx/strata/internal/strata"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestSourceMappingSeparatesReclaimPolicies(t *testing.T) {
	sources := archiveSources([]config.Source{
		{
			Name:      "files",
			Path:      "/tmp",
			Retention: config.Retention{ArchivedAction: "retain", ExcludedMaxAge: 1},
		},
	})
	if sources[0].Policy.DeleteSource || sources[0].Policy.ExcludedRetention != 1 {
		t.Fatal("cleanup policies coupled")
	}
}

func TestOnlineReadRuntimeWithoutExternalServices(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "strata.yml")
	config := "sources:\n  - name: logs\n    path: " + dir + "\ndatabase:\n  port: -1\nstorage:\n  s3:\n    storageClass: invalid\n"
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "system.log"), []byte("hello world\n"), 0600); err != nil {
		t.Fatal(err)
	}
	runtime, cleanup, err := NewReadRuntime(t.Context(), path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	page, err := runtime.Reader.Search(t.Context(), SearchRequest{Text: "hello"})
	if err != nil || len(page.Files) == 0 {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	if _, err := runtime.Reader.Files(t.Context(), FilesRequest{Scope: strata.ScopeArchived}); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("archive scope: %v", err)
	}
	if _, _, err := NewPushRuntime(t.Context(), path); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("push: %v", err)
	}
	_, closeApp, err := NewApp(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	closeApp()
	for _, check := range Check(t.Context(), path, RoleRun) {
		if !check.OK || check.Name == "database" || strings.HasPrefix(check.Name, "storage") {
			t.Fatalf("check=%+v", check)
		}
	}
}

func TestArchiveRuntimeSkipsHotReadsAndCluster(t *testing.T) {
	dsn := os.Getenv("STRATA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set STRATA_TEST_POSTGRES_DSN to run app assembly against PostgreSQL")
	}
	db, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "archive.json")
	// The modes use the same strict configuration schema. An unused discovery
	// endpoint should pass loading and never reach the RPC adapters.
	data, err := json.Marshal(map[string]any{
		"mode":     "archive",
		"database": map[string]any{"host": db.Host, "port": db.Port, "user": db.User, "password": db.Password, "name": db.Database},
		"storage":  map[string]any{"s3": map[string]any{"bucket": "test-only", "accessKey": "test", "secretKey": "test", "endpoint": "http://127.0.0.1:58333"}},
		"cluster":  map[string]any{"enabled": true, "server": map[string]any{"discovery": map[string]any{"endpoints": []string{"invalid"}}}},
		"sources":  []map[string]any{{"name": "logs", "path": t.TempDir()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	runtime, cleanup, err := NewReadRuntime(t.Context(), path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	nodes, err := runtime.Reader.ListNodes(t.Context())
	if err != nil || nodes == nil || len(nodes) != 0 {
		t.Fatalf("nodes=%v err=%v", nodes, err)
	}
	if _, err := runtime.Reader.Files(t.Context(), FilesRequest{Scope: strata.ScopeLocal}); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("local scope: %v", err)
	}
	for name, initialize := range map[string]func(context.Context, string) (*kitapp.Application, func(), error){
		"run": initializeApp, "agent": initializeAgent, "server": initializeServer,
	} {
		_, cleanup, err := initialize(t.Context(), path)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		cleanup()
	}
}

func TestArchiveAssemblyReturnsNoRuntimeAfterStorageSetupFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "strata.yaml")
	body := "mode: archive\ndatabase: {password: test-only}\nstorage: {s3: {bucket: test-only}}\nsources:\n  - name: logs\n    path: " + dir + "\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_USE_DUALSTACK_ENDPOINT", "invalid")
	for name, init := range map[string]func(*testing.T){
		"run":       func(t *testing.T) { assertFailedAssembly(t, path, NewApp) },
		"agent":     func(t *testing.T) { assertFailedAssembly(t, path, initializeAgent) },
		"server":    func(t *testing.T) { assertFailedAssembly(t, path, initializeServer) },
		"read":      func(t *testing.T) { assertFailedAssembly(t, path, initializeReadRuntime) },
		"push":      func(t *testing.T) { assertFailedAssembly(t, path, NewPushRuntime) },
		"pull":      func(t *testing.T) { assertFailedAssembly(t, path, NewPullRuntime) },
		"mcp":       func(t *testing.T) { assertFailedAssembly(t, path, initializeQueryRouter) },
		"reconcile": func(t *testing.T) { assertFailedAssembly(t, path, initializeReconcileRuntime) },
		"thaw":      func(t *testing.T) { assertFailedAssembly(t, path, initializeThawRuntime) },
		"verify":    func(t *testing.T) { assertFailedAssembly(t, path, initializeVerifyRuntime) },
	} {
		t.Run(name, init)
	}
}

func assertFailedAssembly[T any](t *testing.T, path string, initialize func(context.Context, string) (*T, func(), error)) {
	t.Helper()
	runtime, cleanup, err := initialize(t.Context(), path)
	if cleanup != nil {
		defer cleanup()
	}
	if runtime != nil || cleanup != nil || err == nil || !strings.Contains(err.Error(), "load AWS configuration") {
		t.Fatalf("expected storage setup failure, got runtime=%p cleanup=%t error=%v", runtime, cleanup != nil, err)
	}
}

func TestOnlineRolesAssembleWithoutArchiveDependencies(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "strata.yaml")
	body := "mode: online\n" +
		"database: {port: -1}\nstorage: {s3: {storageClass: invalid}}\n" +
		"archive: {shutdownTimeout: -1s}\n" +
		"cluster:\n  enabled: true\n  token: " + strings.Repeat("t", 32) + "\n" +
		"  server: {discovery: {endpoints: ['127.0.0.1:1']}}\n" +
		"sources:\n  - name: logs\n    path: " + dir + "\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		initialize func(context.Context, string) (*kitapp.Application, func(), error)
	}{
		{"run", initializeApp},
		{"agent", initializeAgent},
		{"server", initializeServer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			application, cleanup, err := tc.initialize(t.Context(), path)
			if cleanup != nil {
				t.Cleanup(cleanup)
			}
			if err != nil || application == nil || cleanup == nil {
				t.Fatalf("online role did not assemble: %v", err)
			}
		})
	}
}

func TestStdioQueryProtocol(t *testing.T) {
	if path := os.Getenv("STRATA_TEST_STDIO_CONFIG"); path != "" {
		if err := RunMCP(t.Context(), path, nil); err != nil {
			_, _ = os.Stderr.WriteString(err.Error())
			os.Exit(1)
		}
		os.Exit(0)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "strata.yaml")
	if err := os.WriteFile(path, []byte("mode: online\nsources:\n  - name: logs\n    path: "+dir+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestStdioQueryProtocol$")
	command.Env = append(os.Environ(), "STRATA_TEST_STDIO_CONFIG="+path)
	command.Stderr = os.Stderr
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "stdio-test"}, nil)
	session, err := client.Connect(t.Context(), &mcpsdk.CommandTransport{Command: command}, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := session.ListTools(t.Context(), nil)
	if err != nil || len(result.Tools) != 5 {
		t.Errorf("stdio tools=%+v err=%v", result, err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	router, _, cleanup, err := initializeQueryRuntime(t.Context(), path)
	if err != nil || router == nil {
		t.Fatalf("query runtime: %v", err)
	}
	cleanup()
	cleanup()
}

func TestQueryResourcesUnwindInOrder(t *testing.T) {
	failure := errors.New("startup failure")
	for _, scenario := range []struct {
		name                  string
		backendErr, routerErr error
		want                  []string
	}{
		{name: "backend failure", backendErr: failure},
		{name: "router failure", routerErr: failure, want: []string{"backend"}},
		{name: "shutdown", want: []string{"router", "backend"}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var events []string
			router, closeResources, err := openQueryResources(func() (archiveBackend, func(), error) {
				return archiveBackend{}, func() { events = append(events, "backend") }, scenario.backendErr
			}, func(archiveBackend) (*query.Router, func(), error) {
				if scenario.backendErr != nil {
					t.Fatal("router opened after backend failure")
				}
				return &query.Router{}, func() { events = append(events, "router") }, scenario.routerErr
			})
			if scenario.backendErr != nil || scenario.routerErr != nil {
				if !errors.Is(err, failure) || router != nil || closeResources != nil {
					t.Fatalf("unexpected assembly result: %v", err)
				}
			} else {
				if err != nil || router == nil || closeResources == nil {
					t.Fatalf("assembly failed: %v", err)
				}
				closeResources()
				closeResources()
			}
			if !slices.Equal(events, scenario.want) {
				t.Fatalf("close order=%v want=%v", events, scenario.want)
			}
		})
	}
}
