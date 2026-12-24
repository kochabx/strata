package config

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestViperDiscoversConfigurationInWorkingDirectory(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"config.yaml", "database:\n  password: yaml-value\n"},
		{"config.json", `{"database":{"password":"json-value"}}`},
		{"config.toml", "[database]\npassword = 'toml-value'\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			if err := os.WriteFile(tc.name, []byte(tc.body), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadDatabase(context.Background(), "")
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Database.Password == "" || cfg.Database.Port != 5432 {
				t.Fatalf("database=%+v", cfg.Database)
			}
		})
	}
}

func TestExplicitConfigurationDoesNotFallBackToDiscoveredFile(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.WriteFile("config.yaml", []byte("database:\n  password: discovered\n"), 0600); err != nil {
		t.Fatal(err)
	}
	explicit := filepath.Join(dir, "selected.json")
	if err := os.WriteFile(explicit, []byte(`{"database":{"password":"selected"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadDatabase(context.Background(), explicit)
	if err != nil || cfg.Database.Password != "selected" {
		t.Fatalf("selected config=%+v err=%v", cfg, err)
	}
	if _, err := LoadDatabase(context.Background(), filepath.Join(dir, "missing.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("explicit file error=%v", err)
	}
}

func TestMCPConfigDefaultsAndValidation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("sources:\n  - name: api\n    path: "+dir+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadQuery(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Query.MCP.MaxResultBytes.Int64(); got != 128<<10 {
		t.Fatalf("default query.mcp.maxResultBytes=%d, want %d", got, 128<<10)
	}

	tooSmall := filepath.Join(dir, "small.yaml")
	if err := os.WriteFile(tooSmall, []byte("sources:\n  - name: api\n    path: "+dir+"\nquery:\n  mcp:\n    maxResultBytes: 1KiB\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadQuery(context.Background(), tooSmall); err == nil {
		t.Fatal("expected error for query.mcp.maxResultBytes < 4KiB")
	}

	okConcurrency := filepath.Join(dir, "conc32.yaml")
	if err := os.WriteFile(okConcurrency, []byte("sources:\n  - name: api\n    path: "+dir+"\nquery:\n  searchConcurrency: 32\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadQuery(context.Background(), okConcurrency); err != nil {
		t.Fatalf("searchConcurrency=32 should be accepted: %v", err)
	}

	tooHigh := filepath.Join(dir, "conc33.yaml")
	if err := os.WriteFile(tooHigh, []byte("sources:\n  - name: api\n    path: "+dir+"\nquery:\n  searchConcurrency: 33\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadQuery(context.Background(), tooHigh); err == nil {
		t.Fatal("expected error for query.searchConcurrency > 32")
	}
}
