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
