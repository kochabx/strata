package config

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestSnapshotKeepsFileStableAcrossCommandLoaders(t *testing.T) {
	path := writeSettings(t, "log:\n  level: warn\nsources:\n  - name: logs\n    path: /tmp\n    ready:\n      minIdle: 3s\n")
	ctx, err := WithSnapshot(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	log, err := LoadLog(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	preview, err := LoadPreview(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if log.Log.Level != "warn" || preview.Log.Level != "warn" || preview.Sources[0].Ready.MinIdle == nil || *preview.Sources[0].Ready.MinIdle != 3*time.Second {
		t.Fatalf("inconsistent snapshot: log=%+v preview=%+v", log, preview)
	}
	if _, err := LoadDatabase(ctx, path); err == nil {
		t.Fatal("database validation was bypassed")
	}
	if _, err := LoadPreview(context.Background(), path); err == nil {
		t.Fatal("snapshot leaked outside command context")
	}
}
