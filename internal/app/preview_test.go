package app

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/strata"
)

func TestPreviewPushNeedsNoRemoteSettings(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "picture.jpg")
	if err := os.WriteFile(p, []byte{0, 1, 2, 3}, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(t.TempDir(), "preview.yaml")
	if err := os.WriteFile(
		cfg,
		fmt.Appendf(nil, "sources:\n  - name: pictures\n    path: %q\n    display:\n      group: Photos\n    retention:\n      archivedAction: delete\n", root),
		0600,
	); err != nil {
		t.Fatal(err)
	}
	var plans []strata.PreviewEntry
	err := PreviewPush(context.Background(), cfg, &ingest.Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "pictures"}, func(p strata.PreviewEntry) error {
		plans = append(plans, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) != 1 || plans[0].DisplayGroup != "Photos" || plans[0].Compressed != false {
		t.Fatalf("plans=%+v", plans)
	}
	data, err := json.Marshal(plans[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "cleanup") || !strings.Contains(string(data), `"reclaim":"delete-after-commit-if-unchanged"`) {
		t.Fatalf("preview naming: %s", data)
	}
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("dry-run deleted source: %v", err)
	}
}
