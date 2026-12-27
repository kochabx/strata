package ingest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

func writeSourceFile(t *testing.T, root, name string, body []byte) string {
	t.Helper()
	p := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, body, 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSourcePreviewPreservesFullPathAndNeverDeletes(t *testing.T) {
	root := t.TempDir()
	upload := writeSourceFile(t, root, "myapp/pod/server.log", []byte("logs"))
	excluded := writeSourceFile(t, root, "myapp/pod/debug.tmp", []byte("tmp"))
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(excluded, old, old); err != nil {
		t.Fatal(err)
	}
	source := strata.SourceConfig{
		Name:         "logs",
		Path:         root,
		DisplayMatch: "^([^/]+)/",
		DisplayGroup: "$1",
		Policy: strata.SourcePolicy{
			Compressed:        true,
			Include:           []string{`\.log$`},
			DeleteSource:      true,
			ExcludedRetention: 24 * time.Hour,
		},
	}
	cfg := Config{Sources: []strata.SourceConfig{source}}
	locker := fs.NewFileLocker()
	var plans []strata.PreviewEntry
	emit := func(plan strata.PreviewEntry) error {
		plans = append(plans, plan)
		return nil
	}
	if err := Preview(
		context.Background(),
		cfg,
		fs.NewScanner(fs.ScannerConfig{}, locker),
		fs.NewProcessor(locker),
		&Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "logs"},
		emit,
	); err != nil {
		t.Fatal(err)
	}
	if len(plans) != 2 {
		t.Fatalf("plans=%+v", plans)
	}
	for _, plan := range plans {
		if plan.Source != "logs" || plan.DisplayGroup != "myapp" || !strings.HasPrefix(plan.Path, "myapp/pod/") {
			t.Fatalf("mapping=%+v", plan)
		}
		if strings.HasSuffix(plan.Path, ".log") {
			if plan.Decision != "upload-candidate" || !strings.HasPrefix(plan.ObjectKey, "logs/myapp/pod/") || !strings.HasSuffix(plan.ObjectKey, ".server.log.zst") {
				t.Fatalf("upload=%+v", plan)
			}
		} else if plan.Decision != "delete-candidate" {
			t.Fatalf("excluded=%+v", plan)
		}
	}
	for _, p := range []string{upload, excluded} {
		if _, err := os.Stat(p); err != nil {
			t.Fatal(err)
		}
		if locker.IsLocked(p) {
			t.Fatal("preview leaked source lock")
		}
	}
	// Explicit single-file preview uses the same root, full path, and grouping.
	plans = nil
	if err := Preview(
		context.Background(),
		cfg,
		fs.NewScanner(fs.ScannerConfig{}, locker),
		fs.NewProcessor(locker),
		&Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{upload, upload}},
		emit,
	); err != nil {
		t.Fatal(err)
	}
	if len(plans) != 1 || plans[0].Path != "myapp/pod/server.log" {
		t.Fatalf("explicit plans=%+v", plans)
	}
}

func TestSourcePreviewCancelOnOutputError(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"a", "b", "c", "d"} {
		writeSourceFile(t, root, name, nil)
	}
	locker := fs.NewFileLocker()
	cause := errors.New("output closed")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := Preview(ctx, Config{
		Sources: []strata.SourceConfig{{Name: "files", Path: root, Policy: strata.SourcePolicy{Compressed: false}}},
	}, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "files"}, func(strata.PreviewEntry) error { return cause })
	if !errors.Is(err, cause) {
		t.Fatalf("error=%v", err)
	}
	for _, name := range []string{"a", "b", "c", "d"} {
		if locker.IsLocked(filepath.Join(root, name)) {
			t.Fatal("preview error leaked lock")
		}
	}
}

func TestSourceValidation(t *testing.T) {
	root := t.TempDir()
	valid := strata.SourceConfig{
		Name:   "files",
		Path:   root,
		Policy: strata.SourcePolicy{Compressed: false},
	}
	for _, tc := range []struct {
		name   string
		change func(*strata.SourceConfig)
		extra  bool
	}{
		{"duplicate", func(s *strata.SourceConfig) {}, true},
		{
			"overlap",
			func(s *strata.SourceConfig) {
				s.Name = "other"
				s.Path = filepath.Join(root, "nested")
			},
			true,
		},
		{"relative root", func(s *strata.SourceConfig) { s.Path = "relative" }, false},
		{
			"match without template",
			func(s *strata.SourceConfig) {
				s.DisplayGroup = "group"
				s.DisplayMatch = "^([^/]+)/"
				s.DisplayGroup = ""
			},
			false,
		},
		{"invalid display", func(s *strata.SourceConfig) {
			s.DisplayMatch = "["
			s.DisplayGroup = "$1"
		}, false},
		{"invalid pattern", func(s *strata.SourceConfig) { s.Policy.Include = []string{"["} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.change(&s)
			sources := []strata.SourceConfig{s}
			if tc.extra {
				sources = append([]strata.SourceConfig{valid}, sources...)
			}
			if err := strata.ValidateSources(sources); err == nil {
				t.Fatal("invalid source accepted")
			}
		})
	}
}

func TestSourcePolicyControlsActualArchive(t *testing.T) {
	for _, compression := range []bool{false, true} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			repo := &protocolRepository{}
			store := &protocolStore{objects: map[string][]byte{}}
			root := t.TempDir()
			p := writeSourceFile(t, root, "team/sub/file.bin", []byte("arbitrary binary data"))
			locker := fs.NewFileLocker()
			source := strata.SourceConfig{
				Name:         "files",
				Path:         root,
				DisplayGroup: "Documents",
				Policy:       strata.SourcePolicy{Compressed: compression},
			}
			service, err := NewService(
				Config{Sources: []strata.SourceConfig{source}},
				repo,
				store,
				fs.NewScanner(fs.ScannerConfig{}, locker),
				fs.NewProcessor(locker),
				NewPusher(store, nil, nil),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			summary, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "files"})
			if err != nil {
				t.Fatal(err)
			}
			if summary.Stats.Pushed != 1 || repo.entry.SourceName != "files" || repo.entry.Name != "team/sub/file.bin" || repo.entry.DisplayGroup != "Documents" || repo.entry.Object.Compressed != compression {
				t.Fatalf("entry=%+v stats=%+v", repo.entry, summary.Stats)
			}
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("source default deletion was overridden: %v", err)
			}
		})
	}
}

func TestMultipleSourcesKeepIndependentNamespacesAndDefaults(t *testing.T) {
	roots := []string{t.TempDir(), t.TempDir()}
	for _, root := range roots {
		writeSourceFile(t, root, "team/file.bin", nil)
	}
	locker := fs.NewFileLocker()
	cfg := Config{
		Sources: []strata.SourceConfig{
			{
				Name:         "one",
				Path:         roots[0],
				DisplayMatch: "^([^/]+)/",
				DisplayGroup: "$1",
				Policy:       strata.SourcePolicy{Compressed: true},
			},
			{Name: "two", Path: roots[1], Policy: strata.SourcePolicy{Compressed: false}},
		},
	}
	var entries []strata.PreviewEntry
	err := Preview(context.Background(), cfg, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy()}, func(p strata.PreviewEntry) error {
		entries = append(entries, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Source != "one" || entries[1].Source != "two" || entries[0].DisplayGroup != "team" || entries[1].DisplayGroup != "team" || entries[0].Compressed != true || entries[1].Compressed != false {
		t.Fatalf("entries=%+v", entries)
	}
	if entries[0].ObjectKey == entries[1].ObjectKey || entries[0].Reclaim != "retain" || entries[1].Reclaim != "retain" {
		t.Fatalf("namespace/policy collision: %+v", entries)
	}
}

func TestSourceRejectsUnknownAndEscapingPaths(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	p := writeSourceFile(t, outside, "outside.log", nil)
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Sources: []strata.SourceConfig{{Name: "files", Path: root, Policy: strata.SourcePolicy{Compressed: false}}},
	}
	locker := fs.NewFileLocker()
	for _, req := range []*Command{
		{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "unknown"},
		{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{p}},
		{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), Paths: []string{filepath.Join(root, "escape", "outside.log")}},
	} {
		if err := Preview(context.Background(), cfg, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), req, func(strata.PreviewEntry) error {
			t.Fatal("unexpected plan")
			return nil
		}); !errors.Is(err, strata.ErrInvalidInput) {
			t.Fatalf("request=%+v err=%v", req, err)
		}
	}
}

func TestPlannerSnapshotsConfiguration(t *testing.T) {
	root := t.TempDir()
	level := 1
	cfg := PlannerConfig{
		Sources: []strata.SourceConfig{
			{
				Name:         "files",
				Path:         root,
				DisplayGroup: "Original",
				Policy:       strata.SourcePolicy{Compressed: true, CompressionLevel: &level, Include: []string{".*"}},
			},
		},
	}
	planner, err := NewPlanner(cfg, collectedScanner{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Sources[0].DisplayGroup = "Modified"
	cfg.Sources[0].Policy.Compressed = false
	cfg.Sources[0].Policy.Include[0] = "["
	level = 9
	file := &strata.SourceFile{Name: "sub/file"}
	planner.sourceFilter(planner.sourceByName("files"), root, strata.ManualPolicy()).Configure(file)
	plan, err := planner.Plan(file)
	if err != nil {
		t.Fatal(err)
	}
	if file.DisplayGroup != "Original" || !plan.Upload || !plan.Compressed || *plan.CompressionLevel != 1 {
		t.Fatalf("planner config mutated: %+v file=%+v", plan, file)
	}
}

func TestArchiveRequiresConfiguredSources(t *testing.T) {
	_, err := newTestArchiveService(t, Config{
		Sources: []strata.SourceConfig{{Name: "bad", Path: "relative", Policy: strata.SourcePolicy{Compressed: false}}},
	}, noopFileRepository{}, noopObjectStore{})
	if !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("invalid source accepted: %v", err)
	}
	locker := fs.NewFileLocker()
	_, err = NewService(
		Config{},
		noopFileRepository{},
		noopObjectStore{},
		fs.NewScanner(fs.ScannerConfig{}, locker),
		fs.NewProcessor(locker),
		NewPusher(noopObjectStore{}, nil, nil),
	)
	if !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("missing source accepted: %v", err)
	}
}

func TestDiscoveryCoalescesInternalDirectoryAliases(t *testing.T) {
	root := t.TempDir()
	file := writeSourceFile(t, root, "actual/sub/file", []byte("data"))
	if err := os.Symlink(filepath.Join(root, "actual"), filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	locker := fs.NewFileLocker()
	var plans []strata.PreviewEntry
	err := Preview(context.Background(), Config{
		Sources: []strata.SourceConfig{{Name: "global", Path: root, Policy: strata.SourcePolicy{Compressed: false}}},
	}, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), &Command{
		Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(),
		Paths: []string{filepath.Join(root, "alias/sub/file"), filepath.Join(root, "actual")},
	}, func(p strata.PreviewEntry) error {
		plans = append(plans, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(plans) != 1 || plans[0].Path != "actual/sub/file" || plans[0].SourcePath != file {
		t.Fatalf("alias produced duplicate or unstable identity: %+v", plans)
	}
	if locker.IsLocked(file) {
		t.Fatal("source lock leaked")
	}
}

func TestDisplayCaptureGrouping(t *testing.T) {
	for _, tc := range []struct{ name, pattern, template, path, want string }{
		{"multiple", `^([^/]+)/([^/]+)/`, "$1/$2", "nginx/prod/access.log", "nginx/prod"},
		{"braced", `^([^/]+)/([^/]+)/`, "${1}_${2}", "nginx/prod/access.log", "nginx_prod"},
		{"unmatched", `^([^/]+)/`, "$1", "access.log", "logs"},
		{"empty expansion", `^(.*)$`, "$2", "access.log", "logs"},
		{"fixed", "", "Fixed", "team/access.log", "Fixed"},
		{"default", "", "", "team/access.log", "team"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := strata.SourceConfig{
				Name:         "logs",
				Path:         t.TempDir(),
				DisplayMatch: tc.pattern,
				DisplayGroup: tc.template,
				Policy:       strata.SourcePolicy{Compressed: false},
			}
			planner, err := NewPlanner(PlannerConfig{Sources: []strata.SourceConfig{source}}, fs.NewScanner(fs.ScannerConfig{}, fs.NewFileLocker()))
			if err != nil {
				t.Fatal(err)
			}
			file := &strata.SourceFile{Name: tc.path}
			planner.sourceFilter(planner.sourceByName("logs"), source.Path, strata.ManualPolicy()).Configure(file)
			if file.DisplayGroup != tc.want || file.Name != tc.path {
				t.Fatalf("unexpected file: %+v", file)
			}
		})
	}
}

func TestDefaultDisplayUsesFirstRelativeDirectory(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		single     bool
	}{
		{name: "crm/pod/app.log", want: "crm"},
		{name: "app.log", want: "logs"},
		{name: "app.log", want: "logs", single: true},
	} {
		t.Run(tc.name+map[bool]string{true: "/file", false: "/directory"}[tc.single], func(t *testing.T) {
			sourcePath := t.TempDir()
			if tc.single {
				sourcePath = writeSourceFile(t, sourcePath, "app.log", nil)
			}
			planner, err := NewPlanner(
				PlannerConfig{Sources: []strata.SourceConfig{{Name: "logs", Path: sourcePath, Policy: strata.SourcePolicy{Compressed: false}}}},
				fs.NewScanner(fs.ScannerConfig{}, fs.NewFileLocker()),
			)
			if err != nil {
				t.Fatal(err)
			}
			source := planner.sourceByName("logs")
			file := &strata.SourceFile{Name: tc.name}
			planner.sourceFilter(source, source.Path, strata.ManualPolicy()).Configure(file)
			if file.DisplayGroup != tc.want {
				t.Fatalf("display=%q want=%q", file.DisplayGroup, tc.want)
			}
			if file.Name != tc.name {
				t.Fatalf("display changed source-relative name: %s", file.Name)
			}
		})
	}
}
