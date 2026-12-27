package ingest

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

func TestStoreGroupDefinesArchiveNameAndKeepsFingerprint(t *testing.T) {
	for _, tc := range []struct {
		name, match, group, want string
		single                   bool
	}{
		{name: "default", want: "crm/pod/app.log"},
		{name: "reorder", match: `^([^/]+)/([^/]+)/(.*)$`, group: "${2}/${1}/${3}", want: "pod/crm/app.log"},
		{name: "strip", match: `^[^/]+/(.*)$`, group: "$1", want: "pod/app.log"},
		{name: "fixed", group: "custom/renamed.log", want: "custom/renamed.log"},
		{name: "unmatched", match: `^other/(.*)$`, group: "custom/$1", want: "crm/pod/app.log"},
		{name: "file", match: `^(.*)\.log$`, group: "custom/${1}.out", want: "custom/app.out", single: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeSourceFile(t, dir, "crm/pod/app.log", []byte("log payload\n"))
			original := "crm/pod/app.log"
			sourcePath := dir
			if tc.single {
				sourcePath = path
				original = "app.log"
			}
			stat, err := fs.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			fingerprint, err := fs.Fingerprint(path, stat)
			if err != nil {
				t.Fatal(err)
			}
			match := tc.match
			if match != "" {
				base := dir
				if tc.single {
					base = filepath.Dir(path)
				}
				match = "^" + regexp.QuoteMeta(filepath.ToSlash(base)) + "/" + strings.TrimPrefix(match, "^")
			}
			cfg := Config{
				Sources: []strata.SourceConfig{
					{
						Name:         "logs",
						Path:         sourcePath,
						DisplayGroup: "original",
						StoreMatch:   match,
						StoreGroup:   tc.group,
						Policy:       strata.SourcePolicy{Compressed: true, Include: []string{`^` + original + `$`}},
					},
				},
			}
			expectedDisplay := "original"
			if !tc.single {
				cfg.Sources[0].DisplayGroup = "$1"
				cfg.Sources[0].DisplayMatch = `^([^/]+)/`
				expectedDisplay = "crm"
			}
			locker := fs.NewFileLocker()
			var preview strata.PreviewEntry
			err = Preview(
				context.Background(),
				cfg,
				fs.NewScanner(fs.ScannerConfig{}, locker),
				fs.NewProcessor(locker),
				&Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "logs"},
				func(entry strata.PreviewEntry) error {
					preview = entry
					return nil
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			expected, err := strata.BuildObjectName("logs", tc.want, fingerprint, true)
			if err != nil {
				t.Fatal(err)
			}
			if preview.Path != tc.want || preview.ObjectKey != expected {
				t.Fatalf("preview=%+v want name=%s key=%s", preview, tc.want, expected)
			}
			repo := &protocolRepository{}
			store := &protocolStore{objects: map[string][]byte{}}
			service, err := newTestArchiveService(t, cfg, repo, store)
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close()
			if _, err := service.Run(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "logs"}); err != nil {
				t.Fatal(err)
			}
			if repo.entry == nil || repo.entry.Name != tc.want || repo.entry.Fingerprint != fingerprint || repo.entry.Object.Key != expected || repo.entry.DisplayGroup != expectedDisplay {
				t.Fatalf("archive=%+v", repo.entry)
			}
			object := store.objects[repo.entry.Object.Key]
			reader, err := content.OpenReaderAt(bytes.NewReader(object), int64(len(object)), repo.entry.Object.Compressed)
			if err != nil {
				t.Fatal(err)
			}
			if lines, err := reader.ReadLines(t.Context(), 1, 10); err != nil || len(lines) != 1 || lines[0].Text != "log payload" {
				t.Fatalf("archived object lines=%+v err=%v", lines, err)
			}
		})
	}
}

func TestInvalidExpandedStoreGroupRetainsSourceAndReleasesLock(t *testing.T) {
	for _, tc := range []struct{ name, match, group string }{
		{name: "app.log", match: `^(.*)$`, group: "${9}"},
		{name: "..app.log", match: `^(\.\.).*$`, group: "${1}/file.log"},
		{name: "sub/app.log", match: `^[^/]+(/.*)$`, group: "${1}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeSourceFile(t, dir, tc.name, []byte("keep me"))
			locker := fs.NewFileLocker()
			match := "^" + regexp.QuoteMeta(filepath.ToSlash(dir)) + "/" + strings.TrimPrefix(tc.match, "^")
			planner, err := NewPlanner(
				PlannerConfig{
					Sources: []strata.SourceConfig{
						{Name: "logs", Path: dir, StoreMatch: match, StoreGroup: tc.group, Policy: strata.SourcePolicy{Compressed: false}},
					},
				},
				fs.NewScanner(fs.ScannerConfig{}, locker),
			)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := planner.Discover(context.Background(), &Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "logs"})
			if err != nil {
				t.Fatal(err)
			}
			for locked := range stream.Files {
				plan, err := planner.Plan(locked.File)
				if err != nil {
					t.Fatal(err)
				}
				prepared, err := planner.Prepare(context.Background(), &plan, fs.NewProcessor(locker), locked.ReleaseFunc())
				if !errors.Is(err, strata.ErrInvalidInput) || prepared != nil {
					t.Fatalf("prepared=%+v err=%v", prepared, err)
				}
			}
			if err := stream.Wait(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatal(err)
			}
			if locker.IsLocked(path) {
				t.Fatal("invalid mapping leaked source lock")
			}
		})
	}
}

func TestDefaultStoreStripsSourcePathWhileCustomRuleControlsFullPath(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "logs.[x]")
	sourcePath := filepath.Join(parent, "crm")
	file := writeSourceFile(t, sourcePath, "pod/app.log", []byte("log\n"))
	for _, tc := range []struct{ name, match, group, want string }{
		{name: "default removes configured path", want: "pod/app.log"},
		{
			name:  "custom retains configured path name",
			match: "^" + regexp.QuoteMeta(filepath.ToSlash(parent)) + "/(.*)$",
			group: "${1}",
			want:  "crm/pod/app.log",
		},
		{name: "custom filename", match: "^" + regexp.QuoteMeta(filepath.ToSlash(file)) + "$", group: "custom/name.log", want: "custom/name.log"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				Sources: []strata.SourceConfig{
					{Name: "logs", Path: sourcePath, StoreMatch: tc.match, StoreGroup: tc.group, Policy: strata.SourcePolicy{Compressed: false}},
				},
			}
			locker := fs.NewFileLocker()
			var entries []strata.PreviewEntry
			err := Preview(
				context.Background(),
				cfg,
				fs.NewScanner(fs.ScannerConfig{}, locker),
				fs.NewProcessor(locker),
				&Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "logs"},
				func(entry strata.PreviewEntry) error {
					entries = append(entries, entry)
					return nil
				},
			)
			if err != nil || len(entries) != 1 || entries[0].Path != tc.want {
				t.Fatalf("entries=%+v want=%s err=%v", entries, tc.want, err)
			}
		})
	}
}
