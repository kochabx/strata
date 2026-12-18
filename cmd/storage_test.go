package cmd

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/kochabx/strata/internal/app"
)

type storageCommandFake struct {
	storageAdmin
	action   string
	dryRun   bool
	filter   app.UploadFilter
	selected []app.Upload
	checkErr error
}

func (f *storageCommandFake) Apply(_ context.Context, dry bool) (*app.LifecyclePlan, error) {
	f.dryRun = dry
	return &app.LifecyclePlan{Action: f.action}, nil
}

func (f *storageCommandFake) Check(context.Context) ([]app.AccessCheck, error) {
	return []app.AccessCheck{{Name: "bucket-access", OK: false}}, f.checkErr
}

func (f *storageCommandFake) Uploads(_ context.Context, filter app.UploadFilter) ([]app.Upload, error) {
	f.filter = filter
	return []app.Upload{{Key: "logs/a", ID: "id"}}, nil
}

func (f *storageCommandFake) AbortUploads(
	_ context.Context,
	uploads []app.Upload,
	dry bool,
) ([]app.AbortResult, error) {
	f.selected = uploads
	f.dryRun = dry
	return []app.AbortResult{}, nil
}

func TestStorageRejectsUnsafeOrAmbiguousAbortBeforeLoadingConfig(t *testing.T) {
	for _, args := range [][]string{
		{"uploads", "abort"},
		{"uploads", "abort", "--key", "a"},
		{"uploads", "abort", "--older-than", "-1h"},
		{"uploads", "abort", "--key", "a", "--upload-id", "id", "--prefix", "logs/"},
		{"uploads", "abort", "--key", "a", "--upload-id", "id", "--older-than", "0"},
		{"uploads", "list", "--older-than", "-1h"},
		{"status", "--timeout", "-1s"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			loaded := false
			cmd := newStorageCommand(storageDependencies{
				admin: func(context.Context, string) (storageAdmin, error) {
					loaded = true
					return nil, errors.New("unexpected load")
				},
			})
			cmd.SetArgs(args)
			cmd.SetOut(&bytes.Buffer{})
			cmd.SetErr(&bytes.Buffer{})
			if err := cmd.Execute(); err == nil || loaded {
				t.Fatalf("invalid invocation loaded configuration: %v %v", err, loaded)
			}
		})
	}
}

func TestStorageApplyDistinguishesDisabledAndPreview(t *testing.T) {
	for _, preview := range []bool{false, true} {
		fake := &storageCommandFake{action: "unmanaged"}
		cmd := newStorageCommand(storageDependencies{admin: func(context.Context, string) (storageAdmin, error) { return fake, nil }})
		out := &bytes.Buffer{}
		cmd.SetOut(out)
		cmd.SetErr(out)
		args := []string{"apply"}
		if preview {
			args = append(args, "--dry-run")
		}
		cmd.SetArgs(args)
		if err := cmd.Execute(); err != nil {
			t.Fatal(err)
		}
		if fake.dryRun != preview {
			t.Fatal("preview flag lost")
		}
		if preview {
			if !strings.Contains(out.String(), `"action": "unmanaged"`) {
				t.Fatal(out.String())
			}
		} else if !strings.Contains(out.String(), "未修改") {
			t.Fatal(out.String())
		}
	}
}

func TestStorageAbortUsesExplicitIDOrAgeFilter(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		fake := &storageCommandFake{}
		cmd := newStorageCommand(storageDependencies{admin: func(context.Context, string) (storageAdmin, error) { return fake, nil }})
		cmd.SetOut(&bytes.Buffer{})
		args := []string{"uploads", "abort", "--dry-run"}
		if explicit {
			args = append(args, "--key", "exact", "--upload-id", "exact-id")
		} else {
			args = append(args, "--older-than", "24h", "--prefix", "logs/")
		}
		cmd.SetArgs(args)
		if err := cmd.Execute(); err != nil {
			t.Fatal(err)
		}
		if !fake.dryRun || len(fake.selected) != 1 {
			t.Fatal("selection or preview flag lost")
		}
		if explicit {
			if fake.selected[0].ID != "exact-id" {
				t.Fatal("wrong upload selected")
			}
		} else if fake.filter.Before.IsZero() || fake.filter.Prefix != "logs/" {
			t.Fatal("age filter lost")
		}
	}
}

func TestStorageCheckPrintsReportAndReturnsFailure(t *testing.T) {
	cause := errors.New("denied")
	fake := &storageCommandFake{checkErr: cause}
	cmd := newStorageCommand(storageDependencies{admin: func(context.Context, string) (storageAdmin, error) { return fake, nil }})
	out := &bytes.Buffer{}
	cmd.SetOut(out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs([]string{"check"})
	if err := cmd.Execute(); !errors.Is(err, cause) {
		t.Fatalf("failure lost: %v", err)
	}
	if !strings.Contains(out.String(), `"ok": false`) {
		t.Fatal("missing check report")
	}
}

func TestStorageReconcilePrintsIncompleteReportAndFails(t *testing.T) {
	cause := errors.New("listing failed")
	cmd := newStorageCommand(storageDependencies{
		reconcile: func(_ context.Context, _ string, prefix string) (*app.ReconcileReport, error) {
			if prefix != "logs/" {
				t.Errorf("prefix=%q", prefix)
			}
			return &app.ReconcileReport{Complete: false}, cause
		},
	})
	out := &bytes.Buffer{}
	cmd.SetOut(out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs([]string{"reconcile", "--prefix", "logs/"})
	if err := cmd.Execute(); !errors.Is(err, cause) {
		t.Fatalf("error=%v", err)
	}
	if !strings.Contains(out.String(), `"complete": false`) {
		t.Fatal("partial report missing")
	}
}

func TestStorageReconcilePassesSpaceOptions(t *testing.T) {
	called := false
	cmd := newStorageCommand(storageDependencies{
		reconcileStream: func(_ context.Context, _, _ string, _ func(app.ReconcileEvent) error, options ...app.ReconcileOptions) (*app.ReconcileReport, error) {
			called = true
			if len(options) != 1 || options[0].TempDir != "/data/tmp" || options[0].MinFreeBytes != 123 || options[0].MaxTempBytes != 456 {
				t.Fatalf("options=%+v", options)
			}
			return &app.ReconcileReport{Complete: true}, nil
		},
	})
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs([]string{"reconcile", "--temp-dir", "/data/tmp", "--min-free-bytes", "123", "--max-temp-bytes", "456"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("reconcile not invoked")
	}
}
