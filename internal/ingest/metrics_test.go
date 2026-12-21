package ingest

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/pipeline"
	"github.com/kochabx/strata/internal/strata"
)

type metricRepository struct {
	noopFileRepository
	exists               bool
	existsErr, createErr error
}

func (r metricRepository) Exists(context.Context, string, string, string) (bool, error) {
	return r.exists, r.existsErr
}

func (r metricRepository) MarkUploaded(context.Context, *strata.ArchiveReservation) error {
	return r.createErr
}

func (r metricRepository) Reserve(ctx context.Context, e *strata.File, expectedKey string) (*strata.ArchiveReservation, error) {
	if expectedKey == "" {
		if res, err := r.FindByIdentity(ctx, e.Identity()); err == nil || !errors.Is(err, strata.ErrNotFound) {
			return res, err
		}
	}
	return r.noopFileRepository.Reserve(ctx, e, expectedKey)
}

type metricObjectStore struct{ noopObjectStore }

func (metricObjectStore) Exists(context.Context, string) (bool, error) { return true, nil }

type metricPusher struct {
	err   error
	calls int
}

func (p *metricPusher) Push(_ context.Context, f *strata.PreparedArchive) (strata.ArchivedObject, error) {
	p.calls++
	f.UploadStats = strata.UploadStats{ReadBytes: 128, UploadBytes: 32}
	return strata.ArchivedObject{Key: f.ObjectKey, Compressed: f.Compressed, Size: 32}, p.err
}

func TestUploadStatisticsCoverStagesAndOutcomes(t *testing.T) {
	failure := errors.New("test failure")
	for _, tc := range []struct {
		name                           string
		canceled                       bool
		repo                           metricRepository
		pushErr                        error
		outcome                        string
		attempted, completed, metadata bool
	}{
		{
			name:      "shutdown cancellation",
			canceled:  true,
			pushErr:   fmt.Errorf("upload: %w", context.Canceled),
			outcome:   "canceled",
			attempted: true,
		},
		{
			name:      "failure during shutdown",
			canceled:  true,
			pushErr:   failure,
			outcome:   "failed",
			attempted: true,
		},
		{name: "deadline exceeded", pushErr: context.DeadlineExceeded, outcome: "failed", attempted: true},
		{name: "unexpected cancellation", pushErr: context.Canceled, outcome: "failed", attempted: true},
		{name: "success", outcome: "uploaded", attempted: true, completed: true, metadata: true},
		{name: "dedup failure", repo: metricRepository{existsErr: failure}, outcome: "failed"},
		{name: "duplicate", repo: metricRepository{exists: true}, outcome: "skipped"},
		{name: "upload failure", pushErr: failure, outcome: "failed", attempted: true},
		{
			name:      "metadata failure",
			repo:      metricRepository{createErr: failure},
			outcome:   "failed",
			attempted: true,
			completed: true,
			metadata:  true,
		},
		{
			name:      "duplicate insert",
			repo:      metricRepository{createErr: strata.ErrAlreadyExists},
			outcome:   "failed",
			attempted: true,
			completed: true,
			metadata:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "archive.log")
			logger, err := log.NewFile(log.FileConfig{Filename: path}, log.WithLevel(slog.LevelDebug))
			if err != nil {
				t.Fatal(err)
			}
			previous := log.Default()
			log.SetDefault(logger)
			t.Cleanup(func() {
				log.SetDefault(previous)
				if err := logger.Close(); err != nil {
					t.Error(err)
				}
			})
			tracker := newJobTracker()
			t.Cleanup(tracker.Close)
			current, err := tracker.Create(archiveProgress{})
			if err != nil {
				t.Fatal(err)
			}
			if err := tracker.Start(current.ID()); err != nil {
				t.Fatal(err)
			}
			pusher := &metricPusher{err: tc.pushErr}
			service := &Service{repo: tc.repo, storage: metricObjectStore{}, pusher: pusher, taskTracker: tracker}
			file := &strata.PreparedArchive{
				OriginalFile: &strata.SourceFile{SourcePath: "app.log", Metadata: strata.FileMetadata{Size: 128}},
				ObjectKey:    "app.hash.log.zst",
				Compressed:   true,
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			service.uploadFile(ctx, current.ID(), file, &pipeline.Errors{})
			snapshot, err := tracker.Snapshot(current.ID())
			if err != nil {
				t.Fatal(err)
			}
			wantFailed := int64(0)
			if tc.outcome == "failed" {
				wantFailed = 1
			}
			if int64(snapshot.Progress.Failed) != wantFailed {
				t.Fatalf("failed count = %d, want %d", snapshot.Progress.Failed, wantFailed)
			}
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			decoder := jsontext.NewDecoder(bytes.NewReader(contents))
			var stats map[string]any
			for decoder.PeekKind() != 0 {
				var item map[string]any
				if err := json.UnmarshalDecode(decoder, &item); err != nil {
					t.Fatal(err)
				}
				if item["msg"] == "Archive file transfer statistics" {
					stats = item
				}
			}
			if tc.outcome == "canceled" && (stats["level"] != "INFO" || stats["error"] != nil) {
				t.Fatalf("cancellation logged as failure: %+v", stats)
			}
			if tc.outcome == "failed" && stats["level"] != "WARN" {
				t.Fatalf("failure lost warning: %+v", stats)
			}
			if stats == nil {
				t.Fatal("missing statistics log")
			}
			if stats["outcome"] != tc.outcome || stats["upload_attempted"] != tc.attempted || stats["upload_completed"] != tc.completed || stats["metadata_attempted"] != tc.metadata {
				t.Fatalf("statistics: %+v", stats)
			}
			if tc.attempted {
				if stats["read_bytes"] != float64(128) || stats["upload_bytes"] != float64(32) || stats["upload_bytes_per_second"].(float64) <= 0 {
					t.Fatalf("missing byte counts/rates: %+v", stats)
				}
			} else if pusher.calls != 0 || stats["upload_bytes_per_second"] != float64(0) {
				t.Fatal("skipped upload counted as throughput")
			}
			if tc.completed {
				if stats["compression_ratio"] != 0.25 {
					t.Fatal("incorrect compression ratio")
				}
			} else if _, ok := stats["compression_ratio"]; ok {
				t.Fatal("failed or skipped upload has a final ratio")
			}
			for _, name := range []string{"dedup_ms", "compress_upload_ms", "metadata_ms", "total_ms"} {
				if stats[name].(float64) < 0 {
					t.Fatalf("negative %s", name)
				}
			}
			if !tc.metadata && stats["metadata_ms"] != float64(0) {
				t.Fatal("unexecuted stage has duration")
			}
		})
	}
}

func (r metricRepository) FindByIdentity(context.Context, strata.ArchiveIdentity) (*strata.ArchiveReservation, error) {
	if r.existsErr != nil {
		return nil, r.existsErr
	}
	if r.exists {
		return &strata.ArchiveReservation{
			Object: strata.ArchivedObject{Key: "existing"},
			State:  strata.ArchiveCommitted,
		}, nil
	}
	return nil, strata.ErrNotFound
}
