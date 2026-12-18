package restore

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type gatedRestoreStore struct {
	noopObjectStore
	started chan string
	gate    chan struct{}
}

func (s *gatedRestoreStore) Get(ctx context.Context, key string, out io.Writer) error {
	select {
	case s.started <- key:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.gate:
		_, err := io.WriteString(out, "data")
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRestoreDownloadsLargeObjectsConcurrently(t *testing.T) {
	store := &gatedRestoreStore{started: make(chan string, 2), gate: make(chan struct{}, 2)}
	files := []*strata.File{
		{ID: 1, Name: "a", Object: strata.ArchivedObject{Key: "a", Size: 40 << 30}},
		{ID: 2, Name: "b", Object: strata.ArchivedObject{Key: "b", Size: 40 << 30}},
	}
	service, err := NewService(Config{Mode: ModeLatest, Output: t.TempDir(), Workers: 2}, staticFileRepository{files: files}, store)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- service.Restore(ctx, &Command{Criteria: strata.Filter{SourceName: "source"}})
	}()
	select {
	case <-store.started:
	case <-ctx.Done():
		t.Fatal("first download did not start")
	}
	select {
	case <-store.started:
	case <-ctx.Done():
		t.Fatal("second large download did not start concurrently")
	}
	store.gate <- struct{}{}
	store.gate <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRestoreCancellationStopsDownloads(t *testing.T) {
	store := &gatedRestoreStore{started: make(chan string, 2), gate: make(chan struct{})}
	files := []*strata.File{
		{ID: 1, Name: "a", Object: strata.ArchivedObject{Key: "a", Size: 10}},
		{ID: 2, Name: "b", Object: strata.ArchivedObject{Key: "b", Size: 10}},
	}
	service, err := NewService(Config{Mode: ModeLatest, Output: t.TempDir(), Workers: 2}, staticFileRepository{files: files}, store)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- service.Restore(ctx, &Command{Criteria: strata.Filter{SourceName: "source"}})
	}()
	select {
	case <-store.started:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("download did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("downloads did not cancel")
	}
}

func TestRestoreKeepsDiskReserveAndExistingOutput(t *testing.T) {
	output := t.TempDir()
	path := filepath.Join(output, "log")
	if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	service, err := NewService(Config{Output: output, Decompress: true, Existing: "overwrite", DiskSpace: func(*os.File) (uint64, error) { return 0, nil }, MinFreeBytes: math.MaxInt64}, staticFileRepository{
		files: []*strata.File{
			{
				ID:     1,
				Name:   "log",
				Object: strata.ArchivedObject{Key: "object", Compressed: false},
			},
		},
	}, &memoryObjectStore{objects: map[string][]byte{"object": []byte("new")}})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "log"}}); err == nil || !strings.Contains(err.Error(), "disk space below reserve") {
		t.Fatalf("disk reserve error=%v", err)
	}
	assertFileContent(t, path, "original")
}

func TestRestoreSkipAvoidsDownload(t *testing.T) {
	output := t.TempDir()
	if err := os.WriteFile(filepath.Join(output, "log"), []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	store := &gatedRestoreStore{started: make(chan string, 1), gate: make(chan struct{})}
	service, err := NewService(
		Config{Output: output, Decompress: true, Existing: "skip"},
		staticFileRepository{files: []*strata.File{{ID: 1, Name: "log", Object: strata.ArchivedObject{Key: "object"}}}},
		store,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := service.Restore(ctx, &Command{Criteria: strata.Filter{Name: "log"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-store.started:
		t.Fatal("existing output was downloaded")
	default:
	}
}

func TestRestorePreservesInvalidPathCause(t *testing.T) {
	service := newTestRestoreService(t, t.TempDir(), true, []*strata.File{{ID: 1, Name: "../escape"}}, &memoryObjectStore{})
	if err := service.Restore(context.Background(), &Command{Criteria: strata.Filter{Name: "log"}}); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("invalid path cause=%v", err)
	}
}
