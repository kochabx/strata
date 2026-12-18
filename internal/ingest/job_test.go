package ingest

import (
	"context"
	"errors"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestArchiveJobPreservesNotFoundErrorChain(t *testing.T) {
	service, err := newTestArchiveService(t, Config{}, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()

	_, err = service.Status(context.Background(), "missing")
	if !errors.Is(err, strata.ErrNotFound) || !errors.Is(err, errJobNotFound) {
		t.Fatalf("Status() error = %v, want domain and task not-found errors", err)
	}
}

func TestArchiveJobHonorsContext(t *testing.T) {
	service, err := newTestArchiveService(t, Config{}, noopFileRepository{}, noopObjectStore{})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := service.Status(ctx, "task-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Status() error = %v, want %v", err, context.Canceled)
	}
}
