package restore

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type fakeObjectThawer struct{ requested, inspected []string }

func (f *fakeObjectThawer) ThawStatus(_ context.Context, key string) (strata.ThawStatus, error) {
	f.inspected = append(f.inspected, key)
	return strata.ThawStatus{State: strata.ThawArchived}, nil
}

func (f *fakeObjectThawer) Thaw(_ context.Context, key string, _ strata.ThawOptions) (strata.ThawStatus, error) {
	f.requested = append(f.requested, key)
	if key == "bad" {
		return strata.ThawStatus{}, errors.New("failed")
	}
	return strata.ThawStatus{State: strata.ThawInProgress}, nil
}

func TestThawSelectionAndPartialFailures(t *testing.T) {
	repo := staticFileRepository{
		files: []*strata.File{
			{ID: 1, SourceName: "global", Name: "a", Object: strata.ArchivedObject{Key: "old"}},
			{ID: 2, SourceName: "global", Name: "a", Object: strata.ArchivedObject{Key: "bad"}},
			{ID: 3, SourceName: "global", Name: "b", Object: strata.ArchivedObject{Key: "good"}},
		},
	}
	cmd := ThawCommand{
		Criteria: strata.Filter{SourceName: "global"},
		Mode:     strata.RestoreModeLatest,
		Workers:  1,
		Options:  strata.ThawOptions{Days: 3, Tier: "Standard"},
	}
	store := &fakeObjectThawer{}
	var results []ThawResult
	emit := func(r ThawResult) error {
		results = append(results, r)
		return nil
	}
	err := Thaw(context.Background(), repo, store, cmd, emit)
	if err == nil || len(results) != 2 || len(store.requested) != 2 || store.requested[0] != "bad" || results[0].Error == "" || results[1].Error != "" {
		t.Fatalf("results=%+v requests=%v err=%v", results, store.requested, err)
	}
	cmd.StatusOnly = true
	cmd.Mode = strata.RestoreModeMerge
	results = nil
	if err := Thaw(context.Background(), repo, store, cmd, emit); err != nil || len(results) != 3 || len(store.inspected) != 3 || len(store.requested) != 2 {
		t.Fatalf("status requests=%v err=%v", store.inspected, err)
	}
}

func TestThawStopsOnOutputError(t *testing.T) {
	repo := staticFileRepository{files: []*strata.File{{ID: 1, Name: "a", Object: strata.ArchivedObject{Key: "good"}}}}
	cause := errors.New("broken pipe")
	cmd := ThawCommand{
		Criteria:   strata.Filter{Name: "a"},
		Mode:       strata.RestoreModeLatest,
		Workers:    1,
		StatusOnly: true,
	}
	if err := Thaw(context.Background(), repo, &fakeObjectThawer{}, cmd, func(ThawResult) error { return cause }); !errors.Is(err, cause) {
		t.Fatalf("err=%v", err)
	}
}

type concurrentThawer struct {
	active  atomic.Int32
	maximum atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (f *concurrentThawer) ThawStatus(ctx context.Context, _ string) (strata.ThawStatus, error) {
	current := f.active.Add(1)
	defer f.active.Add(-1)
	for {
		old := f.maximum.Load()
		if current <= old || f.maximum.CompareAndSwap(old, current) {
			break
		}
	}
	f.started <- struct{}{}
	select {
	case <-f.release:
		return strata.ThawStatus{State: strata.ThawAvailable}, nil
	case <-ctx.Done():
		return strata.ThawStatus{}, ctx.Err()
	}
}

func (f *concurrentThawer) Thaw(ctx context.Context, key string, _ strata.ThawOptions) (strata.ThawStatus, error) {
	return f.ThawStatus(ctx, key)
}

func TestThawBoundsConcurrencyAndStopsAfterOutputFailure(t *testing.T) {
	repo := staticFileRepository{}
	for i := range 20 {
		repo.files = append(repo.files, &strata.File{
			ID:     int64(i + 1),
			Name:   fmt.Sprint(i),
			Object: strata.ArchivedObject{Key: fmt.Sprint(i)},
		})
	}
	store := &concurrentThawer{started: make(chan struct{}, 20), release: make(chan struct{})}
	cause := errors.New("output closed")
	command := ThawCommand{
		Criteria:   strata.Filter{SourceName: "files"},
		Mode:       strata.RestoreModeMerge,
		Workers:    3,
		StatusOnly: true,
	}
	done := make(chan error, 1)
	go func() {
		done <- Thaw(context.Background(), repo, store, command, func(ThawResult) error { return cause })
	}()
	for range 3 {
		select {
		case <-store.started:
		case <-time.After(2 * time.Second):
			t.Fatal("workers did not start")
		}
	}
	close(store.release)
	select {
	case err := <-done:
		if !errors.Is(err, cause) {
			t.Fatalf("err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("workers leaked after output error")
	}
	if max := store.maximum.Load(); max != 3 {
		t.Fatalf("concurrent requests=%d", max)
	}
}
