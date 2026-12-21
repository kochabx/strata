package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

type staticFileRepository struct {
	files []*strata.File
}

func (r staticFileRepository) Walk(_ context.Context, _ strata.Filter, visit func(*strata.File) error) error {
	for _, f := range r.files {
		if err := visit(f); err != nil {
			return err
		}
	}
	return nil
}

func (r staticFileRepository) WalkLatest(ctx context.Context, criteria strata.Filter, visit func(*strata.File) error) error {
	latest := make(map[strata.FileIdentity]*strata.File)
	var order []strata.FileIdentity
	for _, f := range r.files {
		id := f.FileIdentity()
		if _, ok := latest[id]; !ok {
			order = append(order, id)
		}
		latest[id] = f
	}
	for _, id := range order {
		if err := visit(latest[id]); err != nil {
			return err
		}
	}
	return nil
}

type inspectionStore struct{}

func (inspectionStore) Inspect(_ context.Context, key string) (strata.ObjectObservation, error) {
	if key == "denied" {
		return strata.ObjectObservation{}, errors.New("access denied")
	}
	return strata.ObjectObservation{Availability: strata.ObjectMissing, CheckedAt: time.Now()}, nil
}

type observationStore struct{ ids []int64 }

func (w *observationStore) RecordObjectObservation(
	_ context.Context,
	id int64,
	_ string,
	o strata.ObjectObservation,
) (strata.ObjectObservation, error) {
	w.ids = append(w.ids, id)
	return o, nil
}

func TestVerifyDoesNotPersistTransportFailures(t *testing.T) {
	repo := staticFileRepository{
		files: []*strata.File{
			{ID: 1, Name: "a", Object: strata.ArchivedObject{Key: "denied"}},
			{ID: 2, Name: "b", Object: strata.ArchivedObject{Key: "missing"}},
		},
	}
	writer := &observationStore{}
	var results []VerifyResult
	err := Verify(context.Background(), repo, writer, inspectionStore{}, strata.Filter{SourceName: "files"}, func(r VerifyResult) error {
		results = append(results, r)
		return nil
	})
	if err == nil || len(writer.ids) != 1 || writer.ids[0] != 2 || len(results) != 2 || results[0].Error == "" {
		t.Fatalf("results=%+v ids=%v err=%v", results, writer.ids, err)
	}
}
