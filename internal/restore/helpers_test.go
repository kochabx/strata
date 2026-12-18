package restore

import (
	"context"
	"io"

	"github.com/kochabx/strata/internal/strata"
)

type noopObjectStore struct{}

func (noopObjectStore) Put(context.Context, string, io.Reader, strata.ObjectMetadata) error {
	return nil
}
func (noopObjectStore) Get(context.Context, string, io.Writer) error { return nil }
func (noopObjectStore) Delete(context.Context, string) error         { return nil }
func (noopObjectStore) Exists(context.Context, string) (bool, error) { return false, nil }
