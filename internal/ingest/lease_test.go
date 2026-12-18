package ingest

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLeaseFailurePreservesCause(t *testing.T) {
	cause := errors.New("lease ownership lost")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	done := keepLease(ctx, cancel, time.Millisecond, func(context.Context) error { return cause })
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("failed renewal did not stop")
	}
	if !errors.Is(context.Cause(ctx), cause) {
		t.Fatalf("renewal cause=%v", context.Cause(ctx))
	}
}
