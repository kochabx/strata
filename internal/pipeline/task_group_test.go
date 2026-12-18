package pipeline

import (
	"context"
	"testing"
	"time"
)

type traceKey struct{}

func TestTaskContextPreservesValuesAndCancels(t *testing.T) {
	group := NewTaskGroup()
	parent, cancelParent := context.WithCancel(context.WithValue(context.Background(), traceKey{}, "trace"))
	ctx, cancel := group.Context(parent)
	defer cancel()
	defer cancelParent()
	if ctx.Value(traceKey{}) != "trace" || ctx.Err() != nil {
		t.Fatalf("task context value=%v error=%v", ctx.Value(traceKey{}), ctx.Err())
	}
	child, stop := group.Context(context.Background())
	defer stop()
	cancelParent()
	if ctx.Err() != context.Canceled {
		t.Fatalf("parent cancellation = %v", ctx.Err())
	}
	group.Shutdown()
	group.Wait()
	select {
	case <-child.Done():
	case <-time.After(time.Second):
		t.Fatal("service shutdown did not cancel task")
	}
}
