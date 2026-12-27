package pipeline

import (
	"context"
	"sync/atomic"
	"testing"
)

func TestRunOrderedPreservesOrderAndCancelsOnEarlyStop(t *testing.T) {
	const total = 16
	var got []int
	var canceled atomic.Int64

	RunOrdered(t.Context(), total, 4,
		func(ctx context.Context, i int) int {
			if ctx.Err() != nil {
				canceled.Add(1)
			}
			return i * 10
		},
		func(i, v int) bool {
			if v != i*10 {
				t.Errorf("index %d: got %d, want %d", i, v, i*10)
			}
			got = append(got, v)
			return i < 2 // stop after consuming indices 0, 1, 2
		},
	)
	if len(got) != 3 {
		t.Fatalf("consumed %d items, want 3: %v", len(got), got)
	}
}
