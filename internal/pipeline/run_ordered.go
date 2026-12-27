package pipeline

import (
	"context"
	"sync"
	"sync/atomic"
)

// RunOrdered executes count independent tasks with at most concurrency workers,
// delivering results to consume strictly in index order [0, count).
// Returning false from consume stops dispatching, cancels all in-flight tasks,
// and waits for every worker to exit before RunOrdered returns (preventing
// goroutine leaks and data races).
func RunOrdered[T any](
	ctx context.Context,
	count int,
	concurrency int,
	run func(ctx context.Context, index int) T,
	consume func(index int, result T) bool,
) {
	if count <= 0 {
		return
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > count {
		concurrency = count
	}

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()

	slots := make([]chan T, count)
	for i := range slots {
		slots[i] = make(chan T, 1)
	}

	var next atomic.Int64
	for range concurrency {
		wg.Go(func() {
			for {
				if runCtx.Err() != nil {
					return
				}
				i := int(next.Add(1) - 1)
				if i >= count {
					return
				}
				slots[i] <- run(runCtx, i)
			}
		})
	}

	for i, slot := range slots {
		if ctx.Err() != nil {
			return
		}
		var res T
		select {
		case res = <-slot:
		case <-ctx.Done():
			return
		}
		if !consume(i, res) {
			return
		}
	}
}
