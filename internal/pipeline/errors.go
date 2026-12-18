package pipeline

import (
	"fmt"
	"sync"
	"sync/atomic"
)

type Errors struct {
	count atomic.Int64
	mu    sync.Mutex
	first error
}

func (e *Errors) Add(err error) {
	if err == nil {
		return
	}
	e.count.Add(1)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.first == nil {
		e.first = err
	}
}

func (e *Errors) Err() error {
	count := e.count.Load()
	if count == 0 {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.first == nil {
		return fmt.Errorf("pipeline failed with %d error(s)", count)
	}
	return fmt.Errorf("pipeline failed with %d error(s): %w", count, e.first)
}
