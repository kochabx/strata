package pipeline

import (
	"fmt"
	"sync"
)

type Errors struct {
	mu    sync.Mutex
	count int64
	first error
}

func (e *Errors) Add(err error) {
	if err == nil {
		return
	}
	e.mu.Lock()
	e.count++
	if e.first == nil {
		e.first = err
	}
	e.mu.Unlock()
}

func (e *Errors) Err() error {
	e.mu.Lock()
	count, first := e.count, e.first
	e.mu.Unlock()
	if count == 0 {
		return nil
	}
	if first == nil {
		return fmt.Errorf("pipeline failed with %d error(s)", count)
	}
	return fmt.Errorf("pipeline failed with %d error(s): %w", count, first)
}
