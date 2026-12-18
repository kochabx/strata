package restore

import (
	"fmt"
	"sync"
)

// tempBudget accounts for all in-flight files in one restore session.
// Reserve before writing so concurrent downloads cannot overshoot the limit.
type tempBudget struct {
	mu    sync.Mutex
	limit int64
	used  int64
	files map[string]int64
}

func (b *tempBudget) reserve(name string, size int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > 0 && size > b.limit-b.used {
		return fmt.Errorf("restore temporary space limit exceeded: used=%d requested=%d limit=%d", b.used, size, b.limit)
	}
	if b.files == nil {
		b.files = make(map[string]int64)
	}
	b.files[name] += size
	b.used += size
	return nil
}

func (b *tempBudget) refund(name string, size int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.files[name] -= size
	b.used -= size
}

func (b *tempBudget) release(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= b.files[name]
	delete(b.files, name)
}
