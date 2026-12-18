package fs

import (
	"fmt"
	"sync"
)

type FileLocker struct {
	mu    sync.RWMutex
	locks map[string]struct{}
}

func NewFileLocker() *FileLocker {
	return &FileLocker{
		locks: make(map[string]struct{}),
	}
}

func (l *FileLocker) TryLock(path string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if _, exists := l.locks[path]; exists {
		return fmt.Errorf("%s is currently being processed", path)
	}

	l.locks[path] = struct{}{}
	return nil
}

func (l *FileLocker) Unlock(path string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.locks, path)
}

func (l *FileLocker) IsLocked(path string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	_, exists := l.locks[path]
	return exists
}
