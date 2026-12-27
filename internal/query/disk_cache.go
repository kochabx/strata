package query

import (
	"container/list"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	diskWriteQueueCap = 64
	diskWriteWorkers  = 2
	diskSlabFileName  = "cache.slab"
)

type diskSlabSlot struct {
	off  int64
	size int64
}

type diskCacheEntry struct {
	key     blockKey
	off     int64
	size    int64
	expires time.Time
}

type diskWriteReq struct {
	key     blockKey
	data    []byte
	expires time.Time
}

// diskBlockCache is an ephemeral, stateless L2 LRU block cache backed by a
// single local slab file (e.g., Pod emptyDir or NVMe) accessed via pread/pwrite.
// This eliminates per-block open/create/rename/unlink metadata overhead.
type diskBlockCache struct {
	dir      string
	maxBytes int64
	file     *os.File

	hits      atomic.Int64
	misses    atomic.Int64
	usedBytes atomic.Int64

	enqueueMu sync.Mutex
	closed    bool
	writeCh   chan diskWriteReq
	wg        sync.WaitGroup

	mu      sync.Mutex
	used    int64
	nextOff int64
	free    []diskSlabSlot
	order   *list.List
	entries map[blockKey]*list.Element
}

func newDiskBlockCache(dir string, maxBytes int64) *diskBlockCache {
	if dir == "" || maxBytes <= 0 {
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil
	}
	cleanDiskCacheDir(dir)
	slabPath := filepath.Join(dir, diskSlabFileName)
	file, err := os.OpenFile(slabPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil
	}
	c := &diskBlockCache{
		dir:      dir,
		maxBytes: maxBytes,
		file:     file,
		writeCh:  make(chan diskWriteReq, diskWriteQueueCap),
		order:    list.New(),
		entries:  make(map[blockKey]*list.Element),
	}
	for range diskWriteWorkers {
		c.wg.Add(1)
		go c.writeLoop()
	}
	return c
}

func cleanDiskCacheDir(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if name == diskSlabFileName || strings.HasSuffix(name, ".blk") || strings.HasPrefix(name, ".tmp-") {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
}

func (c *diskBlockCache) writeLoop() {
	defer c.wg.Done()
	for req := range c.writeCh {
		c.writeSync(req.key, req.data, req.expires)
	}
}

// Close stops accepting new writes and waits for queued writes to finish.
func (c *diskBlockCache) Close() {
	if c == nil {
		return
	}
	c.enqueueMu.Lock()
	if !c.closed {
		c.closed = true
		close(c.writeCh)
	}
	c.enqueueMu.Unlock()
	c.wg.Wait()
}

func (c *diskBlockCache) stats() (hits, misses, bytes int64) {
	if c == nil {
		return 0, 0, 0
	}
	return c.hits.Load(), c.misses.Load(), c.usedBytes.Load()
}

func (c *diskBlockCache) get(key blockKey, now time.Time) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	el := c.entries[key]
	if el == nil {
		c.mu.Unlock()
		c.misses.Add(1)
		return nil, false
	}
	entry := el.Value.(*diskCacheEntry)
	if !now.Before(entry.expires) {
		c.removeLocked(el)
		c.mu.Unlock()
		c.misses.Add(1)
		return nil, false
	}
	c.order.MoveToFront(el)
	off, size := entry.off, entry.size
	c.mu.Unlock()

	data := make([]byte, size)
	n, err := c.file.ReadAt(data, off)
	if err != nil || int64(n) != size {
		c.mu.Lock()
		if cur := c.entries[key]; cur == el {
			c.removeLocked(el)
		}
		c.mu.Unlock()
		c.misses.Add(1)
		return nil, false
	}
	c.hits.Add(1)
	return data, true
}

// put enqueues a block write without blocking; drops if the queue is full or closed.
func (c *diskBlockCache) put(key blockKey, data []byte, expires time.Time) {
	if c == nil || len(data) == 0 || int64(len(data)) > c.maxBytes {
		return
	}
	c.enqueueMu.Lock()
	defer c.enqueueMu.Unlock()
	if c.closed {
		return
	}
	select {
	case c.writeCh <- diskWriteReq{key: key, data: data, expires: expires}:
	default:
	}
}

func (c *diskBlockCache) allocSlotLocked(size int64) int64 {
	for i := len(c.free) - 1; i >= 0; i-- {
		if c.free[i].size >= size {
			slot := c.free[i]
			c.free = append(c.free[:i], c.free[i+1:]...)
			if rem := slot.size - size; rem > 0 {
				c.free = append(c.free, diskSlabSlot{off: slot.off + size, size: rem})
			}
			return slot.off
		}
	}
	off := c.nextOff
	c.nextOff += size
	return off
}

func (c *diskBlockCache) writeSync(key blockKey, data []byte, expires time.Time) {
	size := int64(len(data))
	c.mu.Lock()
	if existing := c.entries[key]; existing != nil {
		c.removeLocked(existing)
	}
	for c.used+size > c.maxBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
	}
	off := c.allocSlotLocked(size)
	entry := &diskCacheEntry{
		key:     key,
		off:     off,
		size:    size,
		expires: expires,
	}
	c.mu.Unlock()

	if _, err := c.file.WriteAt(data, off); err != nil {
		c.mu.Lock()
		c.free = append(c.free, diskSlabSlot{off: off, size: size})
		c.mu.Unlock()
		return
	}

	c.mu.Lock()
	if existing := c.entries[key]; existing != nil {
		c.removeLocked(existing)
	}
	c.entries[key] = c.order.PushFront(entry)
	c.used += size
	c.usedBytes.Store(c.used)
	c.mu.Unlock()
}

func (c *diskBlockCache) removeLocked(el *list.Element) {
	entry := c.order.Remove(el).(*diskCacheEntry)
	delete(c.entries, entry.key)
	c.used -= entry.size
	c.usedBytes.Store(c.used)
	c.free = append(c.free, diskSlabSlot{off: entry.off, size: entry.size})
}
