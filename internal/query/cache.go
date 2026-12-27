package query

import (
	"container/list"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/strata"
)

// cacheBlockBytes is the cache granularity. One block usually holds several
// compressed frames, so a sequential scan needs few range reads.
const cacheBlockBytes = 1 << 20

// FrameCache is a bounded in-memory LRU of object byte ranges with a TTL. It
// keeps the server stateless: nothing is written to disk.
type FrameCache struct {
	blockBytes                    int64
	ttl                           time.Duration
	now                           func() time.Time
	shards                        []frameCacheShard
	disk                          *diskBlockCache
	loadSlots                     chan struct{}
	loads, waiters, inflightBytes atomic.Int64

	indexMu      sync.Mutex
	indexOrder   *list.List
	indexEntries map[string]*list.Element
}

const maxCachedIndexes = 1024

type cachedArchiveIndex struct {
	key     string
	frames  []content.Frame
	blooms  []content.Bloom
	expires time.Time
}

// GetIndex returns a cached parsed seek table and per-frame Bloom filters for object.
func (c *FrameCache) GetIndex(object string) ([]content.Frame, []content.Bloom, bool) {
	if c == nil || c.indexEntries == nil {
		return nil, nil, false
	}
	now := c.now()
	c.indexMu.Lock()
	defer c.indexMu.Unlock()
	el := c.indexEntries[object]
	if el == nil {
		return nil, nil, false
	}
	entry := el.Value.(*cachedArchiveIndex)
	if !now.Before(entry.expires) {
		c.indexOrder.Remove(el)
		delete(c.indexEntries, object)
		return nil, nil, false
	}
	c.indexOrder.MoveToFront(el)
	return entry.frames, entry.blooms, true
}

// PutIndex caches a parsed seek table and per-frame Bloom filters for object.
func (c *FrameCache) PutIndex(object string, frames []content.Frame, blooms []content.Bloom) {
	if c == nil || len(frames) == 0 {
		return
	}
	expires := c.now().Add(c.ttl)
	c.indexMu.Lock()
	defer c.indexMu.Unlock()
	if c.indexEntries == nil {
		c.indexOrder = list.New()
		c.indexEntries = make(map[string]*list.Element, 64)
	}
	if el := c.indexEntries[object]; el != nil {
		entry := el.Value.(*cachedArchiveIndex)
		entry.frames = frames
		entry.blooms = blooms
		entry.expires = expires
		c.indexOrder.MoveToFront(el)
		return
	}
	c.indexEntries[object] = c.indexOrder.PushFront(&cachedArchiveIndex{
		key:     object,
		frames:  frames,
		blooms:  blooms,
		expires: expires,
	})
	for c.indexOrder.Len() > maxCachedIndexes {
		back := c.indexOrder.Back()
		entry := c.indexOrder.Remove(back).(*cachedArchiveIndex)
		delete(c.indexEntries, entry.key)
	}
}

type frameCacheShard struct {
	maxBytes                int64
	mu                      sync.Mutex
	used                    int64
	order                   *list.List
	entries                 map[blockKey]*list.Element
	loading                 map[blockKey]*inflight
	hits, misses, evictions int64
}

type blockKey struct {
	object string
	index  int64
}

type cacheBlock struct {
	key     blockKey
	data    []byte
	expires time.Time
}

// NewFrameCache returns nil (no caching) when maxBytes or ttl is not positive.
func NewFrameCache(maxBytes int64, ttl time.Duration) *FrameCache {
	return newFrameCache(maxBytes, ttl, cacheBlockBytes)
}

// NewFrameCacheWithDisk constructs a two-tier cache: L1 memory LRU backed by
// an optional ephemeral L2 local disk LRU.
func NewFrameCacheWithDisk(maxBytes int64, ttl time.Duration, diskPath string, diskMaxBytes int64) *FrameCache {
	c := NewFrameCache(maxBytes, ttl)
	if c != nil && diskPath != "" && diskMaxBytes > 0 {
		c.disk = newDiskBlockCache(diskPath, diskMaxBytes)
	}
	return c
}

func newFrameCache(maxBytes int64, ttl time.Duration, blockBytes int64) *FrameCache {
	if maxBytes <= 0 || ttl <= 0 {
		return nil
	}
	count := min(max(maxBytes/(4*blockBytes), 1), 16)
	slots := min(max(maxBytes/blockBytes, 1), 64)
	c := &FrameCache{blockBytes: blockBytes, ttl: ttl, now: time.Now, shards: make([]frameCacheShard, count), loadSlots: make(chan struct{}, slots)}
	for i := range c.shards {
		c.shards[i] = frameCacheShard{maxBytes: maxBytes / count, order: list.New(), entries: make(map[blockKey]*list.Element), loading: make(map[blockKey]*inflight)}
	}
	return c
}

// Stats reports hits, misses and cached bytes.
func (c *FrameCache) Stats() (hits, misses, bytes int64) {
	if c == nil {
		return 0, 0, 0
	}
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		hits, misses, bytes = hits+shard.hits, misses+shard.misses, bytes+shard.used
		shard.mu.Unlock()
	}
	return hits, misses, bytes
}

// DiskStats reports L2 disk cache hits, misses and used bytes.
func (c *FrameCache) DiskStats() (hits, misses, bytes int64) {
	if c == nil || c.disk == nil {
		return 0, 0, 0
	}
	return c.disk.stats()
}

// Close flushes and stops any background L2 disk cache workers.
func (c *FrameCache) Close() {
	if c == nil || c.disk == nil {
		return
	}
	c.disk.Close()
}

// LoadStats reports backing reads, merged waiters, evictions and active bytes.
func (c *FrameCache) LoadStats() (loads, waiters, evictions, inflightBytes int64) {
	if c == nil {
		return 0, 0, 0, 0
	}
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		evictions += shard.evictions
		shard.mu.Unlock()
	}
	return c.loads.Load(), c.waiters.Load(), evictions, c.inflightBytes.Load()
}

func (c *frameCacheShard) load(key blockKey, now time.Time) (data []byte, call *inflight, leader bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element := c.entries[key]; element != nil {
		block := element.Value.(*cacheBlock)
		if now.Before(block.expires) {
			c.order.MoveToFront(element)
			c.hits++
			return block.data, nil, false
		}
		c.remove(element)
	}
	c.misses++
	if call := c.loading[key]; call != nil {
		return nil, call, false
	}
	call = &inflight{done: make(chan struct{})}
	c.loading[key] = call
	return nil, call, true
}

func (c *frameCacheShard) finish(key blockKey, call *inflight, data []byte, err error, expires time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil && int64(len(data)) <= c.maxBytes {
		c.entries[key] = c.order.PushFront(&cacheBlock{key: key, data: data, expires: expires})
		c.used += int64(len(data))
		for c.used > c.maxBytes {
			c.remove(c.order.Back())
		}
	}
	delete(c.loading, key)
	call.data, call.err = data, err
	close(call.done)
}

func (c *frameCacheShard) remove(element *list.Element) {
	c.evictions++
	block := c.order.Remove(element).(*cacheBlock)
	delete(c.entries, block.key)
	c.used -= int64(len(block.data))
}

// ReaderAt serves reads of one immutable object through the cache.
func (c *FrameCache) ReaderAt(object string, ra io.ReaderAt, size int64) io.ReaderAt {
	return c.ReaderAtContext(context.Background(), object, ra, size)
}

var errCachePanic = errors.New("frame cache read panic")

func (c *FrameCache) shardFor(key blockKey) *frameCacheShard {
	h := xxhash.Sum64String(key.object) ^ uint64(key.index)*0x9e3779b97f4a7c15
	return &c.shards[h%uint64(len(c.shards))]
}

func (c *FrameCache) ReaderAtContext(ctx context.Context, object string, ra io.ReaderAt, size int64) io.ReaderAt {
	if c == nil {
		return ra
	}
	return &cachedReaderAt{cache: c, ctx: ctx, object: object, ra: ra, size: size}
}

type cachedReaderAt struct {
	ctx    context.Context
	cache  *FrameCache
	object string
	ra     io.ReaderAt
	size   int64
}

func (r *cachedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return r.readAt(r.ctx, p, off)
}

func (r *cachedReaderAt) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	return strata.ReadAtWithOwner(ctx, r.ctx, p, off, r.readAt)
}

func (r *cachedReaderAt) readAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	n := 0
	for n < len(p) {
		pos := off + int64(n)
		if pos >= r.size {
			return n, io.EOF
		}
		block, err := r.block(ctx, pos/r.cache.blockBytes)
		if err != nil {
			return n, err
		}
		n += copy(p[n:], block[pos%r.cache.blockBytes:])
	}
	return n, nil
}

// block returns one cache block; concurrent misses for the same block (frames
// decoded in parallel) share a single read.
func (r *cachedReaderAt) block(ctx context.Context, index int64) ([]byte, error) {
	for {
		start := index * r.cache.blockBytes
		key := blockKey{r.object, index}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		shard := r.cache.shardFor(key)
		data, call, leader := shard.load(key, r.cache.now())
		if call == nil {
			return data, nil
		}
		if !leader {
			r.cache.waiters.Add(1)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-call.done:
				if errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded) {
					continue
				}
				return call.data, call.err
			}
		}
		finished := false
		defer func() {
			if !finished {
				shard.finish(key, call, nil, errCachePanic, r.cache.now().Add(r.cache.ttl))
			}
		}()
		if diskData, ok := r.cache.disk.get(key, r.cache.now()); ok {
			finished = true
			shard.finish(key, call, diskData, nil, r.cache.now().Add(r.cache.ttl))
			return diskData, nil
		}
		select {
		case r.cache.loadSlots <- struct{}{}:
		case <-ctx.Done():
			finished = true
			shard.finish(key, call, nil, ctx.Err(), time.Time{})
			return nil, ctx.Err()
		}
		size := min(r.cache.blockBytes, r.size-start)
		r.cache.inflightBytes.Add(size)
		defer func() {
			r.cache.inflightBytes.Add(-size)
			<-r.cache.loadSlots
		}()
		if err := ctx.Err(); err != nil {
			finished = true
			shard.finish(key, call, nil, err, time.Time{})
			return nil, err
		}
		r.cache.loads.Add(1)
		data = make([]byte, size)
		n, err := strata.ReadAtContext(ctx, r.ra, data, start)
		if n < len(data) {
			if err == nil || errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			data = nil
		} else {
			err = nil
		}
		expires := r.cache.now().Add(r.cache.ttl)
		if err == nil && r.cache.disk != nil {
			r.cache.disk.put(key, data, expires)
		}
		finished = true
		shard.finish(key, call, data, err, expires)
		return data, err
	}
}

// inflight is one block read other readers wait on.
type inflight struct {
	done chan struct{}
	data []byte
	err  error
}
