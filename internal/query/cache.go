package query

import (
	"container/list"
	"context"
	"errors"
	"github.com/cespare/xxhash/v2"
	"io"
	"sync"
	"time"
)

// cacheBlockBytes is the cache granularity. One block usually holds several
// compressed frames, so a sequential scan needs few range reads.
const cacheBlockBytes = 1 << 20

// FrameCache is a bounded in-memory LRU of object byte ranges with a TTL. It
// keeps the server stateless: nothing is written to disk.
type FrameCache struct {
	ttl    time.Duration
	now    func() time.Time
	shards []frameCacheShard
}

type frameCacheShard struct {
	maxBytes     int64
	mu           sync.Mutex
	used         int64
	order        *list.List
	entries      map[blockKey]*list.Element
	loading      map[blockKey]*inflight
	hits, misses int64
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
	if maxBytes <= 0 || ttl <= 0 {
		return nil
	}
	count := min(max(maxBytes/(4*cacheBlockBytes), 1), 16)
	c := &FrameCache{ttl: ttl, now: time.Now, shards: make([]frameCacheShard, count)}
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
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	n := 0
	for n < len(p) {
		pos := off + int64(n)
		if pos >= r.size {
			return n, io.EOF
		}
		block, err := r.block(pos / cacheBlockBytes)
		if err != nil {
			return n, err
		}
		n += copy(p[n:], block[pos%cacheBlockBytes:])
	}
	return n, nil
}

// block returns one cache block; concurrent misses for the same block (frames
// decoded in parallel) share a single read.
func (r *cachedReaderAt) block(index int64) ([]byte, error) {
	for {
		start := index * cacheBlockBytes
		key := blockKey{r.object, index}
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		shard := r.cache.shardFor(key)
		data, call, leader := shard.load(key, r.cache.now())
		if call == nil {
			return data, nil
		}
		if !leader {
			select {
			case <-r.ctx.Done():
				return nil, r.ctx.Err()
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
		data = make([]byte, min(cacheBlockBytes, r.size-start))
		n, err := r.ra.ReadAt(data, start)
		if n < len(data) {
			if err == nil || errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			data = nil
		} else {
			err = nil
		}
		finished = true
		shard.finish(key, call, data, err, r.cache.now().Add(r.cache.ttl))
		return data, err
	}
}

// inflight is one block read other readers wait on.
type inflight struct {
	done chan struct{}
	data []byte
	err  error
}
