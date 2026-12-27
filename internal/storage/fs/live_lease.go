package fs

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"
)

const (
	liveLeaseTTL     = 60 * time.Second
	liveLeaseMaxOpen = 64
)

type liveLeaseKey struct {
	source   string
	name     string
	identity string
}

type liveLeaseEntry struct {
	key      liveLeaseKey
	file     *os.File
	identity string
	refs     int
	evicted  bool
	expires  time.Time
	lastUsed time.Time
}

// liveLeases holds short-lived read-only file descriptors for active intra-file
// search continuations so rename and unlink do not break paging.
type liveLeases struct {
	mu      sync.Mutex
	now     func() time.Time
	ttl     time.Duration
	maxOpen int
	closed  bool
	entries map[liveLeaseKey]*liveLeaseEntry
	timer   *time.Timer
}

func newLiveLeases(now func() time.Time) *liveLeases {
	return &liveLeases{
		now:     now,
		ttl:     liveLeaseTTL,
		maxOpen: liveLeaseMaxOpen,
		entries: make(map[liveLeaseKey]*liveLeaseEntry),
	}
}

func (l *liveLeases) pruneExpiredLocked(now time.Time) []*os.File {
	var toClose []*os.File
	for key, entry := range l.entries {
		if !now.Before(entry.expires) {
			delete(l.entries, key)
			entry.evicted = true
			if entry.refs == 0 {
				toClose = append(toClose, entry.file)
			}
		}
	}
	return toClose
}

func (l *liveLeases) resetTimerLocked(now time.Time) {
	if l.closed || len(l.entries) == 0 {
		if l.timer != nil {
			l.timer.Stop()
			l.timer = nil
		}
		return
	}
	var earliest time.Time
	for _, entry := range l.entries {
		if earliest.IsZero() || entry.expires.Before(earliest) {
			earliest = entry.expires
		}
	}
	wait := max(earliest.Sub(now), time.Millisecond)
	if l.timer == nil {
		l.timer = time.AfterFunc(wait, l.expire)
	} else {
		l.timer.Reset(wait)
	}
}

func closeFiles(files []*os.File) {
	for _, f := range files {
		_ = f.Close()
	}
}

func (l *liveLeases) evictOldestLocked() []*os.File {
	var oldestIdle, oldestAny *liveLeaseEntry
	for _, candidate := range l.entries {
		if candidate.refs == 0 && (oldestIdle == nil || candidate.lastUsed.Before(oldestIdle.lastUsed)) {
			oldestIdle = candidate
		}
		if oldestAny == nil || candidate.lastUsed.Before(oldestAny.lastUsed) {
			oldestAny = candidate
		}
	}
	oldest := oldestIdle
	if oldest == nil {
		oldest = oldestAny
	}
	if oldest == nil {
		return nil
	}
	delete(l.entries, oldest.key)
	oldest.evicted = true
	if oldest.refs == 0 {
		return []*os.File{oldest.file}
	}
	return nil
}

// retain registers file under fullIdentity with an initial caller ref.
// If an entry for the same key is already leased, retain refreshes it and
// returns nil so the caller closes its own descriptor.
func (l *liveLeases) retain(source, name, fullIdentity string, file *os.File, inodeIdentity string) *liveLeaseEntry {
	if l == nil || file == nil || fullIdentity == "" {
		return nil
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	now := l.now()
	toClose := l.pruneExpiredLocked(now)
	key := liveLeaseKey{source: source, name: name, identity: fullIdentity}
	if existing, ok := l.entries[key]; ok {
		existing.expires = now.Add(l.ttl)
		existing.lastUsed = now
		l.resetTimerLocked(now)
		l.mu.Unlock()
		closeFiles(toClose)
		return nil
	}
	if l.maxOpen > 0 && len(l.entries) >= l.maxOpen {
		toClose = append(toClose, l.evictOldestLocked()...)
	}
	entry := &liveLeaseEntry{
		key:      key,
		file:     file,
		identity: inodeIdentity,
		refs:     1,
		expires:  now.Add(l.ttl),
		lastUsed: now,
	}
	l.entries[key] = entry
	l.resetTimerLocked(now)
	l.mu.Unlock()
	closeFiles(toClose)
	return entry
}

func (l *liveLeases) touch(entry *liveLeaseEntry) {
	if l == nil || entry == nil {
		return
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	now := l.now()
	var toClose []*os.File
	if entry.evicted {
		if existing, ok := l.entries[entry.key]; ok {
			existing.expires = now.Add(l.ttl)
			existing.lastUsed = now
			l.resetTimerLocked(now)
			l.mu.Unlock()
			return
		}
		if l.maxOpen > 0 && len(l.entries) >= l.maxOpen {
			toClose = l.evictOldestLocked()
		}
		entry.evicted = false
		l.entries[entry.key] = entry
	}
	entry.expires = now.Add(l.ttl)
	entry.lastUsed = now
	l.resetTimerLocked(now)
	l.mu.Unlock()
	closeFiles(toClose)
}

func (l *liveLeases) borrow(ctx context.Context, source, name, fullIdentity string, limiter *ByteLimiter) (*LiveFile, bool) {
	if l == nil || fullIdentity == "" {
		return nil, false
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, false
	}
	now := l.now()
	toClose := l.pruneExpiredLocked(now)
	key := liveLeaseKey{source: source, name: name, identity: fullIdentity}
	entry := l.entries[key]
	if entry == nil {
		l.resetTimerLocked(now)
		l.mu.Unlock()
		closeFiles(toClose)
		return nil, false
	}
	entry.refs++
	entry.expires = now.Add(l.ttl)
	entry.lastUsed = now
	l.resetTimerLocked(now)
	l.mu.Unlock()
	closeFiles(toClose)

	info, err := entry.file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		l.evict(key)
		_ = l.releaseRef(entry)
		return nil, false
	}
	return &LiveFile{
		file:     entry.file,
		size:     info.Size(),
		read:     limitedReaderAt{ctx: ctx, r: entry.file, limiter: limiter},
		identity: entry.identity,
		source:   source,
		name:     name,
		leases:   l,
		lease:    entry,
	}, true
}

func (l *liveLeases) evict(key liveLeaseKey) {
	if l == nil {
		return
	}
	l.mu.Lock()
	entry := l.entries[key]
	if entry == nil {
		l.mu.Unlock()
		return
	}
	delete(l.entries, key)
	entry.evicted = true
	var toClose *os.File
	if entry.refs == 0 {
		toClose = entry.file
	}
	l.resetTimerLocked(l.now())
	l.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (l *liveLeases) releaseRef(entry *liveLeaseEntry) error {
	if l == nil || entry == nil {
		return nil
	}
	l.mu.Lock()
	entry.refs--
	var toClose *os.File
	if entry.evicted && entry.refs == 0 {
		toClose = entry.file
	}
	l.mu.Unlock()
	if toClose != nil {
		return toClose.Close()
	}
	return nil
}

func (l *liveLeases) expire() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	now := l.now()
	toClose := l.pruneExpiredLocked(now)
	l.resetTimerLocked(now)
	l.mu.Unlock()
	closeFiles(toClose)
}

func (l *liveLeases) close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	if l.timer != nil {
		l.timer.Stop()
		l.timer = nil
	}
	var toClose []*os.File
	for key, entry := range l.entries {
		delete(l.entries, key)
		entry.evicted = true
		if entry.refs == 0 {
			toClose = append(toClose, entry.file)
		}
	}
	l.mu.Unlock()
	var errs []error
	for _, f := range toClose {
		errs = append(errs, f.Close())
	}
	return errors.Join(errs...)
}
