package query

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestFrameCacheL2DiskHitAndEviction(t *testing.T) {
	dir := t.TempDir()
	// Leave stale files to verify startup cleanup.
	staleBlk := filepath.Join(dir, "stale.blk")
	staleTmp := filepath.Join(dir, ".tmp-stale")
	if err := os.WriteFile(staleBlk, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staleTmp, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}

	cache := newFrameCache(1024, time.Minute, 16)
	cache.disk = newDiskBlockCache(dir, 32)
	if cache.disk == nil {
		t.Fatal("expected disk cache")
	}
	if _, err := os.Stat(staleBlk); !os.IsNotExist(err) {
		t.Fatalf("expected stale .blk removed, err=%v", err)
	}
	if _, err := os.Stat(staleTmp); !os.IsNotExist(err) {
		t.Fatalf("expected stale .tmp removed, err=%v", err)
	}

	payload1 := []byte("0123456789abcdef")
	payload2 := []byte("fedcba9876543210")
	payload3 := []byte("aaaabbbbccccdddd")

	var reads int
	r := cache.ReaderAt("obj1", &countingSliceReader{data: payload1, reads: &reads}, int64(len(payload1)))
	buf := make([]byte, len(payload1))
	if _, err := r.ReadAt(buf, 0); err != nil || !bytes.Equal(buf, payload1) || reads != 1 {
		t.Fatalf("initial read: err=%v reads=%d buf=%q", err, reads, buf)
	}

	// Wait for async write to finish.
	waitForDiskBytes(t, cache.disk, int64(len(payload1)))

	// Simulate L1 eviction: fresh L1 sharing the same L2 disk cache must avoid backing read.
	cache2 := newFrameCache(1024, time.Minute, 16)
	cache2.disk = cache.disk
	r2 := cache2.ReaderAt("obj1", &countingSliceReader{data: payload1, reads: &reads}, int64(len(payload1)))
	buf2 := make([]byte, len(payload1))
	if _, err := r2.ReadAt(buf2, 0); err != nil || !bytes.Equal(buf2, payload1) || reads != 1 {
		t.Fatalf("L2 hit failed: err=%v reads=%d buf=%q", err, reads, buf2)
	}

	// Put two more blocks (total 48 > 32 maxBytes) and confirm LRU eviction of obj1 after draining.
	cache.disk.put(blockKey{"obj2", 0}, payload2, time.Now().Add(time.Minute))
	cache.disk.put(blockKey{"obj3", 0}, payload3, time.Now().Add(time.Minute))
	cache.disk.Close()

	if _, ok := cache.disk.get(blockKey{"obj1", 0}, time.Now()); ok {
		t.Fatal("expected obj1 to be evicted from L2 disk cache")
	}
	if got, ok := cache.disk.get(blockKey{"obj3", 0}, time.Now()); !ok || !bytes.Equal(got, payload3) {
		t.Fatalf("expected obj3 in L2 disk cache, ok=%v got=%q", ok, got)
	}

	hits, misses, used := cache.DiskStats()
	if hits != 2 || misses != 2 || used != 32 {
		t.Fatalf("disk stats: hits=%d misses=%d used=%d, want hits=2 misses=2 used=32", hits, misses, used)
	}
}

func waitForDiskBytes(t *testing.T, dc *diskBlockCache, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, bytes := dc.stats(); bytes == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	_, _, got := dc.stats()
	t.Fatalf("timed out waiting for disk cache bytes=%d, got=%d", want, got)
}

type countingSliceReader struct {
	data  []byte
	reads *int
}

func (r *countingSliceReader) ReadAt(p []byte, off int64) (int, error) {
	*r.reads++
	return copy(p, r.data[off:]), nil
}
