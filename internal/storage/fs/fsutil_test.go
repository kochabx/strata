package fs

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestFingerprint(t *testing.T) {
	f, err := os.CreateTemp("", "sample-*.txt")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(f.Name())
	f.WriteString("hello world")
	f.Close()

	path := f.Name()
	stat, err := Stat(path)
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}

	hash, err := Fingerprint(path, stat)
	if err != nil {
		t.Fatalf("Fingerprint failed: %v", err)
	}

	if hash == "" {
		t.Fatal("Fingerprint returned empty value")
	}
}

func TestNewRateLimitedReaderWithoutLimitReturnsOriginalReader(t *testing.T) {
	reader := bytes.NewReader([]byte("strata"))
	got := NewRateLimitedReader(context.Background(), reader, nil)
	if got != reader {
		t.Fatalf("NewRateLimitedReader without limiter should return original reader")
	}
}

func TestRateLimitedReaderCapsReadSizeToLimiterBurst(t *testing.T) {
	reader := bytes.NewReader([]byte("strata"))
	limited := NewRateLimitedReader(context.Background(), reader, NewByteLimiter(2))

	buf := make([]byte, 32)
	n, err := limited.Read(buf)
	if err != nil {
		t.Fatalf("RateLimitedReader.Read error = %v", err)
	}
	if n > 2 {
		t.Fatalf("RateLimitedReader.Read read %d bytes, want at most 2", n)
	}
}

func TestGetDiskUsage(t *testing.T) {
	usage, err := GetDiskUsage(t.TempDir())
	if err != nil {
		t.Fatalf("GetDiskUsage failed: %v", err)
	}

	if usage.Total == 0 {
		t.Fatal("Expected total disk size to be greater than zero")
	}
	if usage.Available > usage.Total {
		t.Fatalf("Available disk size exceeds total: available=%d total=%d", usage.Available, usage.Total)
	}
	if usage.UsedPercent < 0 || usage.UsedPercent > 100 {
		t.Fatalf("Used percent out of range: %f", usage.UsedPercent)
	}
}

type sampledReader struct{ size, offset, read int64 }

func (r *sampledReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		r.offset = offset
	case io.SeekCurrent:
		r.offset += offset
	case io.SeekEnd:
		r.offset = r.size + offset
	}
	return r.offset, nil
}

func (r *sampledReader) Read(p []byte) (int, error) {
	if r.offset >= r.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.size-r.offset))
	clear(p[:n])
	r.offset += int64(n)
	r.read += int64(n)
	return n, nil
}

func TestFingerprintReadsOnlyHeadAndTailOfLargeFile(t *testing.T) {
	source := &sampledReader{size: 40 << 30}
	value, err := fingerprintReader(source, "large.log", &FileStat{Size: source.size})
	if err != nil || len(value) != 16 || source.read != 2*fingerprintSampleSize {
		t.Fatalf("fingerprint=%s read=%d err=%v", value, source.read, err)
	}
}

func TestStatxBirthTimeFallback(t *testing.T) {
	stat := unix.Statx_t{
		Mask:  unix.STATX_MTIME,
		Mtime: unix.StatxTimestamp{Sec: 123},
		Btime: unix.StatxTimestamp{Sec: 9},
	}
	if got := fileStatFromStatx(stat); got.BirthTime != 123 {
		t.Fatalf("fallback birth time=%d", got.BirthTime)
	}
	stat.Mask |= unix.STATX_BTIME
	if got := fileStatFromStatx(stat); got.BirthTime != 9 {
		t.Fatalf("birth time=%d", got.BirthTime)
	}
}
