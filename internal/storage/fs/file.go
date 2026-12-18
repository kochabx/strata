package fs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/cespare/xxhash/v2"
	"golang.org/x/sys/unix"
)

const (
	fileBufferSize        = 64 * 1024
	fingerprintSampleSize = 64 * 1024
)

var (
	bufferPool = sync.Pool{
		New: func() any {
			return make([]byte, fileBufferSize)
		},
	}
)

type FileStat struct {
	Size       int64
	BirthTime  int64
	ModifyTime int64
	ChangeTime int64
	AccessTime int64
}

func Stat(path string) (*FileStat, error) {
	var stat unix.Statx_t
	err := unix.Statx(unix.AT_FDCWD, path, unix.AT_STATX_SYNC_AS_STAT, unix.STATX_BASIC_STATS|unix.STATX_BTIME, &stat)
	if err != nil {
		return nil, err
	}

	return fileStatFromStatx(stat), nil
}

// Filesystems without birth time use mtime as the explicit creation-age fallback.
func fileStatFromStatx(stat unix.Statx_t) *FileStat {
	birth := stat.Btime.Sec
	if stat.Mask&unix.STATX_BTIME == 0 {
		birth = stat.Mtime.Sec
	}
	return &FileStat{
		Size:       int64(stat.Size),
		BirthTime:  birth,
		ModifyTime: stat.Mtime.Sec,
		ChangeTime: stat.Ctime.Sec,
		AccessTime: stat.Atime.Sec,
	}
}

func Fingerprint(path string, stat *FileStat) (string, error) {
	if stat == nil {
		return "", errors.New("file stat is nil")
	}

	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("failed to open file %s: %w", path, err)
	}
	defer f.Close()

	return fingerprintReader(f, path, stat)
}

func fingerprintReader(reader io.ReadSeeker, path string, stat *FileStat) (string, error) {
	h := xxhash.New()
	if _, err := io.WriteString(h, path); err != nil {
		return "", fmt.Errorf("failed to write file path: %w", err)
	}
	if _, err := h.Write(fingerprintMetadata(stat)); err != nil {
		return "", fmt.Errorf("failed to write file metadata: %w", err)
	}

	buf := bufferPool.Get().([]byte)
	defer bufferPool.Put(buf)

	lastOffset := int64(-1)
	for _, offset := range fingerprintOffsets(stat.Size) {
		if offset == lastOffset {
			continue
		}
		lastOffset = offset
		if _, err := reader.Seek(offset, io.SeekStart); err != nil {
			return "", fmt.Errorf("seek fingerprint sample: %w", err)
		}
		sampleSize := int(min(int64(fingerprintSampleSize), stat.Size-offset))
		n, err := io.ReadFull(reader, buf[:sampleSize])
		if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
			return "", fmt.Errorf("read fingerprint sample: %w", err)
		}
		if _, err := h.Write(buf[:n]); err != nil {
			return "", fmt.Errorf("hash fingerprint sample: %w", err)
		}
	}

	return fmt.Sprintf("%016x", h.Sum64()), nil
}

func fingerprintOffsets(size int64) []int64 {
	if size <= fingerprintSampleSize {
		return []int64{0}
	}
	last := size - fingerprintSampleSize
	return []int64{0, last}
}

func fingerprintMetadata(stat *FileStat) []byte {
	buf := make([]byte, 0, 96)
	buf = appendIntField(buf, stat.Size)
	buf = appendIntField(buf, stat.BirthTime)
	buf = appendIntField(buf, stat.ModifyTime)
	buf = appendIntField(buf, stat.ChangeTime)
	return append(buf, '|')
}

func appendIntField(buf []byte, n int64) []byte {
	buf = append(buf, '|')
	return strconv.AppendInt(buf, n, 10)
}

func RelativePath(base, target string) (string, error) {
	return filepath.Rel(base, target)
}

func RemoveFile(paths ...string) error {
	for _, path := range paths {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("failed to remove file %s: %w", path, err)
		}
	}
	return nil
}
