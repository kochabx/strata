package fs

import (
	"fmt"
	"os"

	"github.com/kochabx/strata/internal/strata"
	"golang.org/x/sys/unix"
)

// GetDiskUsage 获取指定路径的磁盘使用情况
func GetDiskUsage(path string) (*strata.DiskUsage, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return nil, fmt.Errorf("failed to get disk statistics: %w", err)
	}

	blockSize := uint64(stat.Bsize)
	totalBlocks := stat.Blocks
	freeBlocks := stat.Bfree
	availableBlocks := stat.Bavail
	usedBlocks := totalBlocks - freeBlocks

	totalBytes := totalBlocks * blockSize
	usedBytes := usedBlocks * blockSize
	freeBytes := freeBlocks * blockSize
	availableBytes := availableBlocks * blockSize

	var usedPercent float64
	usableBlocks := usedBlocks + availableBlocks
	if usableBlocks > 0 {
		usedPercent = float64(usedBlocks) / float64(usableBlocks) * 100
	}

	return &strata.DiskUsage{
		Path:        path,
		Total:       totalBytes,
		Used:        usedBytes,
		Free:        freeBytes,
		Available:   availableBytes,
		UsedPercent: usedPercent,
	}, nil
}

// AvailableDiskBytes reports space available to the current user on file's filesystem.
func AvailableDiskBytes(file *os.File) (uint64, error) {
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(file.Fd()), &stat); err != nil {
		return 0, err
	}
	return uint64(stat.Bavail) * uint64(stat.Bsize), nil
}
