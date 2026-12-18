package strata

import "fmt"

// DiskUsage describes the capacity of the filesystem holding a path.
type DiskUsage struct {
	Path        string  // 路径
	Total       uint64  // 总大小
	Used        uint64  // 已使用
	Free        uint64  // 文件系统剩余空间，包含保留块
	Available   uint64  // 当前用户可用空间
	UsedPercent float64 // 使用率
}

// DiskUsageReader reports the disk usage of the filesystem holding a path.
type DiskUsageReader func(path string) (*DiskUsage, error)

// FormatSize renders a byte count with binary units, e.g. "1.5 MB".
func FormatSize(size int64) string {
	const unit = 1024
	if size < unit {
		return fmt.Sprintf("%d B", size)
	}
	div, exp := int64(unit), 0
	for n := size / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(size)/float64(div), "KMGTPE"[exp])
}
