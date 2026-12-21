package strata

import "fmt"

// DiskUsage describes the capacity of the filesystem holding a path.
type DiskUsage struct {
	Path        string  // filesystem path
	Total       uint64  // total capacity in bytes
	Used        uint64  // used bytes
	Free        uint64  // free bytes including reserved blocks
	Available   uint64  // available bytes for unprivileged users
	UsedPercent float64 // used percentage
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
