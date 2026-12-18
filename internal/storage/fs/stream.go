package fs

import "github.com/kochabx/strata/internal/strata"

// NewLockedFile binds a scanner lock to the stream item's ownership.
func NewLockedFile(file *strata.SourceFile, locker *FileLocker, path string) *strata.LockedFile {
	if locker == nil {
		return strata.NewUnlockedFile(file)
	}
	return strata.NewLockedFile(file, func() { locker.Unlock(path) })
}
