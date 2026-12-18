package restore

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/kochabx/strata/internal/strata"
)

// Object keys are opaque storage addresses and never determine local names.
func restorePath(entry *strata.File, mode Mode, decompress bool) (string, error) {
	if err := strata.ValidateArchivePath(entry.Name); err != nil {
		return "", err
	}
	if entry.SourceName != "" {
		if err := strata.ValidateSourceName(entry.SourceName); err != nil {
			return "", err
		}
	}
	name := filepath.Join(entry.SourceName, entry.Name)
	if mode == ModeLatest && !decompress && entry.Object.Compressed {
		name += ".zst"
	}
	if !filepath.IsLocal(name) || strings.Contains(name, "\\") {
		return "", fmt.Errorf("%w: unsafe restore path", strata.ErrInvalidInput)
	}
	return name, nil
}
