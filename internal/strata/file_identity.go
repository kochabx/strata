package strata

import (
	"fmt"
	"path/filepath"
	"strings"
)

// FileIdentity groups versions across producer machines. MachineID deliberately
// remains outside this logical identity; archive idempotency is producer-scoped.
type FileIdentity struct {
	SourceName string
	Name       string
}

func (e File) FileIdentity() FileIdentity {
	return FileIdentity{SourceName: e.SourceName, Name: e.Name}
}

func ValidateArchivePath(name string) error {
	invalid := name == "" || name == "." || len(name) > 1024 ||
		!filepath.IsLocal(name) ||
		strings.Contains(name, `\`) ||
		filepath.ToSlash(filepath.Clean(name)) != name
	if invalid {
		return fmt.Errorf("%w: invalid archive relative path", ErrInvalidInput)
	}
	return nil
}
