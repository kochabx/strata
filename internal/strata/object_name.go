package strata

import (
	"fmt"
	"path"
	"strings"
)

func BuildObjectName(source, name, fingerprint string, compressed bool) (string, error) {
	if source == "" {
		return "", fmt.Errorf("object source is empty")
	}
	if name == "" {
		return "", fmt.Errorf("object name is empty")
	}
	if fingerprint == "" {
		return "", fmt.Errorf("object fingerprint is empty")
	}

	suffix := ""
	if compressed {
		suffix = ".zst"
	}

	if err := ValidateSourceName(source); err != nil {
		return "", err
	}
	if err := ValidateArchivePath(name); err != nil {
		return "", err
	}
	if strings.ContainsAny(fingerprint, "/\\") || len(fingerprint) > 64 {
		return "", fmt.Errorf("%w: invalid fingerprint", ErrInvalidInput)
	}
	key := path.Join(source, path.Dir(name), fingerprint+"."+path.Base(name)+suffix)
	return key, nil
}
