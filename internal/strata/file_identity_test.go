package strata

import (
	"errors"
	"testing"
)

func TestLogicalFileIdentityAggregatesMachines(t *testing.T) {
	first := File{MachineID: "host-a", SourceName: "global", Name: "path/file", Fingerprint: "fp"}
	second := first
	second.MachineID = "host-b"
	if first.FileIdentity() != second.FileIdentity() {
		t.Fatal("logical file split by producer")
	}
	if first.Identity() == second.Identity() {
		t.Fatal("producer idempotency identities collapsed")
	}
}

func TestArchivePathRejectsAmbiguousAliases(t *testing.T) {
	for _, name := range []string{"", ".", "../escape", "dir/../file", "dir//file", "dir/./file"} {
		if err := ValidateArchivePath(name); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("invalid relative path %q accepted: %v", name, err)
		}
	}
	if err := ValidateArchivePath("dir/file"); err != nil {
		t.Fatal(err)
	}
}
