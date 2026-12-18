package strata

import (
	"fmt"
	"time"
)

type File struct {
	DisplayGroup string
	ID           int64
	MachineID    string
	SourceName   string
	Name         string
	Fingerprint  string
	Metadata     FileMetadata
	Object       ArchivedObject
	CreatedAt    int64
	UpdatedAt    int64
	DeletedAt    int64
}

type FileMetadata struct {
	Size       int64
	BirthTime  int64
	ModifyTime int64
	ChangeTime int64
	AccessTime int64
}

type ArchivedObject struct {
	Availability ObjectAvailability
	CheckedAt    *time.Time
	ExpiresAt    *time.Time
	Key          string
	Size         int64
	Compressed   bool
	// Seekable objects are framed zstd with a trailing seek table and line index.
	Seekable bool
}

// SourceFile describes a local candidate; it is never persisted as an archive.
type SourceFile struct {
	DisplayGroup string
	MachineID    string
	SourceName   string
	Name         string
	SourcePath   string
	Metadata     FileMetadata
}

type ArchiveState string

const (
	ArchivePending   ArchiveState = "pending"
	ArchiveUploaded  ArchiveState = "uploaded"
	ArchiveCommitted ArchiveState = "committed"
)

// ArchiveIdentity is a producer-scoped snapshot idempotency key, not the
// cross-machine logical identity used for queries and restores.
type ArchiveIdentity struct {
	MachineID   string
	SourceName  string
	Name        string
	Fingerprint string
}

func (e File) Identity() ArchiveIdentity {
	return ArchiveIdentity{e.MachineID, e.SourceName, e.Name, e.Fingerprint}
}

func (identity ArchiveIdentity) Validate() error {
	if identity.MachineID == "" || len(identity.MachineID) > 128 {
		return fmt.Errorf("%w: invalid machine identity", ErrInvalidInput)
	}
	_, err := BuildObjectName(identity.SourceName, identity.Name, identity.Fingerprint, false)
	return err
}

// ArchiveReservation carries upload-control state; query results never expose it.
type ArchiveReservation struct {
	File
	State      ArchiveState
	LeaseToken string
	LeaseUntil time.Time
}
