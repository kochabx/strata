package postgres

import (
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// fileRecord is the persistence representation of an archived file. Database
// annotations deliberately stay outside the strata model.
type fileRecord struct {
	DisplayGroup string
	ID           int64  `gorm:"primaryKey;autoIncrement"`
	MachineID    string `gorm:"column:machine_id"`
	SourceName   string
	Name         string
	Fingerprint  string
	Metadata     metadataRecord `gorm:"embedded;embeddedPrefix:meta_"`
	Object       objectRecord   `gorm:"embedded;embeddedPrefix:object_"`
	CreatedAt    int64
	UpdatedAt    int64
	State        strata.ArchiveState
	LeaseToken   string
	LeaseUntil   time.Time
	DeletedAt    int64
}

type metadataRecord struct {
	ModifyTime int64
	Size       int64
	BirthTime  int64
	ChangeTime int64
	AccessTime int64
}

type objectRecord struct {
	Availability strata.ObjectAvailability `gorm:"default:unknown"`
	CheckedAt    *time.Time
	ExpiresAt    *time.Time
	Key          string
	Size         int64
	Compressed   bool
	Seekable     bool
}

func (fileRecord) TableName() string { return "archives" }

func recordFromDomain(file *strata.File) *fileRecord {
	if file == nil {
		return nil
	}
	return &fileRecord{
		ID:           file.ID,
		MachineID:    file.MachineID,
		SourceName:   file.SourceName,
		DisplayGroup: file.DisplayGroup,
		Name:         file.Name,
		Fingerprint:  file.Fingerprint,
		Metadata: metadataRecord{
			Size:       file.Metadata.Size,
			BirthTime:  file.Metadata.BirthTime,
			ModifyTime: file.Metadata.ModifyTime,
			ChangeTime: file.Metadata.ChangeTime,
			AccessTime: file.Metadata.AccessTime,
		},
		Object: objectRecord{
			Availability: strata.ObjectUnknown,
			CheckedAt:    file.Object.CheckedAt,
			ExpiresAt:    file.Object.ExpiresAt,
			Key:          file.Object.Key,
			Size:         file.Object.Size,
			Compressed:   file.Object.Compressed,
			Seekable:     file.Object.Seekable,
		},
		CreatedAt: file.CreatedAt,
		UpdatedAt: file.UpdatedAt,
		DeletedAt: file.DeletedAt,
	}
}

func (r *fileRecord) domain() *strata.File {
	if r == nil {
		return nil
	}
	return &strata.File{
		ID:           r.ID,
		MachineID:    r.MachineID,
		SourceName:   r.SourceName,
		DisplayGroup: r.DisplayGroup,
		Name:         r.Name,
		Fingerprint:  r.Fingerprint,
		Metadata: strata.FileMetadata{
			Size:       r.Metadata.Size,
			BirthTime:  r.Metadata.BirthTime,
			ModifyTime: r.Metadata.ModifyTime,
			ChangeTime: r.Metadata.ChangeTime,
			AccessTime: r.Metadata.AccessTime,
		},
		Object: strata.ArchivedObject{
			Availability: r.Object.Availability,
			CheckedAt:    r.Object.CheckedAt,
			ExpiresAt:    r.Object.ExpiresAt,
			Key:          r.Object.Key,
			Size:         r.Object.Size,
			Compressed:   r.Object.Compressed,
			Seekable:     r.Object.Seekable,
		},
		CreatedAt: r.CreatedAt,
		UpdatedAt: r.UpdatedAt,
		DeletedAt: r.DeletedAt,
	}
}

func (r *fileRecord) reservation() *strata.ArchiveReservation {
	return &strata.ArchiveReservation{
		File:       *r.domain(),
		State:      r.State,
		LeaseToken: r.LeaseToken,
		LeaseUntil: r.LeaseUntil,
	}
}
