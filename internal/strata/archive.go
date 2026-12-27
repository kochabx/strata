package strata

import (
	"fmt"
	"io"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// ArchiveTrigger identifies what initiated an archive run (audit/logging only).
type ArchiveTrigger string

const (
	TriggerManual       ArchiveTrigger = "manual"
	TriggerScheduled    ArchiveTrigger = "scheduled"
	TriggerDiskPressure ArchiveTrigger = "disk-pressure"
)

// ArchivePolicy defines the orthogonal runtime rules for one archive run.
// Its zero value matches ManualPolicy.
type ArchivePolicy struct {
	RequireCreationAge     bool
	RequireModificationAge bool

	Priority    int
	Preemptible bool

	StopAtWatermark bool
	SkipEmptyAudit  bool
}

// ManualPolicy returns the default policy for manual pushes.
func ManualPolicy() ArchivePolicy {
	return ArchivePolicy{}
}

// ScheduledPolicy returns the default policy for periodic scheduled pushes.
func ScheduledPolicy() ArchivePolicy {
	return ArchivePolicy{
		RequireCreationAge:     true,
		RequireModificationAge: true,
		Preemptible:            true,
		SkipEmptyAudit:         true,
	}
}

// DiskPressurePolicy returns the default policy for disk-pressure reclaim runs.
func DiskPressurePolicy() ArchivePolicy {
	return ArchivePolicy{
		RequireModificationAge: true,
		Priority:               10,
		StopAtWatermark:        true,
		SkipEmptyAudit:         true,
	}
}

// Archive lease timings are shared by the repository and upload transaction.
const (
	ArchiveLeaseDuration       = 2 * time.Minute
	ArchiveLeaseRenewInterval  = 30 * time.Second
	ArchiveLeaseRenewTimeout   = 10 * time.Second
	ArchiveLeaseReleaseTimeout = 5 * time.Second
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
	Bloom        []byte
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

// ObjectAvailability is a last-observed remote presence, independent of upload
// protocol and thaw status. Expired means missing after a previously observed expiry.
type ObjectAvailability string

const (
	ObjectUnknown   ObjectAvailability = "unknown"
	ObjectAvailable ObjectAvailability = "available"
	ObjectMissing   ObjectAvailability = "missing"
	ObjectExpired   ObjectAvailability = "expired"
)

type ObjectObservation struct {
	Availability ObjectAvailability
	CheckedAt    time.Time
	ExpiresAt    *time.Time
}

type ObjectMetadata struct {
	SourceName string
	Name       string
	Compressed bool
	// Size is the upload content length. Negative means the stream size is unknown.
	Size int64
}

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
	return path.Join(source, path.Dir(name), fingerprint+"."+path.Base(name)+suffix), nil
}

// SourceHandle owns the open source and its lock. Unchanged checks its snapshot.
type SourceHandle interface {
	io.ReadSeekCloser
	Unchanged() (bool, error)
}

type PreparedArchive struct {
	CompressionLevel *int
	OriginalFile     *SourceFile
	Entry            File
	ObjectKey        string
	Compressed       bool
	Delete           bool
	UploadStats      UploadStats
	Source           SourceHandle
}

type UploadStats struct {
	ReadBytes   int64
	UploadBytes int64
}

func (p *PreparedArchive) Close() error {
	if p.Source != nil {
		return p.Source.Close()
	}
	return nil
}
