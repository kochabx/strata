package postgres

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/kochabx/strata/internal/strata"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func identityQuery(db *gorm.DB, identity strata.ArchiveIdentity) *gorm.DB {
	return db.Where("machine_id = ? AND source_name = ? AND name = ? AND fingerprint = ?", identity.MachineID, identity.SourceName, identity.Name, identity.Fingerprint)
}

func (d *Repository) FindByIdentity(
	ctx context.Context,
	identity strata.ArchiveIdentity,
) (*strata.ArchiveReservation, error) {
	var record fileRecord
	err := identityQuery(d.db.WithContext(ctx), identity).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, strata.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return record.reservation(), nil
}

// Reserve holds a row lock only while claiming the lease, never during I/O.
func (d *Repository) Reserve(
	ctx context.Context,
	candidate *strata.File,
	expectedKey string,
) (*strata.ArchiveReservation, error) {
	if candidate == nil {
		return nil, strata.ErrInvalidInput
	}
	if err := candidate.Identity().Validate(); err != nil {
		return nil, err
	}
	if candidate.Object.Key == "" {
		return nil, strata.ErrInvalidInput
	}
	var result *strata.ArchiveReservation
	err := d.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		record := recordFromDomain(candidate)
		record.ID = 0
		record.State = strata.ArchivePending
		record.LeaseToken = ""
		record.LeaseUntil = time.Time{}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(record).Error; err != nil {
			return err
		}
		var current fileRecord
		if err := identityQuery(tx, candidate.Identity()).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&current).Error; err != nil {
			return err
		}
		if current.State == strata.ArchiveCommitted && (expectedKey == "" || current.Object.Key != expectedKey) {
			result = current.reservation()
			return nil
		}
		// Database time avoids host-clock skew between archiving processes.
		var now time.Time
		if err := tx.Raw("SELECT clock_timestamp()").Scan(&now).Error; err != nil {
			return err
		}
		if current.LeaseToken != "" && current.LeaseUntil.After(now) {
			return strata.ErrArchiveBusy
		}
		current.LeaseToken = uuid.NewV7().String()
		current.LeaseUntil = now.Add(strata.ArchiveLeaseDuration)
		if current.State != strata.ArchiveUploaded {
			current.State = strata.ArchivePending
			current.Metadata = record.Metadata
			current.DisplayGroup = record.DisplayGroup
			current.Object = record.Object
		}
		if err := tx.Save(&current).Error; err != nil {
			return err
		}
		result = current.reservation()
		return nil
	})
	return result, err
}

func (d *Repository) leased(ctx context.Context, id int64, token string) *gorm.DB {
	q := d.db.WithContext(ctx).Model(&fileRecord{}).Where("id = ? AND lease_token = ? AND state <> ?", id, token, strata.ArchiveCommitted)
	return q.Where("lease_until > clock_timestamp()")
}

func leaseResult(result *gorm.DB) error {
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return strata.ErrArchiveBusy
	}
	return nil
}

func (d *Repository) Renew(ctx context.Context, id int64, token string) error {
	result := d.leased(ctx, id, token).Update(
		"lease_until",
		gorm.Expr("clock_timestamp() + (? * interval '1 second')", strata.ArchiveLeaseDuration.Seconds()),
	)
	return leaseResult(result)
}

func (d *Repository) MarkUploaded(ctx context.Context, entry *strata.ArchiveReservation) error {
	if entry == nil || entry.Object.Size < 0 {
		return strata.ErrInvalidInput
	}
	return leaseResult(d.leased(ctx, entry.ID, entry.LeaseToken).
		Where("object_key = ? AND object_compressed = ?", entry.Object.Key, entry.Object.Compressed).
		Updates(map[string]any{
			"state":             strata.ArchiveUploaded,
			"object_key":        entry.Object.Key,
			"object_size":       entry.Object.Size,
			"object_compressed": entry.Object.Compressed,
			"object_seekable":   entry.Object.Seekable,
		}))
}

func (d *Repository) Commit(ctx context.Context, id int64, token string) error {
	return leaseResult(d.leased(ctx, id, token).
		Where("state = ?", strata.ArchiveUploaded).
		Updates(map[string]any{
			"state":               strata.ArchiveCommitted,
			"lease_token":         "",
			"lease_until":         nil,
			"object_availability": strata.ObjectAvailable,
			"object_checked_at":   gorm.Expr("clock_timestamp()"),
			"object_expires_at":   nil,
		}))
}

func (d *Repository) Release(ctx context.Context, id int64, token string) error {
	return d.db.WithContext(ctx).
		Model(&fileRecord{}).
		Where("id = ? AND lease_token = ? AND state <> ?", id, token, strata.ArchiveCommitted).
		Updates(map[string]any{"lease_token": "", "lease_until": nil}).Error
}
