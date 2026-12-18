package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kochabx/strata/internal/strata"
	"gorm.io/gorm"
)

func (d *Repository) Query(ctx context.Context, criteria strata.Filter, page strata.PageRequest) (strata.Page, error) {
	if err := page.Validate(); err != nil {
		return strata.Page{}, err
	}
	q, err := d.filtered(ctx, criteria)
	if err != nil {
		return strata.Page{}, err
	}
	cursor, _ := strata.DecodeCursor(page.Cursor)
	if cursor != nil {
		q = q.Where("(meta_birth_time < ? OR (meta_birth_time = ? AND id < ?))", cursor.BirthTime, cursor.BirthTime, cursor.ID)
	}
	var records []fileRecord
	limit := page.EffectiveLimit()
	if err := q.Order("meta_birth_time DESC").Order("id DESC").Limit(limit + 1).Find(&records).Error; err != nil {
		return strata.Page{}, queryError(ctx, err)
	}
	result := strata.Page{Files: make([]*strata.File, 0, min(len(records), limit))}
	more := len(records) > limit
	if more {
		records = records[:limit]
	}
	for _, r := range records {
		result.Files = append(result.Files, r.domain())
	}
	if more {
		result.NextCursor = strata.EncodeCursor(result.Files[len(result.Files)-1])
	}
	return result, nil
}

// Keep the state literal so PostgreSQL can use the committed-only indexes.
const committedArchiveSQL = "state = '" + string(strata.ArchiveCommitted) + "' AND deleted_at = 0"

// FindByID returns one committed archive.
func (d *Repository) FindByID(ctx context.Context, id int64) (*strata.File, error) {
	var record fileRecord
	err := d.db.WithContext(ctx).Where("id = ? AND "+committedArchiveSQL, id).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, strata.ErrNotFound
	}
	if err != nil {
		return nil, queryError(ctx, err)
	}
	return record.domain(), nil
}

func (d *Repository) filtered(ctx context.Context, c strata.Filter) (*gorm.DB, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	q := d.db.WithContext(ctx).Model(&fileRecord{}).Where(committedArchiveSQL)
	if c.MachineID != "" {
		q = q.Where("machine_id = ?", c.MachineID)
	}
	if c.SourceName != "" {
		q = q.Where("source_name = ?", c.SourceName)
	}
	if c.DisplayGroup != "" {
		q = q.Where("display_group = ?", c.DisplayGroup)
	}
	if c.Name != "" {
		q = q.Where("name = ?", c.Name)
	}
	if c.Fingerprint != "" {
		q = q.Where("fingerprint = ?", c.Fingerprint)
	}
	if c.Contains != "" {
		q = q.Where(`name ILIKE ? ESCAPE '\'`, "%"+escapeLikePattern(c.Contains)+"%")
	}
	if c.Pattern != "" {
		q = q.Where("name ~ ?", c.Pattern)
	}
	// A file matches when its creation-to-last-write span overlaps the range.
	if c.TimeRange.Start != 0 {
		q = q.Where("GREATEST(meta_modify_time, meta_birth_time) >= ?", c.TimeRange.Start)
	}
	if c.TimeRange.End != 0 {
		q = q.Where("meta_birth_time < ?", c.TimeRange.End)
	}
	return q, nil
}

func escapeLikePattern(pattern string) string {
	var builder strings.Builder
	builder.Grow(len(pattern))
	for _, r := range pattern {
		switch r {
		case '\\', '%', '_':
			builder.WriteByte('\\')
		}
		builder.WriteRune(r)
	}
	return builder.String()
}

func queryError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "2201B" {
		return fmt.Errorf("%w: invalid regular expression", strata.ErrInvalidInput)
	}
	return err
}

// LatestSizes reads the newest committed size for each requested identity.
func (d *Repository) LatestSizes(ctx context.Context, keys []strata.FileKey) (map[strata.FileKey]int64, error) {
	sizes := make(map[strata.FileKey]int64, len(keys))
	for batch := range slices.Chunk(keys, 500) {
		identities := make([][]any, 0, len(batch))
		for _, key := range batch {
			identities = append(identities, []any{key.MachineID, key.Source, key.Name})
		}
		var rows []struct {
			MachineID  string
			SourceName string
			Name       string
			Size       int64
		}
		q, err := d.filtered(ctx, strata.Filter{})
		if err != nil {
			return nil, err
		}
		err = q.Select("DISTINCT ON (machine_id, source_name, name) machine_id, source_name, name, meta_size AS size").
			Where("(machine_id, source_name, name) IN ?", identities).
			Order("machine_id, source_name, name, meta_birth_time DESC, id DESC").Find(&rows).Error
		if err != nil {
			return nil, queryError(ctx, err)
		}
		for _, row := range rows {
			sizes[strata.FileKey{MachineID: row.MachineID, Source: row.SourceName, Name: row.Name}] = row.Size
		}
	}
	return sizes, nil
}
