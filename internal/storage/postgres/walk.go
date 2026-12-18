package postgres

import (
	"context"
	"errors"
	"iter"

	"github.com/kochabx/strata/internal/strata"
	"gorm.io/gorm"
)

// Files iterates committed archives matching the filter in (source, name,
// birth time, id) order; breaking out of the loop stops the query.
func (d *Repository) Files(ctx context.Context, filter strata.Filter) iter.Seq2[*strata.File, error] {
	return walkSeq(ctx, filter, d.Walk)
}

// LatestFiles iterates the newest committed version of each logical file.
func (d *Repository) LatestFiles(ctx context.Context, filter strata.Filter) iter.Seq2[*strata.File, error] {
	return walkSeq(ctx, filter, d.WalkLatest)
}

var errStopWalk = errors.New("stop walk")

func walkSeq(
	ctx context.Context,
	filter strata.Filter,
	walk func(context.Context, strata.Filter, func(*strata.File) error) error,
) iter.Seq2[*strata.File, error] {
	return func(yield func(*strata.File, error) bool) {
		err := walk(ctx, filter, func(file *strata.File) error {
			if !yield(file, nil) {
				return errStopWalk
			}
			return nil
		})
		if err != nil && !errors.Is(err, errStopWalk) {
			yield(nil, err)
		}
	}
}

// Walk releases its database connection before invoking slow consumers. A fixed
// ID upper bound excludes new inserts; concurrent repairs are not a snapshot.
func (d *Repository) Walk(ctx context.Context, criteria strata.Filter, visit func(*strata.File) error) error {
	q, err := d.filtered(ctx, criteria)
	if err != nil {
		return err
	}
	var upper int64
	if err := q.Select("COALESCE(MAX(id),0)").Scan(&upper).Error; err != nil {
		return queryError(ctx, err)
	}
	if upper == 0 {
		return nil
	}
	const batchSize = 128
	var last *fileRecord
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		q, err := d.filtered(ctx, criteria)
		if err != nil {
			return err
		}
		q = q.Where("id <= ?", upper)
		if last != nil {
			q = q.Where("(source_name,name,meta_birth_time,id) > (?,?,?,?)", last.SourceName, last.Name, last.Metadata.BirthTime, last.ID)
		}
		var batch []fileRecord
		page := q.Order("source_name").Order("name").Order("meta_birth_time").Order("id").Limit(batchSize)
		if err := page.Find(&batch).Error; err != nil {
			return queryError(ctx, err)
		}
		for i := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(batch[i].domain()); err != nil {
				return err
			}
		}
		if len(batch) < batchSize {
			return nil
		}
		copy := batch[len(batch)-1]
		last = &copy
	}
}

// WalkLatest selects the maximum committed ID within the filter for each logical
// file. Group-key pagination releases connections before invoking consumers.
func (d *Repository) WalkLatest(ctx context.Context, criteria strata.Filter, visit func(*strata.File) error) error {
	q, err := d.filtered(ctx, criteria)
	if err != nil {
		return err
	}
	var upper int64
	if err := q.Select("COALESCE(MAX(id),0)").Scan(&upper).Error; err != nil {
		return queryError(ctx, err)
	}
	const batchSize = 128
	var last *fileRecord
	for upper > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		q, err := d.filtered(ctx, criteria)
		if err != nil {
			return err
		}
		q = q.Where("id <= ?", upper)
		if last != nil {
			q = q.Where("(source_name,name) > (?,?)", last.SourceName, last.Name)
		}
		var batch []fileRecord
		latest := q.Select("DISTINCT ON (source_name,name) *").
			Order("source_name").Order("name").Order("id DESC").
			Limit(batchSize)
		if err := latest.Find(&batch).Error; err != nil {
			return queryError(ctx, err)
		}
		for i := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(batch[i].domain()); err != nil {
				return err
			}
		}
		if len(batch) < batchSize {
			return nil
		}
		copy := batch[len(batch)-1]
		last = &copy
	}
	return nil
}

// WalkObjectKeys releases each batch before visiting keys. Pending references are
// included; an initial ID bound excludes new inserts, but repairs are not a snapshot.
func (d *Repository) WalkObjectKeys(ctx context.Context, prefix string, visit func(string) error) error {
	base := func() *gorm.DB {
		q := d.db.WithContext(ctx).Model(&fileRecord{}).Where("object_key <> ''")
		if prefix != "" {
			q = q.Where(`object_key LIKE ? ESCAPE '\'`, escapeLikePattern(prefix)+"%")
		}
		return q
	}
	var upper int64
	if err := base().Select("COALESCE(MAX(id),0)").Scan(&upper).Error; err != nil {
		return queryError(ctx, err)
	}
	const batchSize = 256
	var after int64
	for after < upper {
		if err := ctx.Err(); err != nil {
			return err
		}
		var batch []struct {
			ID        int64
			ObjectKey string
		}
		if err := base().Select("id, object_key").Where("id > ? AND id <= ?", after, upper).Order("id").Limit(batchSize).Find(&batch).Error; err != nil {
			return err
		}
		for _, row := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(row.ObjectKey); err != nil {
				return err
			}
			after = row.ID
		}
		if len(batch) < batchSize {
			return nil
		}
	}
	return nil
}
