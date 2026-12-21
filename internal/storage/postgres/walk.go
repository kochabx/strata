package postgres

import (
	"context"
	"fmt"
	"slices"

	"github.com/kochabx/strata/internal/strata"
)

// Walk releases its database connection before invoking slow consumers. A fixed
// ID upper bound excludes new inserts; concurrent repairs are not a snapshot.
func (d *Repository) Walk(ctx context.Context, criteria strata.Filter, visit func(*strata.File) error) error {
	base, err := buildFilterWhere(criteria)
	if err != nil {
		return err
	}
	var upper int64
	if err := d.pool.QueryRow(ctx, "SELECT COALESCE(MAX(id), 0) FROM archives WHERE "+committedArchiveSQL).Scan(&upper); err != nil {
		return queryError(ctx, err)
	}
	if upper == 0 {
		return nil
	}
	const batchSize = 128
	var last *strata.File
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		w := &whereBuilder{
			clauses: slices.Clone(base.clauses),
			args:    slices.Clone(base.args),
		}
		w.add("id <= $1", upper)
		if last != nil {
			w.add("(source_name, name, meta_birth_time, id) > ($1, $2, $3, $4)", last.SourceName, last.Name, last.Metadata.BirthTime, last.ID)
		}
		limitArg := len(w.args) + 1
		sql := fmt.Sprintf("SELECT %s FROM archives WHERE %s ORDER BY source_name, name, meta_birth_time, id LIMIT $%d",
			archiveColumns, w.sql(), limitArg)
		args := append(w.args, batchSize)

		rows, err := d.pool.Query(ctx, sql, args...)
		if err != nil {
			return queryError(ctx, err)
		}
		batch := make([]*strata.File, 0, batchSize)
		for rows.Next() {
			f, err := scanFile(rows)
			if err != nil {
				rows.Close()
				return queryError(ctx, err)
			}
			batch = append(batch, f)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return queryError(ctx, err)
		}
		rows.Close()

		for _, f := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(f); err != nil {
				return err
			}
		}
		if len(batch) < batchSize {
			return nil
		}
		last = batch[len(batch)-1]
	}
}

// WalkLatest selects the maximum committed ID within the filter for each logical
// file. Group-key pagination releases connections before invoking consumers.
func (d *Repository) WalkLatest(ctx context.Context, criteria strata.Filter, visit func(*strata.File) error) error {
	base, err := buildFilterWhere(criteria)
	if err != nil {
		return err
	}
	var upper int64
	if err := d.pool.QueryRow(ctx, "SELECT COALESCE(MAX(id), 0) FROM archives WHERE "+committedArchiveSQL).Scan(&upper); err != nil {
		return queryError(ctx, err)
	}
	if upper == 0 {
		return nil
	}
	const batchSize = 128
	var last *strata.File
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		w := &whereBuilder{
			clauses: slices.Clone(base.clauses),
			args:    slices.Clone(base.args),
		}
		w.add("id <= $1", upper)
		if last != nil {
			w.add("(source_name, name) > ($1, $2)", last.SourceName, last.Name)
		}
		limitArg := len(w.args) + 1
		sql := fmt.Sprintf("SELECT DISTINCT ON (source_name, name) %s FROM archives WHERE %s ORDER BY source_name, name, id DESC LIMIT $%d",
			archiveColumns, w.sql(), limitArg)
		args := append(w.args, batchSize)

		rows, err := d.pool.Query(ctx, sql, args...)
		if err != nil {
			return queryError(ctx, err)
		}
		batch := make([]*strata.File, 0, batchSize)
		for rows.Next() {
			f, err := scanFile(rows)
			if err != nil {
				rows.Close()
				return queryError(ctx, err)
			}
			batch = append(batch, f)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return queryError(ctx, err)
		}
		rows.Close()

		for _, f := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(f); err != nil {
				return err
			}
		}
		if len(batch) < batchSize {
			return nil
		}
		last = batch[len(batch)-1]
	}
}

// WalkObjectKeys releases each batch before visiting keys using (object_key, id)
// keyset pagination aligned with idx_archives_object_key.
func (d *Repository) WalkObjectKeys(ctx context.Context, prefix string, visit func(string) error) error {
	var upper int64
	if err := d.pool.QueryRow(ctx, "SELECT COALESCE(MAX(id), 0) FROM archives").Scan(&upper); err != nil {
		return queryError(ctx, err)
	}
	if upper == 0 {
		return nil
	}
	const batchSize = 256
	var lastKey string
	var lastID int64
	hasCursor := false
	likePattern := escapeLikePattern(prefix) + "%"

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var (
			sql  string
			args []any
		)
		if prefix != "" {
			if !hasCursor {
				sql = `SELECT id, object_key FROM archives WHERE object_key <> '' AND object_key LIKE $1 ESCAPE '\' AND id <= $2 ORDER BY object_key, id LIMIT $3`
				args = []any{likePattern, upper, batchSize}
			} else {
				sql = `SELECT id, object_key FROM archives WHERE object_key <> '' AND object_key LIKE $1 ESCAPE '\' AND id <= $2 AND (object_key, id) > ($3, $4) ORDER BY object_key, id LIMIT $5`
				args = []any{likePattern, upper, lastKey, lastID, batchSize}
			}
		} else {
			if !hasCursor {
				sql = `SELECT id, object_key FROM archives WHERE object_key <> '' AND id <= $1 ORDER BY object_key, id LIMIT $2`
				args = []any{upper, batchSize}
			} else {
				sql = `SELECT id, object_key FROM archives WHERE object_key <> '' AND id <= $1 AND (object_key, id) > ($2, $3) ORDER BY object_key, id LIMIT $4`
				args = []any{upper, lastKey, lastID, batchSize}
			}
		}

		rows, err := d.pool.Query(ctx, sql, args...)
		if err != nil {
			return queryError(ctx, err)
		}
		type keyRow struct {
			id  int64
			key string
		}
		batch := make([]keyRow, 0, batchSize)
		for rows.Next() {
			var r keyRow
			if err := rows.Scan(&r.id, &r.key); err != nil {
				rows.Close()
				return queryError(ctx, err)
			}
			batch = append(batch, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return queryError(ctx, err)
		}
		rows.Close()

		for _, row := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(row.key); err != nil {
				return err
			}
			lastKey = row.key
			lastID = row.id
			hasCursor = true
		}
		if len(batch) < batchSize {
			return nil
		}
	}
}
