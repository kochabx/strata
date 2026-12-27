package postgres

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/kochabx/strata/internal/strata"
)

// Keep the state literal so PostgreSQL can use the committed-only partial indexes.
const committedArchiveSQL = "state = '" + string(strata.ArchiveCommitted) + "'"

// A row comparison lets PostgreSQL seek on both columns of the ordered index.
const archiveCursorSQL = "(meta_birth_time, id) < ($1, $2)"

type whereBuilder struct {
	clauses []string
	args    []any
}

func (w *whereBuilder) add(clause string, args ...any) {
	if len(args) == 0 {
		w.clauses = append(w.clauses, clause)
		return
	}
	// Replace $1, $2... placeholders with sequential positional args.
	var out strings.Builder
	out.Grow(len(clause) + 8)
	base := len(w.args)
	for i := 0; i < len(clause); i++ {
		if clause[i] == '$' && i+1 < len(clause) && clause[i+1] >= '1' && clause[i+1] <= '9' {
			j := i + 1
			n := 0
			for j < len(clause) && clause[j] >= '0' && clause[j] <= '9' {
				n = n*10 + int(clause[j]-'0')
				j++
			}
			fmt.Fprintf(&out, "$%d", base+n)
			i = j - 1
			continue
		}
		out.WriteByte(clause[i])
	}
	w.clauses = append(w.clauses, out.String())
	w.args = append(w.args, args...)
}

func (w *whereBuilder) sql() string {
	return strings.Join(w.clauses, " AND ")
}

func buildFilterWhere(c strata.Filter) (*whereBuilder, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	w := &whereBuilder{}
	w.add(committedArchiveSQL)
	if c.MachineID != "" {
		w.add("machine_id = $1", c.MachineID)
	}
	if c.SourceName != "" {
		w.add("source_name = $1", c.SourceName)
	}
	if c.DisplayGroup != "" {
		w.add("display_group = $1", c.DisplayGroup)
	}
	if c.Name != "" {
		w.add("name = $1", c.Name)
	}
	if c.Fingerprint != "" {
		w.add("fingerprint = $1", c.Fingerprint)
	}
	if c.Contains != "" {
		w.add(`name ILIKE $1 ESCAPE '\'`, "%"+escapeLikePattern(c.Contains)+"%")
	}
	if c.Pattern != "" {
		w.add("name ~ $1", c.Pattern)
	}
	if c.TimeRange.Start != 0 {
		w.add("GREATEST(meta_modify_time, meta_birth_time) >= $1", c.TimeRange.Start)
	}
	if c.TimeRange.End != 0 {
		w.add("meta_birth_time < $1", c.TimeRange.End)
	}
	return w, nil
}

// appendBloomWhere pushes 4-gram Bloom pruning into PostgreSQL while failing
// open for rows with a missing or differently sized filter.
func appendBloomWhere(w *whereBuilder, probes []strata.BloomProbe) {
	if len(probes) == 0 {
		return
	}
	var b strings.Builder
	args := make([]any, 0, len(probes)*2)
	b.WriteString("(bloom IS NULL OR octet_length(bloom) <> 4096 OR (")
	for i, p := range probes {
		if i > 0 {
			b.WriteString(" AND ")
		}
		fmt.Fprintf(&b, "(get_byte(bloom, $%d) & $%d) = $%d", i*2+1, i*2+2, i*2+2)
		args = append(args, p.Offset, int(p.Mask))
	}
	b.WriteString("))")
	w.add(b.String(), args...)
}

func (d *Repository) Query(ctx context.Context, criteria strata.Filter, page strata.PageRequest) (strata.Page, error) {
	if err := page.Validate(); err != nil {
		return strata.Page{}, err
	}
	w, err := buildFilterWhere(criteria)
	if err != nil {
		return strata.Page{}, err
	}
	if page.Cursor != "" {
		cursor, err := strata.DecodeCursor(page.Cursor)
		if err != nil {
			return strata.Page{}, err
		}
		if cursor != nil {
			w.add(archiveCursorSQL, cursor.BirthTime, cursor.ID)
		}
	}
	if len(page.BloomProbes) > 0 {
		appendBloomWhere(w, page.BloomProbes)
	}
	limit := page.EffectiveLimit()
	limitArg := len(w.args) + 1
	sql := fmt.Sprintf("SELECT %s FROM archives WHERE %s ORDER BY meta_birth_time DESC, id DESC LIMIT $%d",
		archiveColumnsNoBloom, w.sql(), limitArg)
	args := append(w.args, limit+1)

	rows, err := d.pool.Query(ctx, sql, args...)
	if err != nil {
		return strata.Page{}, queryError(ctx, err)
	}
	defer rows.Close()

	files := make([]*strata.File, 0, min(limit, 64))
	for rows.Next() {
		f, err := scanFile(rows)
		if err != nil {
			return strata.Page{}, queryError(ctx, err)
		}
		files = append(files, f)
	}
	if err := rows.Err(); err != nil {
		return strata.Page{}, queryError(ctx, err)
	}

	var nextCursor string
	if len(files) > limit {
		files = files[:limit]
		nextCursor = strata.EncodeCursor(files[len(files)-1])
	}
	return strata.Page{Files: files, NextCursor: nextCursor}, nil
}

// FindByID returns one committed archive.
func (d *Repository) FindByID(ctx context.Context, id int64) (*strata.File, error) {
	row := d.pool.QueryRow(ctx,
		`SELECT `+archiveColumnsNoBloom+` FROM archives WHERE id = $1 AND `+committedArchiveSQL,
		id,
	)
	f, err := scanFile(row)
	if err != nil {
		return nil, queryError(ctx, err)
	}
	return f, nil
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

// MatchingCopies finds committed copies that are also visible in the current query.
func (d *Repository) MatchingCopies(ctx context.Context, filter strata.Filter, keys []strata.ArchiveIdentity) (map[strata.ArchiveIdentity]bool, error) {
	found := make(map[strata.ArchiveIdentity]bool)
	if len(keys) == 0 {
		return found, nil
	}
	base, err := buildFilterWhere(filter)
	if err != nil {
		return nil, err
	}
	baseSQL := base.sql()
	argIdx := len(base.args)
	sql := fmt.Sprintf(
		`SELECT machine_id, source_name, name, fingerprint FROM archives
		 WHERE %s AND (machine_id, source_name, name, fingerprint) IN (
		     SELECT * FROM unnest($%d::text[], $%d::text[], $%d::text[], $%d::text[])
		 )`,
		baseSQL, argIdx+1, argIdx+2, argIdx+3, argIdx+4,
	)
	var batch pgx.Batch
	for chunk := range slices.Chunk(keys, 500) {
		machines := make([]string, len(chunk))
		sources := make([]string, len(chunk))
		names := make([]string, len(chunk))
		fps := make([]string, len(chunk))
		for i, key := range chunk {
			machines[i] = key.MachineID
			sources[i] = key.SourceName
			names[i] = key.Name
			fps[i] = key.Fingerprint
		}
		args := append(slices.Clone(base.args), machines, sources, names, fps)
		batch.Queue(sql, args...)
	}
	br := d.pool.SendBatch(ctx, &batch)
	defer br.Close()
	for range batch.Len() {
		rows, err := br.Query()
		if err != nil {
			return nil, queryError(ctx, err)
		}
		for rows.Next() {
			var id strata.ArchiveIdentity
			if err := rows.Scan(&id.MachineID, &id.SourceName, &id.Name, &id.Fingerprint); err != nil {
				rows.Close()
				return nil, queryError(ctx, err)
			}
			found[id] = true
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, queryError(ctx, err)
		}
		rows.Close()
	}
	return found, nil
}
