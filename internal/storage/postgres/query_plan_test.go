package postgres

import (
	"strings"
	"testing"

	"github.com/kochabx/strata/internal/strata"
)

func TestArchiveCursorPlan(t *testing.T) {
	repo := testRepository(t)
	pool := repo.pool
	if _, err := pool.Exec(t.Context(), `INSERT INTO archives
 (machine_id,source_name,name,fingerprint,meta_size,meta_birth_time,meta_modify_time,meta_change_time,meta_access_time,
 object_key,object_size,state,created_at,updated_at)
 SELECT 'agent','logs','app.log','fp-'||i,1024,i/10,i/10,0,0,'object-'||i,1024,'committed',0,0
 FROM generate_series(1,200000) AS i`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "ANALYZE archives"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, predicate string }{
		{"disjunction", "(meta_birth_time < 1000 OR (meta_birth_time = 1000 AND id < 10004))"},
		{"row-comparison", archiveCursorSQL},
	} {
		var args []any
		if tc.name == "row-comparison" {
			args = []any{1000, 10004}
		}
		rows, err := pool.Query(t.Context(), "EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM archives WHERE "+committedArchiveSQL+
			" AND source_name = 'logs' AND meta_birth_time < 20001 AND "+tc.predicate+
			" ORDER BY meta_birth_time DESC,id DESC LIMIT 101", args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			plan = append(plan, line)
		}
		rows.Close()
		joined := strings.Join(plan, "\n")
		t.Logf("%s\n%s", tc.name, joined)
		if tc.name == "row-comparison" && (!strings.Contains(joined, "Index Cond:") || !strings.Contains(joined, "ROW(meta_birth_time, id)")) {
			t.Fatalf("archive cursor did not use the composite index: %s", joined)
		}
	}
	cursor := strata.EncodeCursor(&strata.File{ID: 10004, Metadata: strata.FileMetadata{BirthTime: 1000}})
	page, err := repo.Query(t.Context(), strata.Filter{SourceName: "logs"}, strata.PageRequest{Cursor: cursor, Limit: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Files) != 4 || page.Files[0].ID != 10003 || page.Files[3].ID != 10000 {
		t.Fatalf("page did not preserve ordering within a tied timestamp: %+v", page)
	}
}

func TestWalkObjectKeysPlan(t *testing.T) {
	repo := testRepository(t)
	pool := repo.pool
	if _, err := pool.Exec(t.Context(), `INSERT INTO archives
 (machine_id,source_name,name,fingerprint,meta_size,meta_birth_time,meta_modify_time,meta_change_time,meta_access_time,
 object_key,object_size,state,created_at,updated_at)
 SELECT 'agent','logs','app.log','fp-'||i,1024,i,i,0,0,'logs/2026/'||lpad(i::text, 6, '0'),1024,'committed',0,0
 FROM generate_series(1,50000) AS i`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "ANALYZE archives"); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(t.Context(), `EXPLAIN (ANALYZE, BUFFERS)
		SELECT id, object_key FROM archives
		WHERE object_key <> '' AND object_key COLLATE "C" LIKE $1 ESCAPE '\' AND id <= $2
		AND (object_key COLLATE "C", id) > ($3::text COLLATE "C", $4)
		ORDER BY object_key COLLATE "C", id LIMIT $5`,
		"logs/2026/%", 50000, "logs/2026/010000", 10000, 256)
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	rows.Close()
	joined := strings.Join(plan, "\n")
	t.Logf("walk object keys plan\n%s", joined)
	if !strings.Contains(joined, "idx_archives_object_key") {
		t.Fatalf("WalkObjectKeys did not use idx_archives_object_key: %s", joined)
	}
}
