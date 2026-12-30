//go:build iceflow_iceberg_interop

package duckdb_test

import (
	"path/filepath"
	"testing"

	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// TestExportMetadataScan writes a native Parquet file in reverse field-ID order at a bound local path.
// PyArrow checks its footer, and PyIceberg independently admits, renames and scans it before our exact-path reads.
func TestExportMetadataScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, dir := openIceberg(t), t.TempDir()
	path := filepath.Join(dir, "native' export.parquet")
	_, err := db.Exec(ctx, safe.NewSafe(`COPY (
		SELECT _if_f2 AS label, _if_f1 AS id FROM (VALUES (12, 'native'), (13, NULL)) AS t(_if_f1, _if_f2)
		ORDER BY _if_f1) TO (?) (FORMAT PARQUET, FIELD_IDS {label: 2, id: 1})`), path)
	if err != nil {
		t.Fatal(err)
	}
	roots := writeFixture(t, "export_fixture.py", dir)
	checkScans(t, db, []scanCase{
		{"Success: imported native export", roots.Old, safe.NewSafe("SELECT id, label, label IS NULL FROM iceberg_scan(?) ORDER BY id"),
			[][3]any{{int32(12), "native", false}, {int32(13), nil, true}}},
		{"Success: renamed native export with independent new file", roots.New,
			safe.NewSafe("SELECT id, renamed, renamed IS NULL FROM iceberg_scan(?) ORDER BY id"),
			[][3]any{{int32(12), "native", false}, {int32(13), nil, true}, {int32(14), "independent", false}}},
	})
}

// TestEvolvedMetadataScan checks native type and positional values from two exact metadata files.
// A dropped field's non-NULL value in a retained old file must neither populate nor satisfy a predicate on its replacement.
// Predicates on a promoted integer must compare both file generations using the full-width literal.
func TestEvolvedMetadataScan(t *testing.T) {
	t.Parallel()
	db := openIceberg(t)
	roots := writeFixture(t, "evolution_fixture.py", t.TempDir())
	tests := []scanCase{
		{"Success: old names and types", roots.Old, safe.NewSafe("SELECT replaced, id, label FROM iceberg_scan(?) ORDER BY id"),
			[][3]any{{"old ID", int32(1), "before"}}},
		{"Success: renamed and promoted field with distinct replacement ID", roots.New,
			safe.NewSafe("SELECT replaced, record_number, label FROM iceberg_scan(?) ORDER BY record_number"),
			[][3]any{{nil, int64(1), "before"}, {"new ID", int64(4294967300), "after"}}},
		{"Success: old INT32 row below full-width cutoff", roots.New,
			safe.NewSafe("SELECT replaced, record_number, label FROM iceberg_scan(?) WHERE record_number < 4294967297"),
			[][3]any{{nil, int64(1), "before"}}},
		{"Success: new INT64 row above the same cutoff", roots.New,
			safe.NewSafe("SELECT replaced, record_number, label FROM iceberg_scan(?) WHERE record_number >= 4294967297"),
			[][3]any{{"new ID", int64(4294967300), "after"}}},
		{"Success: replacement IS NULL selects the retained old row", roots.New,
			safe.NewSafe("SELECT replaced, record_number, label FROM iceberg_scan(?) WHERE replaced IS NULL"),
			[][3]any{{nil, int64(1), "before"}}},
		{"Success: equality selects the replacement value only", roots.New,
			safe.NewSafe("SELECT replaced, record_number, label FROM iceberg_scan(?) WHERE replaced = 'new ID'"),
			[][3]any{{"new ID", int64(4294967300), "after"}}},
		{"Success: equality cannot find a dropped field's physical value", roots.New,
			safe.NewSafe("SELECT replaced, record_number, label FROM iceberg_scan(?) WHERE replaced = 'old ID'"), nil},
	}
	checkScans(t, db, tests)
}

// TestCaseMetadataScan probes positional aliases against an independent oracle, not DuckDB's deduplicated names.
// Opposite NULLs in the old and new files distinguish predicates and grouped counts on the case-distinct fields after reordering.
func TestCaseMetadataScan(t *testing.T) {
	t.Parallel()
	db := openIceberg(t)
	roots := writeFixture(t, "case_fixture.py", t.TempDir())
	first := [3]any{"A lower", "A upper", "A suffix"}
	oldNull, newNull := [3]any{"C lower", nil, "C suffix"}, [3]any{nil, "D upper", "D suffix"}
	checkScans(t, db, []scanCase{
		{"Success: initial order", roots.Old,
			safe.NewSafe("SELECT _if_f1, _if_f2, _if_f3 FROM iceberg_scan(?) AS s(_if_f1, _if_f2, _if_f3) ORDER BY _if_f1"),
			[][3]any{first, oldNull}},
		{"Success: reordered case-distinct fields over retained and new files", roots.New,
			safe.NewSafe("SELECT _if_f1, _if_f2, _if_f3 FROM iceberg_scan(?) AS s(_if_f2, _if_f1, _if_f3) ORDER BY _if_f3"),
			[][3]any{first, {"B lower", "B upper", "B suffix"}, oldNull, newNull}},
		{"Success: NULL uppercase field selects the retained old row", roots.New,
			safe.NewSafe("SELECT _if_f1, _if_f2, _if_f3 FROM iceberg_scan(?) AS s(_if_f2, _if_f1, _if_f3) WHERE _if_f2 IS NULL"),
			[][3]any{oldNull}},
		{"Success: NULL lowercase field selects the new row", roots.New,
			safe.NewSafe("SELECT _if_f1, _if_f2, _if_f3 FROM iceberg_scan(?) AS s(_if_f2, _if_f1, _if_f3) WHERE _if_f1 IS NULL"),
			[][3]any{newNull}},
		{"Success: grouping by uppercase nullness counts each field by its original identity", roots.New,
			safe.NewSafe(`SELECT _if_f2 IS NULL, count(_if_f1), count(_if_f2) FROM iceberg_scan(?) AS s(_if_f2, _if_f1, _if_f3)
				GROUP BY _if_f2 IS NULL ORDER BY _if_f2 IS NULL`),
			[][3]any{{false, int64(2), int64(3)}, {true, int64(1), int64(0)}}},
	})
}

// scanCase pairs a trusted three-column query with the independently verified rows of one exact metadata file.
type scanCase struct {
	name, path string
	query      safe.Query
	rows       [][3]any
}

// checkScans compares the complete ordered native rows, their types and NULLs, then checks EOF and releases rows.
func checkScans(t *testing.T, db *sqldb.DB, tests []scanCase) {
	t.Helper()
	for _, test := range tests {
		rows, err := db.Query(t.Context(), test.query, test.path)
		if err != nil {
			t.Fatalf("%s: query: %v", test.name, err)
		}
		for i, want := range test.rows {
			var got [3]any
			if !rows.Next() {
				t.Fatalf("%s: missing row %d: %v, %v", test.name, i, rows.Err(), rows.Close())
			}
			if err := rows.Scan(&got[0], &got[1], &got[2]); err != nil || got != want {
				t.Fatalf("%s: row %d got %#v, want %#v: %v, %v", test.name, i, got, want, err, rows.Close())
			}
		}
		extra, readErr, closeErr := rows.Next(), rows.Err(), rows.Close()
		if extra || readErr != nil || closeErr != nil {
			t.Fatalf("%s: extra row %t, read %v, close %v", test.name, extra, readErr, closeErr)
		}
	}
}
