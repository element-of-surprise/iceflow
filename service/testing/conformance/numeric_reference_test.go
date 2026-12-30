//go:build iceflow_pg_restart

package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/isset"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestReferenceNumericResults distinguishes a numeric column's typmod from its aggregate's unconstrained result.
// It reads server text through the reference runner, including special values, fractional zeros and SQL NULL.
func TestReferenceNumericResults(t *testing.T) {
	t.Parallel()
	const sql = `SELECT x::numeric(8,4) AS v, max(x::numeric(8,4)) OVER () AS v, y AS v
		FROM (VALUES (1, 1.23::numeric, 123456789012345678901234567890123456789.00001::numeric),
			(2, NULL, 'Infinity'), (3, NULL, '-Infinity'), (4, NULL, 'NaN'), (5, NULL, NULL)) t(i,x,y)
		ORDER BY i`
	text := func(s string) isset.String { return isset.String{}.Set(s) }
	var null isset.String
	want := queryResult{Columns: []column{{"v", "numeric(8,4)"}, {"v", "numeric"}, {"v", "numeric"}},
		Rows: [][]isset.String{
			{text("1.2300"), text("1.2300"), text("123456789012345678901234567890123456789.00001")},
			{null, text("1.2300"), text("Infinity")}, {null, text("1.2300"), text("-Infinity")},
			{null, text("1.2300"), text("NaN")}, {null, text("1.2300"), null},
		}}
	checkTypedResult(t, sql, want)
}

// TestReferenceNumericScales preserves a negative declared scale and a scale greater than precision, even when
// the server's text alone cannot identify the type. Ties on either side of zero round away from zero.
func TestReferenceNumericScales(t *testing.T) {
	t.Parallel()
	const sql = `SELECT x::numeric(2,-3) AS v, y::numeric(2,4) AS v
		FROM (VALUES (1, 1500, .00125), (2, -1500, -.00125), (3, 499, .00004), (4, NULL, NULL)) t(i,x,y)
		ORDER BY i`
	text := isset.String{}.Set
	var null isset.String
	checkTypedResult(t, sql, queryResult{
		Columns: []column{{"v", "numeric(2,-3)"}, {"v", "numeric(2,4)"}},
		Rows:    [][]isset.String{{text("2000"), text("0.0013")}, {text("-2000"), text("-0.0013")}, {text("0"), text("0.0000")}, {null, null}},
	})
}

// TestReferenceNumericUpsert checks that coercion to a negative scale precedes conflict arbitration.
// A later rounding overflow must undo both an insert and an update in the same statement.
func TestReferenceNumericUpsert(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	reader := privateOwner(t, ctx)
	writer := privatePeer(t, ctx, reader)
	if _, err := writer.Exec(ctx, `CREATE TABLE amounts(k numeric(2,-3) PRIMARY KEY, hits integer NOT NULL);
		INSERT INTO amounts VALUES (99000, 1)`); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, values string
		wantErr      bool
	}{
		{"Success: rounded key updates existing row", "(99499, 1)", false},
		{"Error: positive tie exceeds precision after earlier insert and conflict", "(0, 1), (99499, 1), (99500, 1)", true},
		{"Error: negative tie exceeds precision after earlier insert and conflict", "(0, 1), (99499, 1), (-99500, 1)", true},
	} {
		_, err := writer.Exec(ctx, `INSERT INTO amounts VALUES `+test.values+` ON CONFLICT (k) DO UPDATE SET hits=amounts.hits+1`)
		if test.wantErr {
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "22003" {
				t.Fatalf("%s: expected statement-time numeric overflow, got %v", test.name, err)
			}
		} else if err != nil {
			t.Fatal(test.name, err)
		}
		var same bool
		err = reader.QueryRow(ctx, `SELECT count(*) = 1 AND count(*) FILTER (WHERE k = 99000 AND hits = 2) = 1 FROM amounts`).Scan(&same)
		if err != nil || !same {
			t.Fatalf("%s: expected only the previously updated (99000, 2) row: %v", test.name, err)
		}
	}
}

// TestReferenceCharacterResults distinguishes declared CHAR and VARCHAR widths, unbounded VARCHAR, text,
// an aggregate's missing typmod and the unrelated catalog "char" type. The observation preserves padding,
// complete UTF-8 code points (not whole grapheme clusters), empty strings and SQL NULL.
func TestReferenceCharacterResults(t *testing.T) {
	t.Parallel()
	const sql = `SELECT x::char(3) AS v, max(x::char(3)) OVER () AS v, x::text AS v, x::"char" AS v,
			y::varchar(1) AS v, y::varchar AS v, y::text AS v
		FROM (VALUES (1, 'a', U&'\00E9!'), (2, '', ' '), (3, NULL, ''), (4, NULL, NULL),
			(5, NULL, U&'e\0301!'), (6, NULL, U&'\+01F600!')) t(i,x,y) ORDER BY i`
	text := isset.String{}.Set
	var null isset.String
	checkTypedResult(t, sql, queryResult{
		Columns: []column{{"v", "char(3)"}, {"v", "bpchar"}, {"v", "string"}, {"v", "pg-char"},
			{"v", "varchar(1)"}, {"v", "varchar"}, {"v", "string"}},
		Rows: [][]isset.String{
			{text("a  "), text("a  "), text("a"), text("a"), text("\u00e9"), text("\u00e9!"), text("\u00e9!")},
			{text("   "), text("a  "), text(""), text(""), text(" "), text(" "), text(" ")},
			{null, text("a  "), null, null, text(""), text(""), text("")},
			{null, text("a  "), null, null, null, null, null},
			{null, text("a  "), null, null, text("e"), text("e\u0301!"), text("e\u0301!")},
			{null, text("a  "), null, null, text("\U0001f600"), text("\U0001f600!"), text("\U0001f600!")},
		},
	})
}

// TestReferencePolygonTranscript compares the complete polygon script, including index plans and distance ranks.
func TestReferencePolygonTranscript(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn := privateOwner(t, ctx)
	privateTranscript(t, ctx, conn.Config(), conn.Config().User,
		sourceSpan{"src/test/regress/sql/polygon.sql", 1, 148, "9c5f2f8aca444ae88d3b77dcf2909f82be7c5c166c0c44ac1235aa515483cba5"},
		sourceSpan{"src/test/regress/expected/polygon.out", 1, 334, "2054aa0063a7636a8a0d8efd6f0c9d8b4c9542f8c4d3d95fefbdc2d33fe8af0f"})
}

// TestReferenceBoxTranscript compares the full box script, including the SP-GiST and sequential distance rank checks.
func TestReferenceBoxTranscript(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn := privateOwner(t, ctx)
	privateTranscript(t, ctx, conn.Config(), conn.Config().User,
		sourceSpan{"src/test/regress/sql/box.sql", 1, 289, "ffe8ef432cae0536c2ba1c1027574df41b257a2a66959df5ac33d36a4ba2183e"},
		sourceSpan{"src/test/regress/expected/box.out", 1, 668, "7518ff6c65a9202d4522ea24d57d7b5a3d56905550b4cfa5d77759b9f0572c9a"})
}

// TestReferenceCircleTranscript checks the original precision setting, failed inserts and ordered distance results.
func TestReferenceCircleTranscript(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn := privateOwner(t, ctx)
	privateTranscript(t, ctx, conn.Config(), conn.Config().User,
		sourceSpan{"src/test/regress/sql/circle.sql", 1, 57, "16eb4b01a2721f7fa111473dfd6ea3e8c3b89f146c32c89c86d7daeedea1a723"},
		sourceSpan{"src/test/regress/expected/circle.out", 1, 125, "487103662822e03ecbd42a44498750e6f9853165c17bf43babe434435f8ad95b"})
}

// TestReferenceUnicodeNormalization compares the full upstream UTF-8 normalization transcript byte for byte.
// A skipped fixture cannot match: the expected transcript includes decomposed text and invalid-form diagnostics.
func TestReferenceUnicodeNormalization(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn := privateOwner(t, ctx)
	privateTranscript(t, ctx, conn.Config(), conn.Config().User,
		sourceSpan{"src/test/regress/sql/unicode.sql", 1, 38, "ebf8eff0e7194765cb55ad0e282460d041856a11cf87a2b718168ef05d0a60bc"},
		sourceSpan{"src/test/regress/expected/unicode.out", 1, 107, "97432cee3ccd5df7bb771e29a863248b706fa4710a98105985c1a716e9df8432"})
}

// TestReferenceNameTranscript checks the full name script, including parse_ident notices, quoted components,
// strict and non-strict parsing, and truncation on a cast from text[] to name[].
func TestReferenceNameTranscript(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn := privateOwner(t, ctx)
	privateTranscript(t, ctx, conn.Config(), conn.Config().User,
		sourceSpan{"src/test/regress/sql/name.sql", 1, 87, "9ab007760ea0c3f43987118225f6589347273e9ffc7f4da426e1880b0c29aaab"},
		sourceSpan{"src/test/regress/expected/name.out", 1, 197, "9d043bb10d2e0625b5dfcd7bf455c6bf4a15c6e6f076b414a69b5fb5d4c11967"})
}

// TestReferenceStringsTranscript checks the original character table seeds and the complete text and strings scripts,
// including format widths, variadic arguments, psql NULL display changes, diagnostics and subsequent successes.
func TestReferenceStringsTranscript(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn := privateOwner(t, ctx)
	cfg := conn.Config()
	const setup = "src/test/regress/sql/test_setup.sql"
	const expected = "src/test/regress/expected/test_setup.out"
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{setup, 38, 45, "5a6c8233f2bf270828e26cad107b776e83e74bc1b0b6f92e5d5763239ac1919a"},
		sourceSpan{expected, 31, 37, "df36686759c5eb49b2a273c77185ed6647fa1562973d497db1799b54c3cc6239"})
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{setup, 102, 116, "2148ec72205452eb098ff1e0b55f0e20a28fa028e5218e34848167600104ee41"},
		sourceSpan{expected, 83, 94, "90cd3be59318dfc1d02039af804dbb8ec45c7d79960c42025736829ac6705c11"})
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{"src/test/regress/sql/text.sql", 1, 114, "b1f83e5a2518e345aec6dbaa20903150b3878ca7339b4a2fe9315944225ef43a"},
		sourceSpan{"src/test/regress/expected/text.out", 1, 438, "cb2f5ded1dd8fbe10b2129c49e642fe023f107ea70211c892af0a7eea1f5ab1e"})
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{"src/test/regress/sql/strings.sql", 1, 917, "43fe7183aff92c0375d5fef2d1f58f78846beaedf452d967037dcecae16e3959"},
		sourceSpan{"src/test/regress/expected/strings.out", 1, 2942, "9113d27e83347e54af4c3fe774e7749c25fa0c674af983ef34fb658df848a75c"})
}

// checkTypedResult compares an ordered native query's complete column descriptors and nullable server text.
func checkTypedResult(t *testing.T, sql string, want queryResult) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn := privateOwner(t, ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil {
			t.Error(err)
		}
	}()
	got, err := readQuery(ctx, tx, sql, true)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v: %v", got, want, err)
	}
}
