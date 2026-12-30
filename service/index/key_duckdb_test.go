//go:build iceflow_duckdb_interop

package index

import (
	"math"
	"testing"

	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	_ "github.com/duckdb/duckdb-go/v2"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// keyScanDB opens one disposable native scan oracle with external access disabled.
func keyScanDB(t *testing.T) *sqldb.DB {
	t.Helper()
	db, err := sqldb.Open("duckdb", "?threads=1&enable_external_access=false", sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

// TestIndexFixedKeyScan compares Bloom-filtered count probes on real SSTables against native typed equality.
// The SQL relation is specified independently of the encoded runs. Neither result supplies the other's answers.
// Deleting the duplicate key at 2^53 must not hide its surviving BIGINT neighbor at 2^53+1.
func TestIndexFixedKeyScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := keyScanDB(t)
	bit, small, wide := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
	schema := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 7, Type: bit}, {FieldId: 3, Type: small}, {FieldId: 9, Type: wide}},
		NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}
	table, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{
		{Id: 9, Name: "wide", Type: wide}, {Id: 7, Name: "flag", Type: bit}, {Id: 3, Name: "small", Type: small},
	}})
	if err != nil {
		t.Fatal(err)
	}
	projection, err := bindIndexKey(ctx, table, schema, 17)
	if err != nil {
		t.Fatal(err)
	}
	type tuple struct {
		flag bool
		i    int32
		j    int64
		null bool
	}
	row := func(v tuple) *pb.Row {
		cells := []*pb.Scalar{{Type: wide, Value: &pb.Scalar_Integer{Integer: v.j}}, {Type: bit, Value: &pb.Scalar_Boolean{Boolean: v.flag}},
			{Type: small, Value: &pb.Scalar_Integer{Integer: int64(v.i)}}}
		if v.null {
			cells[2].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		return &pb.Row{Values: cells}
	}
	key := func(v tuple) (string, bool) {
		t.Helper()
		b, present, err := projection.encode(ctx, row(v))
		if err != nil {
			t.Fatal(err)
		}
		return string(b), present
	}
	a, b := tuple{true, math.MinInt32, 1 << 53, false}, tuple{false, 0, -1, false}
	neighbor := a
	neighbor.j++
	c, null := tuple{true, math.MaxInt32, -1, false}, tuple{true, 0, -1, true}
	filter := &probeFilter{FilterPolicy: bloom.FilterPolicy(10)}
	original := []*pb.Row{row(b), row(a), row(null), row(neighbor), row(a)}
	updated := []*pb.Row{row(c), row(null), row(neighbor), row(b)}
	limits := countLimits{5, 3}
	base, err := projection.counts(ctx, original, limits)
	if err != nil {
		t.Fatal(err)
	}
	delta, err := projection.changes(ctx, original, updated, limits)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := projection.counts(ctx, updated, limits)
	if err != nil {
		t.Fatal(err)
	}
	first, second, compact := probeRun(t, filter, base...), probeRun(t, filter, delta...), probeRun(t, filter, rebuilt...)
	query := safe.NewSafe(`SELECT count(*) FROM (VALUES
		(true, -2147483648::BIGINT, 9007199254740992::BIGINT, false),
		(true, -2147483648::BIGINT, 9007199254740992::BIGINT, false),
		(true, -2147483648::BIGINT, 9007199254740993::BIGINT, NULL),
		(false, 0, -1, NULL), (true, NULL, -1, NULL), (true, 2147483647, -1, true)
	) AS rows(flag, small_value, wide_value, changed)
	WHERE (changed IS NULL OR changed = ?) AND flag = ? AND CAST(small_value AS INTEGER) = ? AND wide_value = ?`)
	tests := []struct {
		name    string
		runs    []*sstable.Reader
		changed bool
		zero    bool
	}{
		{"Success: current two-run image retains the deletion", []*sstable.Reader{first, second}, true, true},
		{"Success: full rebuild no longer contains deleted key", []*sstable.Reader{compact}, true, false},
		{"Success: historical baseline still has duplicates", []*sstable.Reader{first}, false, false},
	}
	for _, test := range tests {
		for _, v := range []tuple{a, neighbor, b, c, null, {false, math.MinInt32, a.j, false}, {true, math.MinInt32, 0, false}} {
			var operand any = v.i
			if v.null {
				operand = nil
			}
			var scan uint64
			if err := db.QueryRow(ctx, query, test.changed, v.flag, operand, v.j).Scan(&scan); err != nil {
				t.Fatal(err)
			}
			encoded, present := key(v)
			var count uint64
			var found bool
			if present {
				var err error
				count, found, err = probeLookup(t.Context(), test.runs, encoded)
				if err != nil {
					t.Fatal(err)
				}
			}
			if count != scan || present == v.null || found != (scan > 0 || test.zero && v == a) {
				t.Fatalf("%s %+v: count %d (encoded %t, found %t), native scan %d", test.name, v, count, present, found, scan)
			}
		}
	}
}
