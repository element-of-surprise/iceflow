//go:build iceflow_duckdb_interop

package index

import (
	"testing"

	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/db/safe"
)

// TestIndexFixedBinaryScan compares composite fixed-width lookups with full BLOB scans. The index binds
// the second field first. Either NULL omits a tuple, but two all-zero bytes are a value, not NULL.
// Replacing the only reversed tuple at the distinct-key limit masks its baseline count with an explicit zero
// and adds a new tuple without disturbing the two identical rows. When every row subsequently contains a
// NULL component, all five rows remain in the table but no positive count survives the second delta. A third
// delta revives the reversed tuple and introduces two all-zero tuples without unmasking the other keys.
// Rebuilding from those five rows preserves the positive counts but drops the old explicit zeros.
func TestIndexFixedBinaryScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := keyScanDB(t)
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	table, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{
		{Id: 7, Name: "a", Type: fixed}, {Id: 3, Name: "b", Type: fixed},
	}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := bindIndexKey(ctx, table, &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 3, Type: fixed}, {FieldId: 7, Type: fixed}},
		NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}, 15)
	if err != nil {
		t.Fatal(err)
	}
	cell := func(b []byte) *pb.Scalar {
		if b == nil {
			return &pb.Scalar{Type: fixed, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		}
		return &pb.Scalar{Type: fixed, Value: &pb.Scalar_Binary{Binary: b}}
	}
	row := func(a, b []byte) *pb.Row { return &pb.Row{Values: []*pb.Scalar{cell(a), cell(b)}} }
	zero, hi, flipped := []byte{0, 0}, []byte{0, 0xff}, []byte{0xff, 0}
	rows := []*pb.Row{row(zero, hi), row(hi, zero), row(zero, hi), row(nil, hi), row(zero, nil)}
	limits := countLimits{5, 2}
	counts, err := p.counts(ctx, rows, limits)
	if err != nil {
		t.Fatal(err)
	}
	after := []*pb.Row{rows[0], row(zero, flipped), rows[2], rows[3], rows[4]}
	changes, err := p.changes(ctx, rows, after, limits)
	if err != nil || len(changes) != 2 {
		t.Fatalf("replacement needs a zero and a new count: %v, %v", changes, err)
	}
	omitted := []*pb.Row{row(nil, hi), row(zero, nil), row(nil, hi), rows[3], rows[4]}
	masks, err := p.changes(ctx, after, omitted, limits)
	if err != nil || len(masks) != 2 {
		t.Fatalf("all-NULL-component replacement needs two zeros: %v, %v", masks, err)
	}
	revived := []*pb.Row{row(zero, zero), row(hi, zero), row(zero, zero), rows[3], rows[4]}
	gains, err := p.changes(ctx, omitted, revived, limits)
	if err != nil || len(gains) != 2 {
		t.Fatalf("leaving the NULL-only view needs two positive counts: %v, %v", gains, err)
	}
	filter := &probeFilter{FilterPolicy: bloom.FilterPolicy(10)}
	base, delta := probeRun(t, filter, counts...), probeRun(t, filter, changes...)
	mask := probeRun(t, filter, masks...)
	views := [][]*sstable.Reader{{base}, {base, delta}, {base, delta, mask}, {base, delta, mask, probeRun(t, filter, gains...)}}
	fresh, err := p.counts(ctx, revived, limits)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt := []*sstable.Reader{probeRun(t, filter, fresh...)}
	q := safe.NewSafe(`SELECT count(*), count(*) FILTER (WHERE from_hex(a) = CAST(? AS BLOB) AND from_hex(b) = CAST(? AS BLOB))
		FROM (VALUES ('0000','00ff',0,1), ('0000','00ff',0,1), ('00ff','0000',0,0), ('0000','ff00',1,1),
			(NULL,'00ff',2,2), ('0000',NULL,2,2), (NULL,'00ff',2,2),
			(NULL,'00ff',0,3), ('0000',NULL,0,3),
			('0000','0000',3,3), ('00ff','0000',3,3), ('0000','0000',3,3)) AS r(a,b,first_seen,last_seen)
		WHERE ? BETWEEN first_seen AND last_seen`)
	for _, test := range []struct {
		a, b   []byte
		counts [4]uint64
	}{
		{zero, hi, [4]uint64{2, 2, 0, 0}}, {hi, zero, [4]uint64{1, 0, 0, 1}},
		{zero, zero, [4]uint64{0, 0, 0, 2}}, {zero, flipped, [4]uint64{0, 1, 0, 0}}, {flipped, flipped, [4]uint64{}},
	} {
		key, present, err := p.encode(ctx, row(test.a, test.b))
		if err != nil || !present {
			t.Fatal("missing fixed tuple", err)
		}
		wantFound := false
		for version, runs := range views {
			var total, scan uint64
			if err := db.QueryRow(ctx, q, test.a, test.b, version).Scan(&total, &scan); err != nil {
				t.Fatal(err)
			}
			if total != 5 {
				t.Fatalf("view %d: table has %d rows, want five", version, total)
			}
			got, found, err := probeLookup(ctx, runs, string(key))
			wantFound = wantFound || test.counts[version] != 0
			if err != nil || scan != test.counts[version] || got != scan || found != wantFound {
				t.Fatalf("view %d, fixed tuple %x/%x: index %d (%t), scan %d, want %d (%t), err %v",
					version, test.a, test.b, got, found, scan, test.counts[version], wantFound, err)
			}
			if version == len(views)-1 {
				got, found, err := probeLookup(ctx, rebuilt, string(key))
				if err != nil || got != scan || found != (scan != 0) {
					t.Fatalf("rebuilt fixed tuple %x/%x: index %d (%t), scan %d: %v", test.a, test.b, got, found, scan, err)
				}
			}
		}
	}
}

// TestIndexBinaryScan compares length-framed string/binary tuples with native binary-collation scans despite
// a case-insensitive session default. It distinguishes component boundaries, Unicode spellings, embedded text NULs
// and empty bytes, including splits of the same bytes with a NUL on either side of the component boundary.
// Three successive views mask and then revive the all-empty tuple. Its revival also moves one duplicate
// from a NUL-boundary key without changing its differently split neighbor. Replacing composed text with its
// decomposed spelling must mask only the old key and insert the new one with the same binary component.
func TestIndexBinaryScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := keyScanDB(t)
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation='nocase'")); err != nil {
		t.Fatal(err)
	}
	str, bin := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
	table, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "text", Type: str}, {Id: 2, Name: "b", Type: bin}}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := bindIndexKey(ctx, table, &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: str}, {FieldId: 2, Type: bin}},
		NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}, 24)
	if err != nil {
		t.Fatal(err)
	}
	type pair struct{ s, b string }
	row := func(v pair) *pb.Row {
		return &pb.Row{Values: []*pb.Scalar{{Type: str, Value: &pb.Scalar_Text{Text: v.s}}, {Type: bin, Value: &pb.Scalar_Binary{Binary: []byte(v.b)}}}}
	}
	rows := []*pb.Row{row(pair{"a", "bc"}), row(pair{"a", "bc"}), row(pair{"ab", "c"}),
		row(pair{"\u00e9", "\x00\xff"}), row(pair{"a\x00b", "bc"}),
		row(pair{"a\x00", "b"}), row(pair{"a\x00", "b"}), row(pair{"a", "\x00b"})}
	empty, omitted := row(pair{}), row(pair{})
	omitted.Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
	before, after := append(rows[:len(rows):len(rows)], empty), append(rows[:len(rows):len(rows)], omitted)
	limits := countLimits{9, 7}
	counts, err := p.counts(ctx, before, limits)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := p.changes(ctx, before, after, limits)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 {
		t.Fatalf("empty to NULL: got %d changed keys, want only the empty tuple's tombstone", len(changes))
	}
	filter := &probeFilter{FilterPolicy: bloom.FilterPolicy(10)}
	base, delta := probeRun(t, filter, counts...), probeRun(t, filter, changes...)
	revived := append([]*pb.Row{}, before...)
	revived[3] = row(pair{"e\u0301", "\x00\xff"})
	revived[5] = empty
	restored, err := p.changes(ctx, after, revived, limits)
	if err != nil || len(restored) != 4 {
		t.Fatalf("revival and spelling change: got %d changed keys, want four: %v", len(restored), err)
	}
	views := [][]*sstable.Reader{{base}, {base, delta}, {base, delta, probeRun(t, filter, restored...)}}
	q := safe.NewSafe(`SELECT count(*) FROM (VALUES ('a','6263'), ('a','6263'), ('ab','63'),
		(CASE WHEN ? THEN 'e' || chr(769) ELSE chr(233) END,'00ff'),
		(CASE WHEN ? THEN NULL ELSE '' END,''), ('a' || chr(0) || 'b','6263'),
		(CASE WHEN ? THEN '' ELSE 'a' || chr(0) END, CASE WHEN ? THEN '' ELSE '62' END),
		('a' || chr(0),'62'), ('a','0062')) AS r(txt,h)
		WHERE txt COLLATE "C" = CAST(? AS VARCHAR) COLLATE "C" AND from_hex(h) = CAST(? AS BLOB)`)
	for _, test := range []struct {
		key  pair
		want [3]uint64
	}{
		{pair{"a", "bc"}, [3]uint64{2, 2, 2}}, {pair{"ab", "c"}, [3]uint64{1, 1, 1}}, {pair{"A", "bc"}, [3]uint64{}},
		{pair{"\u00e9", "\x00\xff"}, [3]uint64{1, 1, 0}}, {pair{"e\u0301", "\x00\xff"}, [3]uint64{0, 0, 1}},
		{pair{"", ""}, [3]uint64{1, 0, 2}}, {pair{"", "\x00"}, [3]uint64{}},
		{pair{"a\x00b", "bc"}, [3]uint64{1, 1, 1}}, {pair{"a\x00c", "bc"}, [3]uint64{}}, {pair{"a\x00", "bc"}, [3]uint64{}},
		{pair{"a\x00", "b"}, [3]uint64{2, 2, 1}}, {pair{"a", "\x00b"}, [3]uint64{1, 1, 1}}, {pair{"a\x00b", ""}, [3]uint64{}},
	} {
		v := test.key
		key, present, err := p.encode(ctx, row(v))
		if err != nil || !present {
			t.Fatalf("tuple %q/%x: missing key: %v", v.s, v.b, err)
		}
		wantFound := false
		for version, runs := range views {
			var scan uint64
			if err := db.QueryRow(ctx, q, version == 2, version == 1, version == 2, version == 2, v.s, []byte(v.b)).Scan(&scan); err != nil {
				t.Fatal(err)
			}
			want := test.want[version]
			wantFound = wantFound || want != 0
			got, found, err := probeLookup(ctx, runs, string(key))
			if err != nil || scan != want || got != scan || found != wantFound {
				t.Fatalf("version %d, tuple %q/%x: index %d (%t), scan %d, want %d, err %v", version, v.s, v.b, got, found, scan, want, err)
			}
		}
	}
}
