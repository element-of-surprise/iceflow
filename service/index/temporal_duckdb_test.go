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

// TestIndexTemporalScan compares a composite pre-epoch date, time of day, local and UTC timestamp and UUID
// key with native equality. Two different timezone offsets denote the same instant, but one microsecond,
// one day or one UUID byte of difference must not match that key. Deleting both copies of the instant one
// microsecond before the Unix epoch must leave the epoch key and a key with the same wall time at another offset readable.
// Fractional-hour offsets that cross the date boundary still probe the same deleted or live key.
// A key at the deleted instant with a local timestamp one microsecond later survives deletion and rebuild.
func TestIndexTemporalScan(t *testing.T) {
	t.Parallel()
	db := keyScanDB(t)
	ctx := t.Context()
	target := &storage.KeySchema{NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_REJECT,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}
	table := &pb.Schema{}
	for i, k := range []pb.PrimitiveType{pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, pb.PrimitiveType_PRIMITIVE_TYPE_UUID} {
		id, typ := int32(i+1), keyType(k)
		target.Fields = append(target.Fields, &storage.KeyField{FieldId: id, Type: typ, Required: true})
		table.Fields = append(table.Fields, &pb.Field{Id: id, Type: typ, Name: []string{"d", "t", "ts", "tz", "u"}[i], Required: true})
	}
	sc, err := model.FreezeSchema(ctx, table)
	if err != nil {
		t.Fatal(err)
	}
	p, err := bindIndexKey(ctx, sc, target, 50)
	if err != nil {
		t.Fatal(err)
	}
	row := func(offsets [4]int64, suffix byte) *pb.Row {
		r := &pb.Row{}
		for i, n := range offsets {
			r.Values = append(r.Values, &pb.Scalar{Type: target.Fields[i].Type, Value: &pb.Scalar_Temporal{Temporal: n}})
		}
		id := []byte{0x80, 0x7f, 0x12, 0x34, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, suffix}
		r.Values = append(r.Values, &pb.Scalar{Type: target.Fields[4].Type, Value: &pb.Scalar_Uuid{Uuid: id}})
		return r
	}
	values := [4]int64{-1, 86_399_999_999, -1, -1}
	a := row(values, 0xfe)
	epoch := values
	epoch[3] = 0
	earlier := values
	earlier[3] -= 3_600_000_000
	localEpoch := values
	localEpoch[2] = 0
	old := []*pb.Row{a, row(epoch, 0xfe), row(earlier, 0xfe), row(localEpoch, 0xfe), a}
	current := []*pb.Row{row(epoch, 0xfe), row(earlier, 0xfe), row(localEpoch, 0xfe)}
	limits := countLimits{5, 4}
	counts, err := p.counts(ctx, old, limits)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := p.changes(ctx, old, current, limits)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := p.counts(ctx, current, limits)
	if err != nil {
		t.Fatal(err)
	}
	filter := &probeFilter{FilterPolicy: bloom.FilterPolicy(10)}
	base, delta, compact := probeRun(t, filter, counts...), probeRun(t, filter, changes...), probeRun(t, filter, rebuilt...)
	q := safe.NewSafe(`SELECT count(*) FROM (VALUES
		(TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMPTZ '1969-12-31 23:59:59.999999+00', false),
		(TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMPTZ '1970-01-01 01:59:59.999999+02', false),
		(TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMPTZ '1969-12-31 22:59:59.999999+00', true),
		(TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMPTZ '1970-01-01 00:00:00+00', true),
		(TIMESTAMP '1970-01-01 00:00:00', TIMESTAMPTZ '1969-12-31 23:59:59.999999+00', true)) AS r(wall, stamp, survives)
		WHERE (survives OR ?) AND DATE '1969-12-31' = CAST(? AS DATE) AND TIME '23:59:59.999999' = CAST(? AS TIME)
		AND wall = CAST(? AS TIMESTAMP) AND stamp = CAST(? AS TIMESTAMPTZ)
		AND UUID '807f1234-0000-0000-0000-0000000000fe' = CAST(? AS UUID)`)
	args := [5]string{"1969-12-31", "23:59:59.999999", "1969-12-31 23:59:59.999999", "1969-12-31 18:59:59.999999-05", "807f1234-0000-0000-0000-0000000000fe"}
	probes := []struct {
		column int
		text   string
		delta  int64
	}{
		{-1, "", 0},
		{0, "1970-01-01", 1},
		{1, "23:59:59.999998", -1},
		{2, "1970-01-01 00:00:00", 1},
		{2, "1970-01-01 00:00:00.000001", 2},
		{3, "1970-01-01 00:00:00+00", 1},
		{3, "1970-01-01 05:44:59.999999+05:45", 0},
		{3, "1969-12-31 20:30:00-03:30", 1},
		{3, "1969-12-31 18:59:59.999999-04", -3_600_000_000},
		{4, "807f1234-0000-0000-0000-0000000000ff", 1},
	}
	for _, probe := range probes {
		text, n, suffix := args, values, byte(0xfe)
		i := probe.column
		if i >= 0 {
			text[i] = probe.text
			if i == 4 {
				suffix += byte(probe.delta)
			} else {
				n[i] += probe.delta
			}
		}
		b, present, err := p.encode(ctx, row(n, suffix))
		if err != nil || !present {
			t.Fatalf("component %d: missing key: %v", i, err)
		}
		tests := []struct {
			name       string
			runs       []*sstable.Reader
			historical bool
			tombstone  bool
		}{
			{"Success: historical duplicates", []*sstable.Reader{base}, true, false},
			{"Success: deletion leaves the epoch key", []*sstable.Reader{base, delta}, false, true},
			{"Success: rebuild omits the deleted instant", []*sstable.Reader{compact}, false, false},
		}
		for _, test := range tests {
			var scan uint64
			if err := db.QueryRow(ctx, q, test.historical, text[0], text[1], text[2], text[3], text[4]).Scan(&scan); err != nil {
				t.Fatal(err)
			}
			want := uint64(0)
			if (n == epoch || n == earlier || n == localEpoch) && suffix == 0xfe {
				want = 1
			} else if n == values && suffix == 0xfe && test.historical {
				want = 2
			}
			got, found, err := probeLookup(ctx, test.runs, string(b))
			deletedKey := n == values && suffix == 0xfe
			if err != nil || scan != want || got != scan || found != (want > 0 || test.tombstone && deletedKey) {
				t.Fatalf("%s, probe %+v: native %d, index %d (found %t), want %d: %v", test.name, probe, scan, got, found, want, err)
			}
		}
	}
}
