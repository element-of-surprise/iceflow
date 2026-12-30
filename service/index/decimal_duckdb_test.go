//go:build iceflow_duckdb_interop

package index

import (
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/db/safe"
)

// TestIndexDecimalScan compares retained generations of replacement counts with native DECIMAL(38,4) scans.
// A deleted maximum returns with multiplicity one before a deletion empties the table. Older views retain
// their original counts; in the empty view every previously present key has a tombstone, unlike a never-seen key.
// A fresh baseline at the first replacement omits its tombstone but accepts the same later revival and deletion runs.
// Repopulating the empty view distinguishes zero from its neighbors one scale unit away in either direction.
func TestIndexDecimalScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := keyScanDB(t)
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "amount", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := bindIndexKey(ctx, sc, &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}},
		NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}, 20)
	if err != nil {
		t.Fatal(err)
	}
	row := func(v string) *pb.Row {
		return &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: v}}}}
	}
	max := strings.Repeat("9", 38)
	adjacent := max[:37] + "8"
	before := []*pb.Row{row("-" + max), row(max), row(max), row("0")}
	after := []*pb.Row{row("-" + max), row(adjacent), row(adjacent), row("0")}
	final := []*pb.Row{row("-" + adjacent), row(max), row("0")}
	batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "amount", Type: typ}}}, Rows: before})
	if err != nil {
		t.Fatal(err)
	}
	limits := countLimits{4, 4} // The last replacement changes four keys, including two tombstones.
	counts, err := p.batchCounts(ctx, batch, limits, 3*(20+8))
	if err != nil {
		t.Fatal(err)
	}
	changes, err := p.changes(ctx, before, after, limits)
	if err != nil {
		t.Fatal(err)
	}
	latest, err := p.changes(ctx, after, final, limits)
	if err != nil {
		t.Fatal(err)
	}
	filter := &probeFilter{FilterPolicy: bloom.FilterPolicy(10)}
	base, delta, revival := probeRun(t, filter, counts...), probeRun(t, filter, changes...), probeRun(t, filter, latest...)
	deletions, err := p.changes(ctx, final, nil, limits)
	if err != nil {
		t.Fatal(err)
	}
	empty := probeRun(t, filter, deletions...)
	repopulate, err := p.changes(ctx, nil, []*pb.Row{row("-1"), row("-1"), row("0"), row("1")}, limits)
	if err != nil {
		t.Fatal(err)
	}
	nearZero := probeRun(t, filter, repopulate...)
	replacement, err := model.FreezeBatch(ctx, &pb.Batch{Schema: batch.Wire().Schema, Rows: after})
	if err != nil {
		t.Fatal(err)
	}
	rebuiltCounts, err := p.batchCounts(ctx, replacement, limits, 3*(20+8))
	if err != nil {
		t.Fatal(err)
	}
	rebuilt := probeRun(t, filter, rebuiltCounts...)
	q := safe.NewSafe(`SELECT count(*) FROM (VALUES
		('9999999999999999999999999999999999.9999', 0, 0),
		('9999999999999999999999999999999999.9999', 0, 0),
		('9999999999999999999999999999999999.9998', 1, 1),
		('9999999999999999999999999999999999.9998', 1, 1),
		('9999999999999999999999999999999999.9999', 2, 2),
		('-9999999999999999999999999999999999.9999', 0, 1),
		('-9999999999999999999999999999999999.9998', 2, 2), ('0.0000', 0, 2),
		('-0.0001', 4, 4), ('-0.0001', 4, 4), ('0.0000', 4, 4), ('0.0001', 4, 4)) AS r(v, first_seen, last_seen)
		WHERE ? BETWEEN first_seen AND last_seen AND CAST(v AS DECIMAL(38,4)) = CAST(? AS DECIMAL(38,4))`)
	tests := []struct {
		name       string
		version    int
		runs       []*sstable.Reader
		tombstones []string
	}{
		{"Success: repopulated table distinguishes adjacent signs and revives zero", 4, []*sstable.Reader{base, delta, revival, empty, nearZero},
			[]string{max, "-" + max, adjacent, "-" + adjacent}},
		{"Success: deletion after rebuild and revival masks every old key", 3, []*sstable.Reader{rebuilt, revival, empty},
			[]string{max, "-" + max, adjacent, "-" + adjacent, "0"}},
		{"Success: revival after rebuild inserts the absent maximum", 2, []*sstable.Reader{rebuilt, revival}, []string{adjacent, "-" + max}},
		{"Success: rebuilt replacement omits the former maximum", 1, []*sstable.Reader{rebuilt}, nil},
		{"Success: empty table masks every previously present key", 3, []*sstable.Reader{base, delta, revival, empty},
			[]string{max, "-" + max, adjacent, "-" + adjacent, "0"}},
		{"Success: retained replacement revives one maximum", 2, []*sstable.Reader{base, delta, revival}, []string{adjacent, "-" + max}},
		{"Success: retained replacement masks maximum", 1, []*sstable.Reader{base, delta}, []string{max}},
		{"Success: retained baseline still contains maximum", 0, []*sstable.Reader{base}, nil},
	}
	for _, test := range tests {
		for _, v := range []string{max, "-" + max, adjacent, "-" + adjacent, "0", "-1", "1", max[:37] + "7"} {
			var text string
			switch v {
			case "-1":
				text = "-0.0001"
			case "0":
				text = "0.0000"
			case "1":
				text = "0.0001"
			default:
				text = v[:len(v)-4] + "." + v[len(v)-4:]
			}
			var scan uint64
			if err := db.QueryRow(ctx, q, test.version, text).Scan(&scan); err != nil {
				t.Fatal(test.name, err)
			}
			key, present, err := p.encode(ctx, row(v))
			if err != nil || !present {
				t.Fatalf("%s: decimal %s: missing key: %v", test.name, v, err)
			}
			got, found, err := probeLookup(ctx, test.runs, string(key))
			if err != nil || got != scan || found != (scan != 0 || slices.Contains(test.tombstones, v)) {
				t.Fatalf("%s: decimal %s: index %d (%t), scan %d, err %v", test.name, text, got, found, scan, err)
			}
		}
	}
}
