package duckdb_test

import (
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine"
	native "github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// TestMaterializedForeign checks MATCH SIMPLE against actual correlated parent rows under a nonbinary default.
// The parent key follows a non-key payload and is reversed relative to the schema; a self-reference must not read
// the second supplied batch.
// Its RESTRICT probes use an initially deferred FK; paired updates change an unrelated payload even when the key
// remains unchanged. A self-delete partitions one relation by a mask; a self-update checks current child keys
// against old keys of changed parents in two position-paired images. No mutation runs.
func TestMaterializedForeign(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("CREATE TABLE _if_t0 AS SELECT 'shadow' AS _if_f3, 'shadow' AS _if_f8, 'shadow' AS _if_f13, 'shadow' AS _if_f18")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation = 'nocase'")); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []pb.PrimitiveType{pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY,
		pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME, pb.PrimitiveType_PRIMITIVE_TYPE_UUID,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ} {
		checkForeignKeys(t, db, &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: kind}})
	}
	checkForeignKeys(t, db, &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}})
	checkForeignKeys(t, db, &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}})
}

// checkForeignKeys executes the fixtures for one concrete key type with a non-key fixed binary child payload
// and a decimal parent payload under the same native collation.
func checkForeignKeys(t *testing.T, db *sqldb.DB, typ *pb.DataType) {
	const uuidZero = "00000000-0000-0000-0000-000000000000"
	const uuidA = "ff000000-0000-0000-0000-000000000000"
	const uuidB = "ff000000-0000-0000-0000-000000000001"
	t.Helper()
	ctx := t.Context()
	const fid, pid = "00000000-0000-4000-8000-000000000007", "00000000-0000-4000-8000-000000000008"
	kind := typ.GetPrimitive()
	scalar := func(v string) *pb.Scalar {
		if v == "-" {
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		}
		if typ.GetFixedBytes() != 0 {
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte(v)}}
		}
		if typ.GetDecimal() != nil {
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: v}}
		}
		switch kind {
		case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
			id, err := uuid.Parse(v)
			if err != nil {
				t.Fatal(err)
			}
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Uuid{Uuid: id[:]}}
		case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte(v)}}
		case pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
			temporal, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Temporal{Temporal: temporal}}
		}
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: v}}
	}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{
		{Id: 3, Name: "K", Type: typ}, {Id: 8, Name: "k", Type: typ}, {Id: 9, Name: "payload", Type: fixed}}})
	if err != nil {
		t.Fatal(err)
	}
	parentSchema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{
		{Id: 19, Name: "_if_pos", Type: decimal}, {Id: 13, Name: "left", Type: typ}, {Id: 18, Name: "right", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	freeze := func(w *pb.Constraint) model.Constraint {
		t.Helper()
		v, err := model.FreezeConstraint(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	wireBatch := func(rows [][2]string, first, second string) *pb.Batch {
		t.Helper()
		w := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: first, Type: typ}, {Label: second, Type: typ}}}}
		for _, pair := range rows {
			row := &pb.Row{}
			for _, v := range pair {
				row.Values = append(row.Values, scalar(v))
			}
			w.Rows = append(w.Rows, row)
		}
		return w
	}
	batch := func(rows [][2]string) model.Batch {
		t.Helper()
		wire := wireBatch(rows, "K", "k")
		wire.Schema.Columns = append(wire.Schema.Columns, &pb.ResultColumn{Label: "payload", Type: fixed})
		for _, row := range wire.Rows {
			row.Values = append(row.Values, &pb.Scalar{Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{0, 0xff}}})
		}
		v, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	parentBatch := func(rows [][2]string, payload string) model.Batch {
		t.Helper()
		wire := wireBatch(rows, "left", "right")
		wire.Schema.Columns = slices.Insert(wire.Schema.Columns, 0, &pb.ResultColumn{Label: "_if_pos", Type: decimal})
		for _, row := range wire.Rows {
			row.Values = slices.Insert(row.Values, 0, &pb.Scalar{Type: decimal, Value: &pb.Scalar_Decimal{Decimal: payload}})
		}
		v, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	tests := []struct {
		name                           string
		keyType                        pb.PrimitiveType
		fixedKey, decimalKey           bool
		child, parent                  [][2]string
		self, repeat, missing, limited bool
		deleteScan                     bool
		mask                           []bool
		onDelete                       pb.ReferenceAction
		updateScan, missingAfter       bool
		selfUpdate                     bool
		edgeScan                       bool
		updateEdges                    bool
		single                         bool
		direct, selected               []bool
		edges                          [][2]int64
		after                          [][2]string
		onUpdate                       pb.ReferenceAction
		want                           int64
		kind                           pb.ErrorKind
	}{
		{name: "Success: empty relations"},
		{name: "Success: decimal MATCH SIMPLE distinguishes adjacent large coefficients", decimalKey: true,
			child:  [][2]string{{"90071992547409920000", "-1"}, {"90071992547409920001", "-1"}, {"-", "-1"}},
			parent: [][2]string{{"-1", "90071992547409920000"}}, want: 1},
		{name: "Success: decimal update changing one fractional unit restricts both children", decimalKey: true, updateScan: true,
			onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"-12345", "0"}, {"-12345", "0"}},
			parent: [][2]string{{"0", "-12345"}}, after: [][2]string{{"0", "-12344"}}, want: 2},
		{name: "Success: fixed binary MATCH SIMPLE distinguishes zero bytes, a final-byte change and NULL", fixedKey: true,
			child:  [][2]string{{"\xff\x00", "\x00\x00"}, {"\xff\x01", "\x00\x00"}, {"-", "\x00\x00"}},
			parent: [][2]string{{"\x00\x00", "\xff\x00"}}, want: 1},
		{name: "Success: changed fixed binary parent restricts both duplicate children", fixedKey: true, updateScan: true,
			onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"AB", "CD"}, {"AB", "CD"}, {"ab", "CD"}},
			parent: [][2]string{{"CD", "AB"}}, after: [][2]string{{"CD", "ab"}}, want: 2},
		{name: "Success: fixed binary cascade follows only exact parent keys", fixedKey: true, edgeScan: true,
			onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, child: [][2]string{{"AB", "CD"}, {"ab", "CD"}, {"AB", "CD"}},
			parent: [][2]string{{"CD", "AB"}}, edges: [][2]int64{{0, 0}, {0, 2}}},
		{name: "Success: wall key distinguishes adjacent microseconds beyond float precision", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP,
			child:  [][2]string{{"9007199254740992", "-1"}, {"9007199254740993", "-1"}, {"-", "-1"}},
			parent: [][2]string{{"-1", "9007199254740992"}}, want: 1},
		{name: "Success: restricted parent instant changes by one microsecond before epoch", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
			updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"-9007199254740992", "0"}},
			parent: [][2]string{{"0", "-9007199254740992"}}, after: [][2]string{{"0", "-9007199254740993"}}, want: 1},
		{name: "Success: UUID composite uses exact bytes and distinguishes zero from NULL", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_UUID,
			child: [][2]string{{uuidA, uuidZero}, {uuidB, uuidZero}, {"-", uuidZero}}, parent: [][2]string{{uuidZero, uuidA}}, want: 1},
		{name: "Success: restricted parent UUID changes by one byte", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_UUID,
			updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{uuidA, uuidZero}},
			parent: [][2]string{{uuidZero, uuidA}}, after: [][2]string{{uuidZero, uuidB}}, want: 1},
		{name: "Success: TIME key differs by one microsecond at the end of day", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
			child: [][2]string{{"86399999999", "0"}, {"86399999998", "0"}, {"-", "0"}}, parent: [][2]string{{"0", "86399999999"}}, want: 1},
		{name: "Success: restricted parent clock changes by a microsecond", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
			updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"86399999999", "0"}},
			parent: [][2]string{{"0", "86399999999"}}, after: [][2]string{{"0", "86399999998"}}, want: 1},
		{name: "Success: date pairs compare within the same parent and NULL exempts the child", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_DATE,
			child: [][2]string{{"-1", "0"}, {"0", "-1"}, {"-", "0"}, {"0", "-1"}}, parent: [][2]string{{"0", "-1"}}, want: 2},
		{name: "Success: update one date key while a second date stays unchanged", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_DATE,
			updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"-1", "0"}, {"0", "-1"}},
			parent: [][2]string{{"0", "-1"}, {"-1", "0"}}, after: [][2]string{{"0", "1"}, {"-1", "0"}}, want: 1},
		{name: "Success: MATCH SIMPLE raw bytes distinguish missing prefix from empty and NULL", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY,
			child: [][2]string{{"\xff", ""}, {"\xff\x00", ""}, {"\xff\x00", "-"}, {"", "\xff"}}, parent: [][2]string{{"", "\xff"}}, want: 2},
		{name: "Success: deleting a raw-byte parent finds duplicate references but not longer keys", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY,
			deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"", "\xff"}, {"", "\xff"}, {"", "\xff\x00"}, {"-", "\xff"}},
			parent: [][2]string{{"\xff", ""}}, want: 2},
		{name: "Success: raw-byte cascade edges preserve duplicate child positions", keyType: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY,
			edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, child: [][2]string{{"\xff", ""}, {"\xff\x00", ""}, {"\xff", ""}},
			parent: [][2]string{{"", "\xff"}}, edges: [][2]int64{{0, 0}, {0, 2}}},
		{name: "Success: ON UPDATE edges use original composite keys and preserve duplicate children", edgeScan: true, updateEdges: true,
			onUpdate: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, child: [][2]string{{"x", "a"}, {"x", "a"}, {"X", "a"}, {"-", "a"}},
			parent: [][2]string{{"a", "X"}, {"a", "x"}}, edges: [][2]int64{{0, 2}, {1, 0}, {1, 1}}},
		{name: "Error: ON DELETE CASCADE does not allow UPDATE edge discovery", edgeScan: true, updateEdges: true,
			onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: three by three matching positions exceed both image cardinalities", edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE,
			child: [][2]string{{"a", "b"}, {"a", "b"}, {"a", "b"}}, parent: [][2]string{{"b", "a"}, {"b", "a"}, {"b", "a"}}, edges: [][2]int64{{0, 0}, {0, 1}, {0, 2}, {1, 0}, {1, 1}, {1, 2}, {2, 0}, {2, 1}, {2, 2}}},
		{name: "Success: child position exceeds entire parent cardinality", edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE,
			child: [][2]string{{"z", "z"}, {"z", "z"}, {"a", "b"}}, parent: [][2]string{{"b", "a"}}, edges: [][2]int64{{0, 2}}},
		{name: "Success: single-rule cascade reaches descendants but not a disconnected self cycle", self: true, single: true, edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE,
			child: [][2]string{{"-", "p"}, {"p", "q"}, {"q", "r"}, {"s", "s"}, {"p", "t"}}, edges: [][2]int64{{0, 1}, {1, 2}, {3, 3}, {0, 4}},
			direct: []bool{true, false, false, false, false}, selected: []bool{true, true, true, false, true}},
		{name: "Success: each duplicate position yields its own ordered parent child pair", edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE,
			child: [][2]string{{"a", "b"}, {"a", "b"}, {"A", "b"}, {"-", "b"}}, parent: [][2]string{{"b", "a"}, {"b", "a"}, {"b", "A"}, {"b", "-"}}, edges: [][2]int64{{0, 0}, {0, 1}, {1, 0}, {1, 1}, {2, 2}}},
		{name: "Success: self parent at position zero reaches its own row and two children", self: true, repeat: true, missing: true, edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE,
			child: [][2]string{{"x", "x"}, {"x", "y"}, {"x", "z"}}, edges: [][2]int64{{0, 0}, {0, 1}, {0, 2}}},
		{name: "Success: only parent one matches child zero on both components", edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE,
			child: [][2]string{{"a", "b"}, {"a", "c"}, {"a", "-"}}, parent: [][2]string{{"b", "z"}, {"b", "a"}}, edges: [][2]int64{{1, 0}}},
		{name: "Success: empty referencing relation", edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, parent: [][2]string{{"b", "a"}}},
		{name: "Success: no cascade edges on an empty parent relation", edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, child: [][2]string{{"z", "z"}}},
		{name: "Error: update cascade does not permit delete edges", edgeScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: missing distinct parent is not an empty edge set", edgeScan: true, missing: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: key comparison consumes two component nodes", edgeScan: true, limited: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: no parents counts every orphan not its distinct key", child: [][2]string{{"a", "b"}, {"a", "b"}, {"a", "a"}, {"-", "b"}, {"a", "-"}}, want: 3},
		{name: "Success: both components binary and duplicate matching parents do not multiply", child: [][2]string{{"a", "b"}, {"A", "b"}, {"a", "B"}, {"b", "a"}}, parent: [][2]string{{"b", "a"}, {"b", "a"}, {"A", "-"}}, want: 3},
		{name: "Success: components cannot match separate parents", child: [][2]string{{"a", "b"}}, parent: [][2]string{{"b", "z"}, {"x", "a"}}, want: 1},
		{name: "Success: repeated child field bound twice", repeat: true, child: [][2]string{{"a", "x"}, {"b", "x"}}, parent: [][2]string{{"a", "a"}, {"x", "b"}}, want: 1},
		{name: "Success: self reference uses child as parent not shadow batch", self: true, child: [][2]string{{"a", "b"}, {"b", "a"}, {"c", "d"}, {"-", "x"}}, parent: [][2]string{{"d", "c"}}, want: 1},
		{name: "Success: self reference without a separate parent batch", self: true, missing: true, child: [][2]string{{"a", "a"}, {"c", "d"}}, want: 1},
		{name: "Error: invalid parent input even without child rows", missing: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: two scans and two components exceed three nodes", limited: true, kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: initially deferred FK still counts references to deleted parents", deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"a", "b"}, {"A", "b"}, {"a", "B"}, {"-", "b"}, {"x", "y"}}, parent: [][2]string{{"b", "a"}, {"b", "a"}, {"b", "-"}}, want: 2},
		{name: "Success: empty delete set ignores unrelated orphans", deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"a", "b"}}},
		{name: "Error: ON UPDATE RESTRICT is not ON DELETE RESTRICT", deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: CASCADE delete cannot use a restrict check", deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: self-referencing delete needs row identity", self: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: surviving reversed tuple references deleted key only", self: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"b", "a"}, {"B", "a"}, {"-", "a"}, {"z", "z"}}, mask: []bool{true, false, false, false, false}, want: 1},
		{name: "Success: mutually referencing rows deleted together do not restrict", self: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"b", "a"}, {"z", "z"}}, mask: []bool{true, true, false}},
		{name: "Success: empty self delete has a typed relation", self: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, mask: []bool{}},
		{name: "Success: surviving repeated child key matches deleted parent but not vice versa", self: true, repeat: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "x"}, {"x", "y"}, {"x", "z"}, {"z", "z"}}, mask: []bool{true, false, false, false}, want: 2},
		{name: "Success: deleted child referencing a surviving parent does not restrict", self: true, repeat: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "y"}, {"x", "x"}}, mask: []bool{true, false}},
		{name: "Error: short mask cannot silently omit surviving rows", self: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "y"}, {"x", "x"}}, mask: []bool{true}, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: only supplied table cannot bind a distinct parent", deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			mask: []bool{}, kind: pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{name: "Error: marked self delete cannot implement cascade", self: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, mask: []bool{}, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: missing delete set is not empty", missing: true, deleteScan: true, onDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Success: nonkey-only updates preserve references to both original rows", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"x", "y"}}, parent: [][2]string{{"b", "a"}, {"y", "x"}}, after: [][2]string{{"b", "a"}, {"y", "x"}}},
		{name: "Success: swapped keys still change both paired parent rows", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"x", "y"}, {"x", "y"}}, parent: [][2]string{{"b", "a"}, {"y", "x"}}, after: [][2]string{{"y", "x"}, {"b", "a"}}, want: 3},
		{name: "Success: case-only and nonnull-to-null key updates count old references only", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"A", "b"}, {"x", "y"}, {"-", "y"}, {"y", "x"}}, parent: [][2]string{{"b", "a"}, {"y", "x"}, {"y", "-"}}, after: [][2]string{{"b", "A"}, {"-", "x"}, {"y", "x"}}, want: 2},
		{name: "Success: empty paired update sets", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"a", "b"}}},
		{name: "Error: ON DELETE RESTRICT does not select the update action", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: missing new images cannot mean empty", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, missingAfter: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: unequal paired image counts", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, after: [][2]string{{"a", "b"}}, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: self-referencing parent update needs row identity", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, self: true, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: two post-update children still reference the changed parent's old key", self: true, selfUpdate: true, updateScan: true, repeat: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "x"}, {"x", "y"}, {"x", "z"}}, after: [][2]string{{"w", "w"}, {"x", "y"}, {"x", "z"}}, want: 2},
		{name: "Success: obsolete child keys do not restrict after a coordinated rekey", self: true, selfUpdate: true, updateScan: true, repeat: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "x"}, {"x", "y"}, {"x", "z"}}, after: [][2]string{{"w", "w"}, {"w", "y"}, {"w", "z"}}},
		{name: "Success: swapping paired parent keys is not an unchanged key set", self: true, selfUpdate: true, updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"b", "a"}}, after: [][2]string{{"b", "a"}, {"a", "b"}}, want: 2},
		{name: "Success: binary changes under nocase collation", self: true, selfUpdate: true, updateScan: true, repeat: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "x"}, {"x", "r"}, {"X", "b"}, {"-", "n"}}, after: [][2]string{{"X", "X"}, {"x", "r"}, {"X", "b"}, {"-", "n"}}, want: 1},
		{name: "Error: self update cannot omit a paired row", self: true, selfUpdate: true, updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, child: [][2]string{{"a", "b"}}, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: paired self update cannot implement cascade", self: true, selfUpdate: true, updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, kind: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: unchanged referenced keys do not restrict an unrelated update", self: true, selfUpdate: true, updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "b"}, {"b", "a"}, {"z", "z"}}, after: [][2]string{{"a", "b"}, {"b", "a"}, {"w", "w"}}},
		{name: "Success: changing one parent component suffices", self: true, selfUpdate: true, updateScan: true, repeat: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "x"}, {"x", "y"}}, after: [][2]string{{"x", "w"}, {"x", "y"}}, want: 2},
		{name: "Success: changing one parent component to NULL restricts old references", self: true, selfUpdate: true, updateScan: true, repeat: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"x", "x"}, {"x", "y"}}, after: [][2]string{{"x", "-"}, {"x", "y"}}, want: 2},
		{name: "Success: matching NULL components do not count as a reference", self: true, selfUpdate: true, updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
			child: [][2]string{{"a", "-"}, {"-", "a"}}, after: [][2]string{{"b", "-"}, {"-", "a"}}},
		{name: "Success: paired empty self images", self: true, selfUpdate: true, updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT},
		{name: "Error: six nodes cannot check two paired components", self: true, selfUpdate: true, updateScan: true, limited: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: paired self images cannot bind a distinct parent", selfUpdate: true, updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, kind: pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{name: "Error: parent-change detection also charges both key components", updateScan: true, onUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, limited: true, kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	}
	for _, test := range tests {
		keyType := test.keyType
		if keyType == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
			keyType = pb.PrimitiveType_PRIMITIVE_TYPE_STRING
		}
		if test.decimalKey != (typ.GetDecimal() != nil) || test.fixedKey != (typ.GetFixedBytes() != 0) ||
			!test.fixedKey && !test.decimalKey && keyType != kind {
			continue
		}
		child := model.Table{ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "child"}, Schema: schema}
		parent := model.Table{ID: model.TableID{2}, Metadata: model.ObjectRef{Location: "parent"}, Schema: parentSchema}
		parentIDs := []int32{18, 13}
		if test.self {
			parent.ID, parent.Schema = child.ID, child.Schema
			parentIDs = []int32{8, 3}
		}
		ids := []int32{3, 8}
		if test.single {
			ids, parentIDs = ids[:1], parentIDs[:1]
		}
		if test.repeat {
			ids[1] = 3
		}
		fk := &pb.ForeignKeyConstraint{ChildFieldIds: ids, ParentTableUuid: parent.ID.String(), ParentConstraintId: pid, OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}
		if test.deleteScan {
			fk.OnUpdate, fk.OnDelete = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, test.onDelete
		}
		if test.edgeScan {
			fk.OnDelete, fk.OnUpdate = test.onDelete, pb.ReferenceAction_REFERENCE_ACTION_CASCADE
			if test.updateEdges {
				fk.OnDelete, fk.OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE, test.onUpdate
				if test.onUpdate == pb.ReferenceAction_REFERENCE_ACTION_CASCADE {
					fk.OnDelete = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
				}
			}
		}
		if test.updateScan {
			fk.OnUpdate, fk.OnDelete = test.onUpdate, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
			if test.selfUpdate {
				fk.OnDelete = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
			}
		}
		deferred := test.deleteScan || test.updateScan || test.edgeScan
		child.Constraints = []model.Constraint{freeze(&pb.Constraint{Id: fid, Name: "fk", Deferrable: deferred, InitiallyDeferred: deferred, Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})}
		p := freeze(&pb.Constraint{Id: pid, Name: "parent", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: parentIDs}}})
		if test.self {
			child.Constraints = append(child.Constraints, p)
		} else {
			parent.Constraints = []model.Constraint{p}
		}
		nodes := 4
		if test.updateScan {
			nodes = 7
		}
		if test.limited {
			nodes--
		}
		c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: nodes})
		if err != nil {
			t.Fatal(err)
		}
		a := compile.ForeignRowsArgs{Key: model.NewConstraintKey(child.ID, fid), Child: child.Immutable(), Parent: parent.Immutable(), Children: batch(test.child), Parents: parentBatch(test.parent, "42")}
		if test.missing {
			a.Parents = model.Batch{}
		}
		var stmt engine.Statement
		del := compile.RestrictDeleteArgs{Key: a.Key, Child: a.Child, Parent: a.Parent, References: a.Children, Deleted: a.Parents}
		upd := compile.RestrictUpdateArgs{Key: a.Key, Child: a.Child, Parent: a.Parent, References: a.Children, Before: a.Parents, After: parentBatch(test.after, "43")}
		selfUpdate := compile.SelfUpdateArgs{Key: a.Key, Table: a.Child, Before: a.Children, After: batch(test.after)}
		if test.missingAfter {
			upd.After = model.Batch{}
		}
		if test.edgeScan {
			edges := c.CascadeDeleteEdges
			if test.updateEdges {
				edges = c.CascadeUpdateEdges
			}
			stmt, err = edges(ctx, a, max(1, len(test.edges)))
		} else if test.selfUpdate {
			stmt, err = c.SelfRestrictUpdateRows(ctx, selfUpdate)
		} else if test.mask != nil {
			stmt, err = c.SelfRestrictDeleteRows(ctx, compile.SelfDeleteArgs{Key: a.Key, Table: a.Child, Before: a.Children, Deleted: test.mask})
		} else if test.updateScan {
			stmt, err = c.RestrictUpdateRows(ctx, upd)
		} else if test.deleteScan {
			stmt, err = c.RestrictDeleteRows(ctx, del)
		} else {
			stmt, err = c.ForeignKeyRows(ctx, a)
		}
		if test.kind != 0 {
			if errors.Details(err).GetKind() != test.kind || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Errorf("%s: statement or wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.edgeScan {
			checkDeleteEdges(t, db, test.name, stmt, test.edges)
			if test.direct != nil {
				in := integrity.SelfCascadeInput{Compiler: c, Database: db, Table: a.Child, Key: a.Key, Before: a.Children, Direct: test.direct,
					Rows: 4, Edges: 4, Work: 4, Depth: 2}
				checkSelfSelection(t, in, test.selected)
				in.Direct = []bool{true, false, false, true, false}
				in.Rows, in.Work = 5, 6
				checkSelfSelection(t, in, []bool{true, true, true, true, true})
				in.Direct = []bool{false, false, true, false, true}
				in.Rows, in.Work, in.Depth = 2, 2, 0
				checkSelfSelection(t, in, in.Direct)
			}
			if len(test.edges) > 2 && !test.updateEdges {
				checkEdgeWitness(t, db, c, a, test.edges)
			}
			input := native.DeleteEdgesInput{Compiler: c, Database: db, Rows: a, Limit: max(1, len(test.edges))}
			read := native.ReadDeleteEdges
			if test.updateEdges {
				read = native.ReadUpdateEdges
			}
			got, err := read(ctx, input)
			if err != nil || got == nil || len(got) != len(test.edges) {
				t.Fatalf("%s: incomplete edge set %v: %v", test.name, got, err)
			}
			for _, p := range test.edges {
				if _, ok := got[native.DeleteEdge{Parent: int(p[0]), Child: int(p[1])}]; !ok {
					t.Errorf("%s: missing %v in %v", test.name, p, got)
				}
			}
			if len(test.edges) > 1 {
				input.Limit = math.MaxInt
				unclipped, err := read(ctx, input)
				if err != nil || !maps.Equal(unclipped, got) {
					t.Fatalf("%s: MaxInt limit clipped pairs %v: %v", test.name, unclipped, err)
				}
				input.Limit = len(test.edges) - 1
				refused, err := read(ctx, input)
				if d := errors.Details(err); refused != nil || d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !d.GetPermanent() {
					t.Errorf("%s: expected exhausted edge budget without partial output: %v %v", test.name, refused, err)
				}
			}
			continue
		}
		var got int64
		fields := schema.NumFields()
		width := fields
		if test.mask != nil {
			width++
		}

		wantArgs := len(test.child) * width
		if len(test.child) == 0 {
			wantArgs = fields
		} // Typed empty input binds one NULL per schema field.
		if test.selfUpdate {
			wantArgs = 2 * max(fields, (fields+1)*len(test.child))
		}
		if test.self && stmt.Args.Len() != wantArgs {
			t.Errorf("%s: self reference bound %d arguments", test.name, stmt.Args.Len())
		}
		if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&got); err != nil || got != test.want {
			t.Errorf("%s: count %d want %d: %v", test.name, got, test.want, err)
		}
		if test.selfUpdate {
			err = native.RejectRestrictedSelfUpdate(ctx, native.SelfUpdateInput{Database: db, Compiler: c, Rows: selfUpdate})
		} else if test.mask != nil {
			err = native.RejectRestrictedSelfDelete(ctx, native.SelfDeleteInput{Database: db, Compiler: c, Rows: compile.SelfDeleteArgs{Key: a.Key, Table: a.Child, Before: a.Children, Deleted: test.mask}})
		} else if test.updateScan {
			err = native.RejectRestrictedUpdate(ctx, native.RestrictUpdateInput{Database: db, Compiler: c, Rows: upd})
		} else if test.deleteScan {
			err = native.RejectRestrictedDelete(ctx, native.RestrictDeleteInput{Database: db, Compiler: c, Rows: del})
		} else {
			err = native.RejectForeignViolation(ctx, native.ForeignInput{Database: db, Compiler: c, Rows: a})
		}
		d := errors.Details(err)
		if test.want == 0 && err != nil || test.want != 0 && (!d.GetPermanent() || d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION || d.GetConstraintId() != fid) {
			t.Errorf("%s: wrong FK classification: %v", test.name, err)
		}
	}
}

// checkSelfSelection verifies a complete one-rule mask at the exact independent bounds and no partial mask below
// each bound, including a depth requiring more than the first generation of children.
func checkSelfSelection(t *testing.T, a integrity.SelfCascadeInput, want []bool) {
	t.Helper()
	initial := slices.Clone(a.Direct)
	got, err := integrity.SelfCascadeDeletes(t.Context(), a)
	if err != nil || !slices.Equal(got, want) || !slices.Equal(initial, a.Direct) {
		t.Fatalf("self cascade mask %v (roots %v): %v", got, a.Direct, err)
	}
	got[0] = !got[0]
	if !slices.Equal(initial, a.Direct) {
		t.Fatal("output aliases direct selection")
	}
	base := a
	for _, field := range []string{"rows", "edges", "work", "depth"} {
		a = base
		switch field {
		case "rows":
			a.Rows--
		case "edges":
			a.Edges--
		case "work":
			a.Work--
		case "depth":
			if a.Depth == 0 {
				continue
			}
			a.Depth--
		}
		m, err := integrity.SelfCascadeDeletes(t.Context(), a)
		if d := errors.Details(err); m != nil || d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !d.GetPermanent() {
			t.Errorf("Error: lowered %s bound: partial selection %v or wrong error: %v", field, m, err)
		}
	}
}

// checkEdgeWitness runs the statement directly, independently of the collector's early-stop behavior, to check
// the single overflow witness and safe clamping of an otherwise overflowing limit.
func checkEdgeWitness(t *testing.T, db *sqldb.DB, c *compile.Compiler, a compile.ForeignRowsArgs, edges [][2]int64) {
	t.Helper()
	for _, test := range []struct{ limit, want int }{{1, 2}, {math.MaxInt, len(edges)}} {
		stmt, err := c.CascadeDeleteEdges(t.Context(), a, test.limit)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := db.Query(t.Context(), stmt.Query, stmt.Args.Copy()...)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil || n != test.want {
			t.Fatalf("limit %d: emitted %d, want %d: %v", test.limit, n, test.want, err)
		}
	}
}

// checkDeleteEdges compares a small native result as a multiset; neither SQL nor the observer assumes scan order.
func checkDeleteEdges(t *testing.T, db *sqldb.DB, name string, stmt engine.Statement, want [][2]int64) {
	t.Helper()
	cols := stmt.Result.Wire().GetColumns()
	if len(cols) != 2 || cols[0].Label != "parent_pos" || cols[1].Label != "child_pos" || cols[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || cols[1].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
		t.Fatalf("%s: unexpected edge schema %v", name, cols)
	}
	rows, err := db.Query(t.Context(), stmt.Query, stmt.Args.Copy()...)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("%s: close: %v", name, err)
		}
	}()
	got, expected := map[[2]int64]int{}, map[[2]int64]int{}
	for _, p := range want {
		expected[p]++
	}
	for n := 0; rows.Next(); n++ {
		var p [2]int64
		if n >= len(want) {
			t.Fatalf("%s: unexpected extra edge", name)
		}
		if err := rows.Scan(&p[0], &p[1]); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got[p]++
	}
	if err := rows.Err(); err != nil || !maps.Equal(got, expected) {
		t.Errorf("%s: edges %v want %v: %v", name, got, expected, err)
	}
}
