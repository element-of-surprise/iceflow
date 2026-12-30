package duckdb_test

import (
	"cmp"
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	native "github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/safe"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestUpdateCandidate reads genuine native UPDATE candidates over duplicate rows, NULLs, case-distinct field names
// and nonbinary default collation. Values see only original rows, so a swap exchanges them; only SQL TRUE selects a
// row. Every refusal, including a selected NULL for a required field and the conservative size bound, returns no
// candidate and no mask. The same exact decimal and fixed-binary predicates must mark identical positions for DELETE.
func TestUpdateCandidate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation = 'nocase'")); err != nil {
		t.Fatal(err)
	}
	prim := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	i64, i32 := prim(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), prim(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	text, boolean := prim(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), prim(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	fields := []*pb.Field{{Id: 1, Name: "a", Required: true, Type: i64}, {Id: 2, Name: "b", Type: i64}, {Id: 3, Name: "v", Type: text},
		{Id: 4, Name: "V", Required: true, Type: text}, {Id: 5, Name: "i", Type: i32}, {Id: 6, Name: "f", Type: boolean},
		{Id: 7, Name: "amount", Type: decimal}, {Id: 8, Name: "code", Type: fixed}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{Name: model.NewTableName("test", "items"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "items"}, Schema: schema}
	integer := func(typ *pb.DataType, v int64) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}}
	}
	str := func(v string) *pb.Scalar { return &pb.Scalar{Type: text, Value: &pb.Scalar_Text{Text: v}} }
	flag := func(v bool) *pb.Scalar { return &pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: v}} }
	amount := func(v string) *pb.Scalar { return &pb.Scalar{Type: decimal, Value: &pb.Scalar_Decimal{Decimal: v}} }
	code := func(a, b byte) *pb.Scalar {
		return &pb.Scalar{Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{a, b}}}
	}
	high := amount("99999999999999999999999999999999999999")
	null := func(typ *pb.DataType) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	}
	lit := func(v *pb.Scalar) *pb.Expression { return &pb.Expression{Node: &pb.Expression_Literal{Literal: v}} }
	col := func(id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	named := func(name string) *pb.Expression {
		c := &pb.ColumnReference{Binding: "items", Column: &pb.ColumnReference_Name{Name: name}}
		return &pb.Expression{Node: &pb.Expression_Column{Column: c}}
	}
	call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
	}
	set := func(id int32, v *pb.Expression) *pb.Assignment { return &pb.Assignment{FieldId: id, Value: v} }
	table := &pb.TableIdentifier{Namespace: "test", Name: "items"}
	other := &pb.TableIdentifier{Namespace: "other", Name: "items"}
	caseName := &pb.TableIdentifier{Namespace: "test", Name: "Items"}
	const injected = `x'); DROP TABLE items; --`
	fitting, oversize := strings.Repeat("w", sizes.MiB-256), strings.Repeat("w", sizes.MiB+sizes.KiB)
	updates := []*pb.Update{
		{Table: table, Assignments: []*pb.Assignment{set(1, col(2)), set(2, col(1))}, Predicate: call(pb.Function_FUNCTION_EQUAL, col(3), lit(str("x")))},
		{Table: table, Assignments: []*pb.Assignment{set(5, lit(integer(i32, 9)))}},
		{Table: table, Assignments: []*pb.Assignment{set(3, named("V"))}, Predicate: call(pb.Function_FUNCTION_EQUAL, named("V"), lit(str("X")))},
		{Table: table, Assignments: []*pb.Assignment{set(4, lit(null(text)))}, Predicate: call(pb.Function_FUNCTION_EQUAL, col(1), lit(integer(i64, 3)))},
		{Table: table, Assignments: []*pb.Assignment{set(4, lit(null(text)))}, Predicate: lit(flag(false))},
		{Table: table, Assignments: []*pb.Assignment{set(1, call(pb.Function_FUNCTION_COALESCE, col(2), lit(integer(i64, 0)))),
			set(6, call(pb.Function_FUNCTION_EQUAL, col(2), col(1)))}},
		{Table: table, Assignments: []*pb.Assignment{set(2, lit(integer(i32, 5)))}},
		{Table: table, Assignments: []*pb.Assignment{set(5, col(1))}},
		{Table: table, Assignments: []*pb.Assignment{set(99, lit(integer(i64, 1)))}},
		{Table: table, Assignments: []*pb.Assignment{set(2, col(1))}, Predicate: col(1)},
		{Table: table, Assignments: []*pb.Assignment{set(2, call(pb.Function_FUNCTION_COUNT))}},
		{Table: other, Assignments: []*pb.Assignment{set(2, col(1))}},
		{Table: caseName, Assignments: []*pb.Assignment{set(2, col(1))}},
		{Table: table, Assignments: []*pb.Assignment{set(3, lit(str(injected)))}, Predicate: call(pb.Function_FUNCTION_EQUAL, col(1), lit(integer(i64, 4)))},
		{Table: table, Assignments: []*pb.Assignment{set(3, lit(str(fitting)))}},
		{Table: table, Assignments: []*pb.Assignment{set(3, lit(str(oversize)))}, Predicate: lit(flag(false))},
		{Table: table, Assignments: []*pb.Assignment{set(2, call(pb.Function_FUNCTION_SUBTRACT, col(2), col(1)))}},
		{Table: table, Assignments: []*pb.Assignment{set(7, lit(amount("-1"))), set(8, lit(code(0xff, 0)))}, Predicate: call(pb.Function_FUNCTION_EQUAL, col(7), lit(high))},
		{Table: table, Assignments: []*pb.Assignment{set(7, lit(high))}, Predicate: call(pb.Function_FUNCTION_GREATER, col(8), lit(code(0, 0xff)))},
		{Table: table, Assignments: []*pb.Assignment{set(8, lit(null(&pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 3}})))}},
		{Table: table, Assignments: []*pb.Assignment{set(3, col(4)), set(4, col(3))}},
	}
	wire := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "update", Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000},
		WriteSet: []*pb.TableIdentifier{table, other, caseName}}
	for _, u := range updates {
		wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Update{Update: u}})
	}
	deleteOp := len(updates)
	for _, u := range updates[17:19] {
		wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table, Predicate: u.Predicate}}})
	}
	req, err := model.FreezeRequest(ctx, model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "subject"}, wire)
	if err != nil {
		t.Fatal(err)
	}
	batch := func(rows [][]*pb.Scalar) model.Batch {
		b := &pb.Batch{Schema: &pb.ResultSchema{}}
		for _, f := range fields {
			b.Schema.Columns = append(b.Schema.Columns, &pb.ResultColumn{Label: f.Name, Type: f.Type})
		}
		for _, r := range rows {
			b.Rows = append(b.Rows, &pb.Row{Values: r})
		}
		frozen, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	base := func() [][]*pb.Scalar {
		return [][]*pb.Scalar{
			{integer(i64, 1), integer(i64, 2), str("x"), str("X"), integer(i32, 7), flag(true), high, code(0, 0xff)},
			{integer(i64, 1), integer(i64, 2), str("x"), str("X"), integer(i32, 7), flag(true), high, code(0, 0xff)},
			{integer(i64, 3), null(i64), str("X"), str("y"), null(i32), null(boolean), null(decimal), null(fixed)},
			{integer(i64, 4), integer(i64, 5), null(text), str("x"), integer(i32, 0), flag(false), amount("99999999999999999999999999999999999998"), code(1, 0)},
		}
	}
	// edit returns base with the listed {row, column} cells replaced.
	type cell struct {
		row, col int
		value    *pb.Scalar
	}
	edit := func(cells ...cell) model.Batch {
		rows := base()
		for _, c := range cells {
			rows[c.row][c.col] = c.value
		}
		return batch(rows)
	}
	rows, empty := batch(base()), batch(nil)
	swap := edit(cell{0, 0, integer(i64, 2)}, cell{0, 1, integer(i64, 1)}, cell{1, 0, integer(i64, 2)}, cell{1, 1, integer(i64, 1)})
	difference := edit(cell{0, 1, integer(i64, 1)}, cell{1, 1, integer(i64, 1)}, cell{3, 1, integer(i64, 1)})
	nines := edit(cell{0, 4, integer(i32, 9)}, cell{1, 4, integer(i32, 9)}, cell{2, 4, integer(i32, 9)}, cell{3, 4, integer(i32, 9)})
	copied := edit(cell{0, 2, str("X")}, cell{1, 2, str("X")})
	coalesced := edit(cell{0, 0, integer(i64, 2)}, cell{0, 5, flag(false)}, cell{1, 0, integer(i64, 2)}, cell{1, 5, flag(false)},
		cell{2, 0, integer(i64, 0)}, cell{2, 5, null(boolean)}, cell{3, 0, integer(i64, 5)}, cell{3, 5, flag(false)})
	large := edit(cell{0, 2, str(fitting)}, cell{1, 2, str(fitting)}, cell{2, 2, str(fitting)}, cell{3, 2, str(fitting)})
	swapped := large.Wire()
	for _, row := range swapped.Rows {
		row.Values[2], row.Values[3] = row.Values[3], row.Values[2]
	}
	largeSwap, err := model.FreezeBatch(ctx, swapped)
	if err != nil {
		t.Fatal(err)
	}
	const (
		invalid     = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
		full        = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
		unsupported = pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
	)
	all, none, firstTwo := []bool{true, true, true, true}, []bool{false, false, false, false}, []bool{true, true, false, false}
	tests := []struct {
		name             string
		op, nodes, depth int
		image, want      model.Batch
		mask             []bool
		kind             pb.ErrorKind
	}{
		{name: "Success: swap reads original values; duplicates kept; NULL and binary mismatch retained", op: 0, nodes: 8, depth: 3, image: rows, want: swap, mask: firstTwo},
		{name: "Success: subtract original columns with NULL propagation", op: 16, nodes: 8, depth: 4, image: rows, want: difference, mask: all},
		{name: "Success: exact decimal threshold selects both duplicates for fixed and decimal replacement", op: 17, image: rows,
			want: edit(cell{0, 6, amount("-1")}, cell{1, 6, amount("-1")}, cell{0, 7, code(0xff, 0)}, cell{1, 7, code(0xff, 0)}), mask: firstTwo},
		{name: "Success: fixed byte ordering selects a decimal replacement", op: 18, image: rows, want: edit(cell{3, 6, high}), mask: []bool{false, false, false, true}},
		{name: "Error: NULL with a different fixed width on an empty input", op: 19, image: empty, kind: invalid},
		{name: "Success: omitted predicate selects every row", op: 1, image: rows, want: nines, mask: all},
		{name: "Success: case-distinct names resolve exactly under nocase collation", op: 2, image: rows, want: copied, mask: firstTwo},
		{name: "Success: NULL for a required field on no selected row", op: 4, image: rows, want: rows, mask: none},
		{name: "Success: COALESCE and a boolean value of NULL operands", op: 5, image: rows, want: coalesced, mask: all},
		{name: "Success: bound literal is a value, not SQL", op: 13, image: rows, want: edit(cell{3, 2, str(injected)}), mask: []bool{false, false, false, true}},
		{name: "Success: near-bound candidate", op: 14, image: rows, want: large, mask: all},
		{name: "Success: simultaneous text swap keeps a near-limit image within the candidate bound", op: 20,
			image: large, want: largeSwap, mask: all},
		{name: "Success: typed empty input still compiles its predicate", op: 0, image: empty, want: empty, mask: []bool{}},
		{name: "Error: selected NULL for a required field", op: 3, image: rows, kind: invalid},
		{name: "Error: INT32 literal is not coerced to INT64", op: 6, image: rows, kind: invalid},
		{name: "Error: INT64 field is not coerced to INT32", op: 7, image: rows, kind: invalid},
		{name: "Error: target field ID absent from schema", op: 8, image: rows, kind: invalid},
		{name: "Error: non-boolean predicate", op: 9, image: rows, kind: invalid},
		{name: "Error: aggregate value unsupported", op: 10, image: rows, kind: unsupported},
		{name: "Error: target with same name in another namespace", op: 11, image: rows, kind: invalid},
		{name: "Error: target name comparison is exact", op: 12, image: rows, kind: invalid},
		{name: "Error: worst case exceeds the candidate bound even with nothing selected", op: 15, image: rows, kind: full},
		{name: "Error: DELETE is not an UPDATE", op: deleteOp, image: rows, kind: invalid},
		{name: "Error: operation absent", op: len(wire.Operations), image: rows, kind: invalid},
		{name: "Error: negative index", op: -1, image: rows, kind: invalid},
		{name: "Error: scan, predicate, assignments and values are charged", op: 0, nodes: 7, depth: 3, image: rows, kind: full},
		{name: "Error: values begin at depth three", op: 1, depth: 2, image: rows, kind: full},
	}
	for _, test := range tests {
		c, err := compile.New(ctx, compile.Limits{Nodes: cmp.Or(test.nodes, 64), Depth: cmp.Or(test.depth, 8)})
		if err != nil {
			t.Fatal(err)
		}
		args := compile.UpdateCandidateArgs{Request: req, Operation: test.op, Table: tb.Immutable(), Before: test.image}
		got, mask, err := native.ReadUpdateCandidate(ctx, native.UpdateCandidateInput{Database: db, Compiler: c, Rows: args})
		if test.kind != 0 {
			d := errors.Details(err)
			if got.Wire() != nil || mask != nil || d.GetKind() != test.kind || !d.GetPermanent() {
				t.Errorf("%s: partial candidate or wrong refusal: %d rows %v: %v", test.name, got.NumRows(), mask, err)
			}
		} else if err != nil || mask == nil || !slices.Equal(mask, test.mask) || !proto.Equal(got.Wire(), test.want.Wire()) {
			t.Errorf("%s: got mask %v, want %v: %v", test.name, mask, test.mask, err)
		}
	}
	c, err := compile.New(ctx, compile.Limits{Nodes: 64, Depth: 8})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range [][]bool{firstTwo, {false, false, false, true}} {
		args := compile.DeleteMarksArgs{Request: req, Operation: deleteOp + i, Table: tb.Immutable(), Before: rows}
		got, err := native.ReadDeleteMarks(ctx, native.DeleteMarksInput{Database: db, Compiler: c, Rows: args})
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("DELETE operation %d: marks %v, want %v: %v", args.Operation, got, want, err)
		}
	}
	stmt, err := c.UpdateCandidate(ctx, compile.UpdateCandidateArgs{Request: req, Operation: 13, Table: tb.Immutable(), Before: rows})
	bound := false
	for _, arg := range stmt.Args.All() {
		bound = bound || arg == injected
	}
	if err != nil || !bound || strings.Contains(stmt.Query.String(), injected) || !strings.HasPrefix(stmt.Query.String(), "WITH ") ||
		strings.Contains(stmt.Query.String(), "UPDATE") {
		t.Fatalf("UPDATE candidate must be a read-only statement with bound values: %v %v", stmt.Query, err)
	}
}
