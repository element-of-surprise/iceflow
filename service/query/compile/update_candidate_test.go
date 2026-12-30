package compile_test

import (
	"context"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestUpdateCandidate compiles one frozen UPDATE into a read-only observation whose values read only the decided
// relation's original fields under the row's own decision, with result columns in assignment order. Its size bound
// is charged per row, so one large row does not inflate the others, yet every refusal, including an input that
// cannot be bound and a candidate that could exceed its bound whatever is selected, returns no partial statement.
func TestUpdateCandidate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	i64, str := joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	fields := []*pb.Field{{Id: 1, Name: "id", Type: i64, Required: true}, {Id: 2, Name: "ID", Type: i64}, {Id: 3, Name: "note", Type: str},
		{Id: 4, Name: "memo", Type: str}}
	const itemsID = "00000000-0000-4000-8000-000000000002"
	items := joinTable(t, itemsID, "items", fields...)
	double := joinTable(t, itemsID, "items", &pb.Field{Id: 1, Name: "x", Type: joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64)})
	n := func(v int64) *pb.Scalar { return &pb.Scalar{Type: i64, Value: &pb.Scalar_Integer{Integer: v}} }
	s := func(v string) *pb.Scalar { return &pb.Scalar{Type: str, Value: &pb.Scalar_Text{Text: v}} }
	null := func(typ *pb.DataType) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	}
	lit := func(v *pb.Scalar) *pb.Expression { return &pb.Expression{Node: &pb.Expression_Literal{Literal: v}} }
	set := func(id int32, v *pb.Expression) *pb.Assignment { return &pb.Assignment{FieldId: id, Value: v} }
	target := &pb.TableIdentifier{Namespace: "sales", Name: "items"}
	big := strings.Repeat("w", sizes.MiB+sizes.KiB)
	updates := []*pb.Update{
		{Table: target, Assignments: []*pb.Assignment{set(2, joinCol("", 1)), set(1, joinNamed("items", "ID"))},
			Predicate: joinCall(pb.Function_FUNCTION_EQUAL, joinCol("", 3), lit(s("k")))},
		{Table: target, Assignments: []*pb.Assignment{set(3, lit(s("z")))}},
		{Table: target, Assignments: []*pb.Assignment{set(3, joinCall(pb.Function_FUNCTION_COALESCE,
			joinCall(pb.Function_FUNCTION_COALESCE, joinCol("", 3), joinCol("", 4)), lit(s(big))))},
			Predicate: lit(&pb.Scalar{Type: joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN), Value: &pb.Scalar_Boolean{}})},
		{Table: target, Assignments: []*pb.Assignment{set(4, joinCol("", 3))}},
		{Table: target, Assignments: []*pb.Assignment{set(2, joinCol("", 1))}},
		{Table: target, Assignments: []*pb.Assignment{set(2, joinCall(pb.Function_FUNCTION_ADD, joinCol("", 1), joinCol("", 1)))}},
		{Table: target, Assignments: []*pb.Assignment{set(3, joinCol("", 4)), set(4, joinCol("", 3))}},
	}
	wire := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "update", Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000},
		WriteSet: []*pb.TableIdentifier{target}}
	for _, u := range updates {
		wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Update{Update: u}})
	}
	req, err := model.FreezeRequest(ctx, model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "subject"}, wire)
	if err != nil {
		t.Fatal(err)
	}
	rows := func(count int, note string) [][]*pb.Scalar {
		var out [][]*pb.Scalar
		for i := range count {
			out = append(out, []*pb.Scalar{n(int64(i)), null(i64), s(note), null(str)})
		}
		return out
	}
	small := joinBatch(t, fields, rows(2, "k"))
	missing := rows(4, "")
	for _, row := range missing {
		row[2] = null(str)
	}
	allMissing := joinBatch(t, fields, missing)
	missing[0][3] = s("")
	note := strings.Repeat("x", 4*sizes.MiB)
	overhead := joinBatch(t, fields, rows(1, note)).EncodedBytes() - len(note)
	near := joinBatch(t, fields, rows(1, note[:len(note)-overhead-1]))
	if near.EncodedBytes() != 4*sizes.MiB-1 {
		t.Fatal("invalid near-limit arithmetic fixture")
	}
	// Four 0.9 MiB notes fit the input bound, but copying each into memo would not fit the candidate bound.
	copies := joinBatch(t, fields, rows(4, strings.Repeat("c", 9*sizes.MiB/10)))
	mixed := rows(2, strings.Repeat("m", 3*sizes.MiB/2))
	mixed[1][2], mixed[1][3] = mixed[1][3], mixed[1][2]
	// One 3.5 MiB row with small neighbors fits: a per-field worst case of four such rows would not.
	uneven := joinBatch(t, fields, append(rows(1, strings.Repeat("u", 7*sizes.MiB/2)), rows(3, "k")...))
	wide, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 64})
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	const (
		invalid     = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
		full        = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
		unsupported = pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
	)
	const decided = `, "_if_t1" AS (SELECT "_if_t0".*, `
	tests := []struct {
		name       string
		ctx        context.Context
		compiler   *compile.Compiler
		op         int
		table      *model.ImTable
		before     model.Batch
		wantSuffix string
		wantLabels []string
		wantErr    pb.ErrorKind
		canceled   bool
	}{
		{name: "Success: values read original fields under the row's decision in assignment order", op: 0, before: small,
			wantSuffix: decided + `(("_if_t0"."_if_f3" COLLATE "C" = CAST(? AS VARCHAR) COLLATE "C")) IS TRUE AS "_if_sel" FROM "_if_t0") SELECT "_if_t1"."_if_pos", ` +
				`"_if_t1"."_if_sel", CASE WHEN "_if_t1"."_if_sel" THEN "_if_t1"."_if_f1" END, CASE WHEN "_if_t1"."_if_sel" THEN ` +
				`"_if_t1"."_if_f2" END FROM "_if_t1"`,
			wantLabels: []string{"row_pos", "selected", "ID", "id"}},
		{name: "Success: omitted predicate selects every row", op: 1, before: small,
			wantSuffix: decided + `TRUE AS "_if_sel" FROM "_if_t0") SELECT "_if_t1"."_if_pos", "_if_t1"."_if_sel", ` +
				`CASE WHEN "_if_t1"."_if_sel" THEN CAST(? AS VARCHAR) END FROM "_if_t1"`,
			wantLabels: []string{"row_pos", "selected", "note"}},
		{name: "Success: one large row does not bound its neighbors", op: 4, before: uneven, wantLabels: []string{"row_pos", "selected", "ID"}},
		{name: "Success: swapping wide notes and NULL memos preserves the size of every row", op: 6, before: copies,
			wantLabels: []string{"row_pos", "selected", "note", "memo"}},
		{name: "Error: mixed row decisions exceed the byte limit although both whole images fit", op: 3,
			before: joinBatch(t, fields, mixed), wantErr: full},
		{name: "Error: uninitialized compiler", compiler: new(compile.Compiler), op: 1, before: small, wantErr: invalid},
		{name: "Error: canceled before compiling", ctx: canceled, op: 1, before: small, canceled: true},
		{name: "Error: input column differs from the target schema", op: 1, before: joinBatch(t, fields[:3], [][]*pb.Scalar{{n(1), null(i64), s("k")}}),
			wantErr: invalid},
		{name: "Error: input NULL in a required field", op: 1, before: joinBatch(t, fields, [][]*pb.Scalar{{null(i64), null(i64), s("k"), null(str)}}),
			wantErr: invalid},
		{name: "Error: input field type is not flat", op: 1, table: &double,
			before: joinBatch(t, double.GetSchema().Wire().GetFields(), nil), wantErr: unsupported},
		{name: "Error: input exceeds the cell bound", op: 1, before: joinBatch(t, fields, rows(1025, "k")), wantErr: full},
		{name: "Error: full-width arithmetic result could exceed the remaining byte", op: 5, before: near, wantErr: full},
		{name: "Error: input already exceeds the byte bound", op: 1, before: joinBatch(t, fields, rows(4, big)), wantErr: full},
		{name: "Success: one empty non-NULL input rules out the wide fallback for that row", op: 2,
			before: joinBatch(t, fields, missing), wantLabels: []string{"row_pos", "selected", "note"}},
		{name: "Error: COALESCE literal could exceed the candidate bound though nothing is selected", op: 2,
			before: allMissing, wantErr: full},
		{name: "Error: copied columns could exceed the candidate bound", op: 3, before: copies, wantErr: full},
	}
	for _, test := range tests {
		c, tctx, tab := wide, ctx, items
		if test.compiler != nil {
			c = test.compiler
		}
		if test.ctx != nil {
			tctx = test.ctx
		}
		if test.table != nil {
			tab = *test.table
		}
		stmt, err := c.UpdateCandidate(tctx, compile.UpdateCandidateArgs{Request: req, Operation: test.op, Table: tab, Before: test.before})
		if test.wantErr != 0 || test.canceled {
			d := errors.Details(err)
			switch {
			case err == nil || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil:
				t.Errorf("%s: partial statement or no refusal: %v", test.name, err)
			case test.canceled && !errors.Is(err, context.Canceled):
				t.Errorf("%s: got %v, want cancellation", test.name, err)
			case !test.canceled && d.GetKind() != test.wantErr:
				t.Errorf("%s: got %v, want %v", test.name, err, test.wantErr)
			case test.wantErr == full && !d.GetPermanent():
				t.Errorf("%s: caller would retry an UPDATE candidate that cannot fit", test.name)
			}
			continue
		}
		if err != nil || !stmt.Query.IsSafe() {
			t.Errorf("%s: incomplete statement or error: %v", test.name, err)
			continue
		}
		if got := stmt.Query.String(); !strings.HasPrefix(got, `WITH "_if_t0"("_if_f1", "_if_f2", "_if_f3", "_if_f4", "_if_pos") AS (VALUES `) ||
			!strings.HasSuffix(got, test.wantSuffix) {
			t.Errorf("%s: got %q", test.name, got)
		}
		cols := stmt.Result.Wire().GetColumns()
		var labels []string
		for i, col := range cols {
			labels = append(labels, col.Label)
			want := i64
			switch {
			case i == 1:
				want = joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
			case col.Label == "note" || col.Label == "memo":
				want = str
			}
			if !proto.Equal(col.Type, want) {
				t.Errorf("%s: column %d has type %v", test.name, i, col.Type)
			}
		}
		if strings.Join(labels, ",") != strings.Join(test.wantLabels, ",") {
			t.Errorf("%s: got labels %v, want %v", test.name, labels, test.wantLabels)
		}
	}
}
