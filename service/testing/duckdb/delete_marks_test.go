package duckdb_test

import (
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	native "github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/safe"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestDeleteMarks reads genuine native position decisions with duplicate values, NULLs and nonbinary default
// collation. A user field called _if_pos is resolved by its stable ID, not mistaken for the generated position.
func TestDeleteMarks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation = 'nocase'")); err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "_if_pos", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{Name: model.NewTableName("test", "items"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "items"}, Schema: schema}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 7}}}}
	value := func(v string) *pb.Scalar { return &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: v}} }
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: value("x")}}
	match := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{col, lit}}}}
	table := &pb.TableIdentifier{Namespace: "test", Name: "items"}
	other := &pb.TableIdentifier{Namespace: "other", Name: "items"}
	caseName := &pb.TableIdentifier{Namespace: "test", Name: "Items"}
	wire := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "mark", Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000}, WriteSet: []*pb.TableIdentifier{table, other, caseName}}
	agg := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	named := match.CloneVT()
	named.GetCall().Arguments[0].GetColumn().Column = &pb.ColumnReference_Name{Name: "_if_pos"}
	named.GetCall().Arguments[0].GetColumn().Binding = "items"
	distinct := match.CloneVT()
	distinct.GetCall().Function = pb.Function_FUNCTION_IS_DISTINCT_FROM
	not := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT, Arguments: []*pb.Expression{match}}}}
	for _, d := range []*pb.Delete{{Table: table, Predicate: match}, {Table: table}, {Table: table, Predicate: col}, {Table: other},
		{Table: caseName}, {Table: table, Predicate: agg}, {Table: table, Predicate: named}, {Table: table, Predicate: distinct}, {Table: table, Predicate: not}} {
		wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Delete{Delete: d}})
	}
	update := &pb.Update{Table: table, Assignments: []*pb.Assignment{{FieldId: 7, Value: lit}}, Predicate: match}
	wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Update{Update: update}})
	less := match.CloneVT()
	less.GetCall().Function = pb.Function_FUNCTION_LESS
	wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table, Predicate: less}}})
	owner := model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "subject"}
	req, err := model.FreezeRequest(ctx, owner, wire)
	if err != nil {
		t.Fatal(err)
	}
	req.DeleteAt(0).Table.Name = "changed"
	req.DeleteAt(0).Predicate.GetCall().Arguments[1].GetLiteral().Value = &pb.Scalar_Text{Text: "changed"}
	input := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "_if_pos", Type: typ}}}}
	empty, err := model.FreezeBatch(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []*pb.Scalar{value("X"), value("x"), {Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, value("x")} {
		input.Rows = append(input.Rows, &pb.Row{Values: []*pb.Scalar{v}})
	}
	rows, err := model.FreezeBatch(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name      string
		op, nodes int
		image     model.Batch
		want      []bool
		kind      pb.ErrorKind
	}{
		{"Success: binary matching and NULL excluded", 0, 4, rows, []bool{false, true, false, true}, 0},
		{"Success: omitted predicate marks every position", 1, 1, rows, []bool{true, true, true, true}, 0},
		{"Success: typed empty still compiles predicate", 0, 4, empty, []bool{}, 0},
		{"Error: not a boolean even on empty input", 2, 4, empty, nil, invalid},
		{"Error: target with same name in another namespace", 3, 4, rows, nil, invalid},
		{"Error: target name comparison is exact", 4, 4, rows, nil, invalid},
		{"Error: aggregate predicate unsupported before execution", 5, 4, rows, nil, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Success: bound user field named like the position", 6, 4, rows, []bool{false, true, false, true}, 0},
		{"Success: NULL distinct from a string", 7, 4, rows, []bool{true, false, true, false}, 0},
		{"Success: NOT UNKNOWN remains unselected", 8, 5, rows, []bool{true, false, false, false}, 0},
		{"Error: UPDATE is not a DELETE", 9, 4, rows, nil, invalid},
		{"Success: binary less-than marks uppercase only", 10, 4, rows, []bool{true, false, false, false}, 0},
		{"Error: operation absent", 11, 4, rows, nil, invalid},
		{"Error: negative index", -1, 4, rows, nil, invalid},
		{"Error: predicate operands begin at depth three", 0, 4, rows, nil, full},
		{"Error: scan and both operands count", 0, 3, rows, nil, full},
	}
	for _, test := range tests {
		depth := 4
		if test.name == "Error: predicate operands begin at depth three" {
			depth = 2
		}
		c, err := compile.New(ctx, compile.Limits{Nodes: test.nodes, Depth: depth})
		if err != nil {
			t.Fatal(err)
		}
		args := compile.DeleteMarksArgs{Request: req, Operation: test.op, Table: tb.Immutable(), Before: test.image}
		got, err := native.ReadDeleteMarks(ctx, native.DeleteMarksInput{Database: db, Compiler: c, Rows: args})
		if test.kind != 0 {
			if got != nil || errors.Details(err).GetKind() != test.kind {
				t.Errorf("%s: partial marks or wrong refusal: %v %v", test.name, got, err)
			}
		} else if err != nil || got == nil || !slices.Equal(got, test.want) {
			t.Errorf("%s: got %v, want %v: %v", test.name, got, test.want, err)
		}
	}
	c, err := compile.New(ctx, compile.Limits{Nodes: 10, Depth: 4})
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := c.DeleteMarks(ctx, compile.DeleteMarksArgs{Request: req, Table: tb.Immutable(), Before: rows})
	if err != nil || !strings.Contains(stmt.Query.String(), `SELECT "_if_t0"."_if_pos",`) {
		t.Fatalf("DELETE must select the materialized position, not renumber the result: %v %v", stmt.Query, err)
	}
	q, err := model.FreezeQuery(ctx, &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: table}}},
		Filter: match, Select: []*pb.Projection{{Label: "value", Expression: col}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := native.ProjectRows(ctx, native.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tb.Immutable(), Batch: rows, Plan: q}, Bytes: 4096})
	if err != nil || got.NumRows() != 2 {
		t.Fatalf("SELECT and DELETE must use the same binary equality under nocase: %d rows: %v", got.NumRows(), err)
	}
	for _, r := range got.Wire().Rows {
		if r.Values[0].GetText() != "x" {
			t.Fatalf("SELECT matched %q instead of x", r.Values[0].GetText())
		}
	}
}
