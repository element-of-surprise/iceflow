// Package duckdb_test probes a candidate native driver without linking it into the service.
package duckdb_test

import (
	"slices"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// openMemory opens an independent, single-connection in-memory database with external access disabled.
func openMemory(t *testing.T) *sqldb.DB {
	t.Helper()
	db, err := sqldb.Open("duckdb", "?threads=1&enable_external_access=false", sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

// TestPreparedProjection compiles a real Iceflow plan and executes its bound statement in a disposable in-memory
// database. The native values are checked by type as well as value; NULL must not become a zero value.
func TestPreparedProjection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	const text = `a'; SELECT 'wrong answer'; --`
	literal := func(primitive pb.PrimitiveType, value *pb.Scalar) *pb.Expression {
		value.Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: primitive}}
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: value}}
	}
	null := literal(pb.PrimitiveType_PRIMITIVE_TYPE_STRING, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}})
	str := literal(pb.PrimitiveType_PRIMITIVE_TYPE_STRING, &pb.Scalar{Value: &pb.Scalar_Text{Text: text}})
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	var q pb.QueryPlan
	for _, expr := range []*pb.Expression{
		literal(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, &pb.Scalar{Value: &pb.Scalar_Boolean{Boolean: true}}),
		literal(pb.PrimitiveType_PRIMITIVE_TYPE_INT32, &pb.Scalar{Value: &pb.Scalar_Integer{Integer: -2147483648}}),
		literal(pb.PrimitiveType_PRIMITIVE_TYPE_INT64, &pb.Scalar{Value: &pb.Scalar_Integer{Integer: 9223372036854775807}}),
		str, null, call(pb.Function_FUNCTION_EQUAL, null, str), call(pb.Function_FUNCTION_IS_DISTINCT_FROM, null, str),
	} {
		q.Select = append(q.Select, &pb.Projection{Label: "duplicate", Expression: expr})
	}
	plan, err := model.FreezeQuery(ctx, &q)
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := c.Query(ctx, compile.QueryArgs{Plan: plan})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := db.Prepare(ctx, stmt.Query)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := prepared.Close(); err != nil {
			t.Error(err)
		}
	}()
	rows, err := prepared.Query(ctx, stmt.Args.Copy()...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
	}()
	want := []any{true, int32(-2147483648), int64(9223372036854775807), text, nil, nil, true}
	got, dest := make([]any, len(want)), make([]any, len(want))
	for i := range dest {
		dest[i] = &got[i]
	}
	if !rows.Next() {
		t.Fatalf("missing projection: %v", rows.Err())
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) || rows.Next() || rows.Err() != nil {
		t.Fatalf("native result %#v, want %#v; rows error %v", got, want, rows.Err())
	}
}
