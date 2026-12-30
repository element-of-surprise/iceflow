package duckdb

import (
	"database/sql/driver"
	"io"
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
	"google.golang.org/protobuf/proto"
)

// updateRows returns scripted raw driver rows of any width, then EOF or the scheduled iteration failure.
type updateRows struct {
	countRows
	values  [][]driver.Value
	types   []string
	onClose func()
}

// Columns describes one unnamed result per declared native type.
func (r *updateRows) Columns() []string { return make([]string, len(r.types)) }

// ColumnTypeDatabaseTypeName reports the fixture's declared native type, even with no rows.
func (r *updateRows) ColumnTypeDatabaseTypeName(i int) string { return r.types[i] }

// Next copies the next raw driver row without conversion, then returns the scheduled end or failure.
func (r *updateRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		if r.next != nil {
			return r.next
		}
		return io.EOF
	}
	copy(dest, r.values[0])
	r.values = r.values[1:]
	return nil
}

// Close runs the scheduled cancellation, if any, before returning the fixture's cleanup result.
func (r *updateRows) Close() error {
	if r.onClose != nil {
		r.onClose()
	}
	return r.countRows.Close()
}

// TestScanUpdateCandidate applies native decisions to the caller's rows only after a complete, unique, in-range
// bijection with NULL values on every retained row and clean query cleanup. A selected NULL for a required target and
// a candidate over its encoded bound are permanent refusals, and a statement that does not describe its targets is
// refused before any query. No failure delivers a candidate or a mask.
func TestScanUpdateCandidate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	prim := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	i64, str, flag := prim(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), prim(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), prim(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
	schema := &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: i64, Required: true}, {Id: 2, Name: "note", Type: str},
		{Id: 3, Name: "memo", Type: str, Required: true}}}
	n := func(v int64) *pb.Scalar { return &pb.Scalar{Type: i64, Value: &pb.Scalar_Integer{Integer: v}} }
	s := func(v string) *pb.Scalar { return &pb.Scalar{Type: str, Value: &pb.Scalar_Text{Text: v}} }
	null := &pb.Scalar{Type: str, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	batch := func(rows ...[]*pb.Scalar) model.Batch {
		b := &pb.Batch{Schema: &pb.ResultSchema{}}
		for _, f := range schema.Fields {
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
	statement := func(types ...*pb.DataType) engine.Statement {
		r := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "row_pos", Type: i64}, {Label: "selected", Type: flag}}}
		for _, typ := range types {
			r.Columns = append(r.Columns, &pb.ResultColumn{Label: "value", Type: typ})
		}
		frozen, err := model.FreezeResultSchema(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		return engine.Statement{Query: safe.NewSafe("SELECT 1"), Result: frozen}
	}
	// Targets are in request order, memo before note, so results must not be applied by schema position.
	targets, native := []int32{3, 2}, []string{"BIGINT", "BOOLEAN", "VARCHAR", "VARCHAR"}
	stmt := statement(str, str)
	before := batch([]*pb.Scalar{n(1), s("a"), s("m0")}, []*pb.Scalar{n(2), null, s("m1")})
	want := batch([]*pb.Scalar{n(1), s("a"), s("m0")}, []*pb.Scalar{n(2), null, s("M")})
	large := strings.Repeat("w", 3*sizes.MiB)
	heavy := batch([]*pb.Scalar{n(1), s(large), s("m0")}, []*pb.Scalar{n(2), null, s("m1")})
	oversized := batch([]*pb.Scalar{n(1), s(large), s("m0")}, []*pb.Scalar{n(2), s(large), s("m1")})
	type row = []driver.Value
	selected, retained := row{int64(1), true, "M", nil}, row{int64(0), false, nil, nil}
	fault := errors.New("update candidate native fault")
	const (
		internal = pb.ErrorKind_ERROR_KIND_INTERNAL
		invalid  = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
		full     = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	)
	tests := []struct {
		name        string
		stmt        *engine.Statement
		before      *model.Batch
		rows        []row
		next, close error
		cancel      bool
		unchanged   bool
		wantErr     pb.ErrorKind
		wantCalls   int
	}{
		{name: "Success: reversed native order with a selected NULL for an optional target", rows: []row{selected, retained}, wantCalls: 1},
		{name: "Success: no selected positions reuse the checked immutable input", before: &heavy, rows: []row{{int64(1), false, nil, nil}, retained}, unchanged: true, wantCalls: 1},
		{name: "Error: no selected positions still enforce candidate size", before: &oversized, rows: []row{{int64(1), false, nil, nil}, retained}, wantErr: full, wantCalls: 1},
		{name: "Error: duplicate retained position", rows: []row{retained, retained}, wantErr: internal, wantCalls: 1},
		{name: "Error: missing position is not retained", rows: []row{selected}, wantErr: internal, wantCalls: 1},
		{name: "Error: extra decision", rows: []row{retained, selected, retained}, wantErr: internal, wantCalls: 1},
		{name: "Error: position at upper bound", rows: []row{retained, {int64(2), true, "M", nil}}, wantErr: internal, wantCalls: 1},
		{name: "Error: negative position", rows: []row{retained, {int64(-1), true, "M", nil}}, wantErr: internal, wantCalls: 1},
		{name: "Error: NULL position", rows: []row{retained, {nil, true, "M", nil}}, wantErr: internal, wantCalls: 1},
		{name: "Error: NULL decision", rows: []row{retained, {int64(1), nil, nil, nil}}, wantErr: internal, wantCalls: 1},
		{name: "Error: retained row with an assigned value", rows: []row{{int64(0), false, nil, "x"}, selected}, wantErr: internal, wantCalls: 1},
		{name: "Error: selected NULL for a required target", rows: []row{retained, {int64(1), true, nil, "n"}}, wantErr: invalid, wantCalls: 1},
		{name: "Error: candidate exceeds its encoded bound", before: &heavy, rows: []row{retained, {int64(1), true, strings.Repeat("v", 3*sizes.MiB/2), nil}},
			wantErr: full, wantCalls: 1},
		{name: "Error: iterator fault after every decision", rows: []row{selected, retained}, next: fault, wantErr: internal, wantCalls: 1},
		{name: "Error: close fault after every decision", rows: []row{selected, retained}, close: fault, wantErr: internal, wantCalls: 1},
		{name: "Error: canceled during close", rows: []row{selected, retained}, cancel: true, wantCalls: 1},
		{name: "Error: statement omits a target", stmt: new(statement(str)), rows: []row{selected, retained}, wantErr: internal},
		{name: "Error: statement value type differs from its target", stmt: new(statement(str, i64)), rows: []row{selected, retained}, wantErr: internal},
	}
	for _, test := range tests {
		tctx, cancel := context.WithCancel(ctx)
		rows := &updateRows{values: test.rows, types: native, countRows: countRows{next: test.next, close: test.close}}
		if test.cancel {
			rows.onClose = cancel
		}
		src := &countConnector{result: rows}
		db, err := sqldb.OpenConnector(src, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		st, in := stmt, before
		if test.stmt != nil {
			st = *test.stmt
		}
		if test.before != nil {
			in = *test.before
		}
		got, mask, err := scanUpdateCandidate(tctx, db, st, schema, in, targets)
		cancel()
		if cause := db.Close(); cause != nil {
			t.Fatal(cause)
		}
		if src.calls != test.wantCalls || rows.closes != test.wantCalls {
			t.Errorf("%s: calls %d closes %d", test.name, src.calls, rows.closes)
		}
		if test.wantErr == 0 && !test.cancel {
			if test.unchanged {
				if err != nil || got != in || !slices.Equal(mask, []bool{false, false}) {
					t.Errorf("%s: input not reused or unexpected mask %v: %v", test.name, mask, err)
				}
				continue
			}
			if err != nil || !slices.Equal(mask, []bool{false, true}) || !proto.Equal(got.Wire(), want.Wire()) {
				t.Errorf("%s: got mask %v: %v", test.name, mask, err)
			}
			continue
		}
		d := errors.Details(err)
		switch {
		case got.Wire() != nil || mask != nil:
			t.Errorf("%s: partial candidate %d rows mask %v: %v", test.name, got.NumRows(), mask, err)
		case test.cancel && !errors.Is(err, context.Canceled):
			t.Errorf("%s: got %v, want cancellation", test.name, err)
		case !test.cancel && d.GetKind() != test.wantErr:
			t.Errorf("%s: got %v, want %v", test.name, err, test.wantErr)
		case (test.next != nil || test.close != nil) && !errors.Is(err, fault):
			t.Errorf("%s: native fault hidden: %v", test.name, err)
		case (test.wantErr == invalid || test.wantErr == full) && !d.GetPermanent():
			t.Errorf("%s: caller would retry an unchanged refusal: %v", test.name, err)
		}
	}
}
