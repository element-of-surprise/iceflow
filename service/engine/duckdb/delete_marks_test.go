package duckdb

import (
	"database/sql/driver"
	"io"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// denseMarks emits a compiler-sized reversed DELETE decision stream without rebuilding a fixture per iteration.
type denseMarks struct{ edgeRows }

// Next emits alternating marks with their original positions, followed by EOF.
func (r *denseMarks) Next(dest []driver.Value) error {
	if r.left == 0 {
		return io.EOF
	}
	r.left--
	dest[0], dest[1] = int64(r.left), r.left%2 == 0
	return nil
}

// BenchmarkScanDeleteMarks measures native result decoding and mask construction, excluding SQL compilation and I/O.
func BenchmarkScanDeleteMarks(b *testing.B) {
	ctx := b.Context()
	p := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	m := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	s, err := model.FreezeResultSchema(ctx, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "row_pos", Type: p}, {Label: "selected", Type: m}}})
	if err != nil {
		b.Fatal(err)
	}
	stmt := engine.Statement{Query: safe.NewSafe("SELECT 0::BIGINT, TRUE"), Result: s}
	rows := &denseMarks{edgeRows{secondType: "BOOLEAN"}}
	db, err := sqldb.OpenConnector(&countConnector{result: rows}, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
	}()
	b.ReportAllocs()
	for b.Loop() {
		rows.left = 4096
		got, err := scanDeleteMarks(ctx, db, stmt, rows.left)
		if err != nil || len(got) != 4096 || !got[0] || got[4095] {
			b.Fatal("invalid mask", err)
		}
	}
}

// TestScanDeleteMarks distinguishes reordered decisions from a missing, repeated, out-of-range or NULL position.
// Neither a complete-looking prefix nor cancellation at natural EOF may hide a cleanup failure or deliver a mask.
func TestScanDeleteMarks(t *testing.T) {
	t.Parallel()
	p := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	m := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	s, err := model.FreezeResultSchema(t.Context(), &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "row_pos", Type: p}, {Label: "selected", Type: m}}})
	if err != nil {
		t.Fatal(err)
	}
	stmt := engine.Statement{Query: safe.NewSafe("SELECT 0::BIGINT, TRUE"), Result: s}
	type pair = [2]driver.Value
	first, second := pair{int64(0), false}, pair{int64(1), true}
	fault := errors.New("delete mark native fault")
	tests := []struct {
		name        string
		rows        []pair
		next, close error
		cancel      bool
		wantErr     bool
	}{
		{"Success: reversed native result order", []pair{second, first}, nil, nil, false, false},
		{"Error: duplicate even when both marks are false", []pair{first, first}, nil, nil, false, true},
		{"Error: missing position is not false", []pair{second}, nil, nil, false, true},
		{"Error: extra decision", []pair{first, second, first}, nil, nil, false, true},
		{"Error: position at upper bound", []pair{first, {int64(2), true}}, nil, nil, false, true},
		{"Error: negative position", []pair{first, {int64(-1), true}}, nil, nil, false, true},
		{"Error: NULL position", []pair{first, {nil, true}}, nil, nil, false, true},
		{"Error: NULL mark", []pair{first, {int64(1), nil}}, nil, nil, false, true},
		{"Error: position of wrong native width", []pair{first, {int32(1), true}}, nil, nil, false, true},
		{"Error: text convertible to Boolean is not a decision", []pair{first, {int64(1), "true"}}, nil, nil, false, true},
		{"Error: iterator fault after both decisions", []pair{first, second}, fault, nil, false, true},
		{"Error: close fault after both decisions", []pair{first, second}, nil, fault, false, true},
		{"Error: canceled during close", []pair{first, second}, nil, nil, true, true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		rows := &edgeRows{values: test.rows, secondType: "BOOLEAN", countRows: countRows{next: test.next, close: test.close}}
		if test.cancel {
			rows.onClose = cancel
		}
		src := &countConnector{result: rows}
		db, err := sqldb.OpenConnector(src, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		got, err := scanDeleteMarks(ctx, db, stmt, 2)
		cancel()
		if cause := db.Close(); cause != nil {
			t.Fatal(cause)
		}
		if src.calls != 1 || rows.closes != 1 || (err != nil) != test.wantErr || test.wantErr && got != nil ||
			!test.wantErr && !slices.Equal(got, []bool{false, true}) || test.cancel && !errors.Is(err, context.Canceled) ||
			(test.close != nil || test.next != nil) && !errors.Is(err, fault) {
			t.Errorf("%s: calls %d closes %d mask %v: %v", test.name, src.calls, rows.closes, got, err)
		}
	}
}
