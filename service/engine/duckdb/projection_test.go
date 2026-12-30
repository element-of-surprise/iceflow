package duckdb

import (
	"database/sql/driver"
	"io"
	"math/big"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// TestProjectTableSchemaLimit checks that whole-table projection refuses an oversized declaration before even
// freezing the field selection. No native connection is needed to classify this permanent capacity refusal.
func TestProjectTableSchemaLimit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	table := model.Table{Name: model.NewTableName("fixture", "t")}
	batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "k", Type: typ}}}})
	if err != nil {
		t.Fatal(err)
	}
	table.Schema, err = model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{
		Id: 1, Name: "k", Type: typ, Documentation: strings.Repeat("x", 4*sizes.MiB),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := ProjectTable(ctx, nil, nil, compile.RowsSource{Table: table.Immutable(), Batch: batch}, 1024)
	if got != (model.Batch{}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !errors.Is(err, errors.ErrPermanent) {
		t.Fatalf("oversized schema reached the compute boundary: %v, %v", got, err)
	}
}

// TestProjectTableRowBudget checks that a one-byte shortfall prevents native execution while an exact fit still runs.
func TestProjectTableRowBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "n", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: typ}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: 42}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	table := model.Table{ID: model.TableID{1}, Name: model.NewTableName("ns", "t"), Schema: schema, Metadata: model.ObjectRef{Location: "fixture"}}
	src := compile.RowsSource{Table: table.Immutable(), Batch: batch}
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 4})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		delta   int
		wantErr bool
	}{
		{"Error: one byte short", -1, true},
		{"Success: exact encoded fit", 0, false},
	} {
		conn := &countConnector{result: &countRows{left: 1, value: 42}}
		db, err := sqldb.OpenConnector(conn, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		got, err := ProjectTable(ctx, db, compiler, src, int64(batch.EncodedBytes()+test.delta))
		if closeErr := db.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if test.wantErr {
			if got.Wire() != nil || conn.calls != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Errorf("%s: native calls %d, got %v, %v", test.name, conn.calls, got, err)
			}
		} else if err != nil || conn.calls != 1 || !got.Wire().EqualVT(batch.Wire()) {
			t.Errorf("%s: native calls %d, got %v, %v", test.name, conn.calls, got, err)
		}
	}
}

// TestProjectionTime refuses driver values that would lose a day, zone, civil year or submicrosecond precision.
func TestProjectionTime(t *testing.T) {
	t.Parallel()
	const clock, wall, instant = pb.PrimitiveType_PRIMITIVE_TYPE_TIME, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ
	start := time.Time{}
	for _, test := range []struct {
		name  string
		kind  pb.PrimitiveType
		value time.Time
	}{
		{"Error: DuckDB 24:00 is not midnight", clock, start.Add(24 * time.Hour)},
		{"Error: preceding day", clock, start.Add(-time.Microsecond)},
		{"Error: submicrosecond precision", clock, start.Add(time.Nanosecond)},
		{"Error: not in driver UTC location", clock, start.In(time.FixedZone("other", 0))},
		{"Error: timestamp has year zero", wall, start.Add(-time.Microsecond)},
		{"Error: timestamp nanoseconds would truncate", wall, start.Add(time.Nanosecond)},
		{"Error: timestamp instant has year 10000", instant, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"Error: unexpected native timestamp zone", instant, start.In(time.FixedZone("other", 3600))},
	} {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}
		got, err := projectionCell(t.Context(), typ, test.value)
		if err == nil || got != nil {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}

// payloadRows lends the same immutable string for each row and trims its last row to a precise byte boundary.
type payloadRows struct {
	countRows
	text string
	trim int
	tail []byte
	id   []byte
}

// Columns describes the text, integer, nullable BLOB and nullable UUID outputs.
func (*payloadRows) Columns() []string { return []string{"text", "integer", "blob", "uuid"} }

// ColumnTypeDatabaseTypeName reports the expected type even for the all-NULL column.
func (*payloadRows) ColumnTypeDatabaseTypeName(i int) string {
	if i == 1 {
		return "BIGINT"
	}
	if i == 2 {
		return "BLOB"
	}
	if i == 3 {
		return "UUID"
	}
	return "VARCHAR"
}

// Next yields the configured strings and optional final BLOB and UUID without allocating a separate string per row.
func (r *payloadRows) Next(dest []driver.Value) error {
	if r.left == 0 {
		return io.EOF
	}
	r.left--
	dest[0] = r.text
	dest[1], dest[2], dest[3] = int64(1), nil, nil
	if r.left == 0 {
		dest[0] = r.text[:len(r.text)-r.trim]
		if r.tail != nil {
			dest[2] = r.tail
		}
		if r.id != nil {
			dest[3] = r.id
		}
	}
	return nil
}

// TestProjectionPayload charges every occurrence of multibyte text, labels, BLOB and UUID bytes, but not integers or NULLs.
// The encoded limit has room; neither a fixed-limit refusal nor failed cleanup may deliver a partial batch.
func TestProjectionPayload(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const label = "é"
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	num := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	bin := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	id := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}
	s, err := model.FreezeResultSchema(ctx, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: label, Type: typ}, {Type: num}, {Type: bin}, {Type: id}}})
	if err != nil {
		t.Fatal(err)
	}
	stmt := engine.Statement{Query: safe.NewSafe("SELECT 'fixture'"), Result: s}
	text := strings.Repeat("é", (sizes.MiB-2)/2) + "ab"
	fault := errors.New("native close refused")
	tests := []struct {
		name     string
		trim     int
		wantErr  bool
		closeErr error
		tail     []byte
		id       []byte
	}{
		{"Success: exactly 64 MiB including label", len(label), false, nil, nil, nil},
		{"Error: expanded payload exceeds fixed limit by one byte", len(label) - 1, true, nil, nil, nil},
		{"Error: payload refusal survives native close fault", len(label) - 1, true, fault, nil, nil},
		{"Error: final BLOB byte exceeds remaining budget", len(label), true, nil, []byte{0xff}, nil},
		{"Success: final zero UUID exactly fits", len(label) + 16, false, nil, nil, make([]byte, 16)},
		{"Error: final zero UUID has only fifteen bytes of room", len(label) + 16, true, nil, []byte{0xff}, make([]byte, 16)},
	}
	for _, test := range tests {
		rows := &payloadRows{countRows: countRows{left: 64, close: test.closeErr}, text: text, trim: test.trim, tail: test.tail, id: test.id}
		db, err := sqldb.OpenConnector(&countConnector{result: rows}, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		got, err := collect(ctx, db, stmt, 64, 65*sizes.MiB)
		if closeErr := db.Close(); closeErr != nil || rows.closes != 1 {
			t.Fatalf("%s: native closes %d, db close %v", test.name, rows.closes, closeErr)
		}
		if test.wantErr {
			d := errors.Details(err)
			if got.Wire() != nil || !d.GetPermanent() || d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED ||
				errors.Is(err, fault) != (test.closeErr != nil) {
				t.Errorf("%s: partial result or wrong refusal: %v", test.name, err)
			}
		} else if err != nil || got.NumRows() != 64 {
			t.Errorf("%s: %d rows, error %v", test.name, got.NumRows(), err)
		}
	}
}

// TestNativeTextFault requires malformed native text to be an engine fault, not a malformed caller request.
func TestNativeTextFault(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	cell, err := projectionCell(ctx, typ, "\xff")
	if cell != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
		t.Fatalf("malformed native VARCHAR yielded %v, %v", cell, err)
	}
}

// TestObservedCount distinguishes a verified zero from an unusable native result for two input rows.
func TestObservedCount(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		count     int64
		rows      int
		null, i32 bool
		wantErr   bool
	}{
		{"Success: no violations", 0, 1, false, false, false},
		{"Success: every input row violates", 2, 1, false, false, false},
		{"Error: count missing", 0, 0, false, false, true},
		{"Error: NULL count", 0, 1, true, false, true},
		{"Error: count in wrong integer width", 0, 1, false, true, true},
		{"Error: negative count", -1, 1, false, false, true},
		{"Error: exceeds input rows", 3, 1, false, false, true},
		{"Error: two aggregate rows", 0, 2, false, false, true},
	}
	for _, test := range tests {
		k := pb.PrimitiveType_PRIMITIVE_TYPE_INT64
		if test.i32 {
			k = pb.PrimitiveType_PRIMITIVE_TYPE_INT32
		}
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: k}}
		w := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "violations", Type: typ}}}}
		for range test.rows {
			cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: test.count}}
			if test.null {
				cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
			}
			w.Rows = append(w.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
		}
		b, err := model.FreezeBatch(t.Context(), w)
		if err != nil {
			t.Fatal(err)
		}
		got, err := observedCount(t.Context(), b, 2)
		if test.wantErr {
			if err == nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL || got != 0 {
				t.Fatalf("%s: usable count or wrong failure: %d %v", test.name, got, err)
			}
		} else if err != nil || got != test.count {
			t.Fatalf("%s: count %d, want %d: %v", test.name, got, test.count, err)
		}
	}
}

// TestCountDelivery refuses a count invalidated by its input bound, output shape or caller cancellation.
func TestCountDelivery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		width, input int
		cancel       bool
		want         pb.ErrorKind
	}{
		{"Error: positive count for empty input", 1, 0, false, pb.ErrorKind_ERROR_KIND_INTERNAL},
		{"Error: extra value beside the count", 2, 2, false, pb.ErrorKind_ERROR_KIND_INTERNAL},
		{"Error: cancellation before delivery", 1, 2, true, pb.ErrorKind_ERROR_KIND_CANCELED},
	}
	for _, test := range tests {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
		row := &pb.Row{}
		w := &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{row}}
		for range test.width {
			w.Schema.Columns = append(w.Schema.Columns, &pb.ResultColumn{Label: "violations", Type: typ})
			row.Values = append(row.Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 1}})
		}
		b, err := model.FreezeBatch(t.Context(), w)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.cancel {
			cancel()
		}
		n, err := observedCount(ctx, b, test.input)
		cancel()
		if n != 0 || err == nil || errors.Details(err).GetKind() != test.want {
			t.Fatalf("%s: count %d, err %v", test.name, n, err)
		}
	}
}

// TestProjectionCell refuses implicit native conversions, including narrowing an in-range value of the wrong width.
func TestProjectionCell(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	id := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 2, Scale: 1}}}
	tests := []struct {
		name    string
		typ     *pb.DataType
		value   any
		wantErr bool
	}{
		{"Success: native integer", typ, int32(-1), false},
		{"Success: typed null", typ, nil, false},
		{"Error: wrong integer width", typ, int64(-1), true},
		{"Error: string containing a number", typ, "-1", true},
		{"Error: typed nil pointer", typ, (*int32)(nil), true},
		{"Error: decimal coefficient exceeds selected precision", decimal, big.NewInt(-100), true},
		{"Error: typed nil coefficient is not SQL NULL", decimal, (*big.Int)(nil), true},
		{"Error: decimal cannot use a floating-point native value", decimal, 1.25, true},
		{"Error: short native UUID", id, make([]byte, 15), true},
		{"Error: long native UUID", id, make([]byte, 17), true},
		{"Error: native BLOB does not match fixed width", &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}, make([]byte, 15), true},
	}
	for _, test := range tests {
		got, err := projectionCell(t.Context(), test.typ, test.value)
		if (err != nil) != test.wantErr || (got == nil) != test.wantErr {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
		if !test.wantErr && (got.Type != test.typ || (got.GetNull() != nil) != (test.value == nil) || test.value != nil && got.GetInteger() != -1) {
			t.Errorf("%s: got %v", test.name, got)
		}
	}
}
