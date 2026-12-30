package duckdb

import (
	"database/sql/driver"
	"io"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// edgeRows scripts two native columns, their values and cleanup at EOF or after an early refusal.
type edgeRows struct {
	countRows
	values     [][2]driver.Value
	secondType string
	types      []string
	onClose    func()
}

// Columns describes the two positional results.
func (r *edgeRows) Columns() []string {
	if r.types != nil {
		return make([]string, len(r.types))
	}
	return []string{"parent_pos", "child_pos"}
}

// ColumnTypeDatabaseTypeName permits a fixture to report a wrong type even with no rows.
func (r *edgeRows) ColumnTypeDatabaseTypeName(i int) string {
	if r.types != nil {
		return r.types[i]
	}
	if i == 1 && r.secondType != "" {
		return r.secondType
	}
	return "BIGINT"
}

// Next copies the next raw driver pair without conversion, then returns the scheduled end or failure.
func (r *edgeRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		if r.next != nil {
			return r.next
		}
		return io.EOF
	}
	pair := r.values[0]
	dest[0], dest[1] = pair[0], pair[1]
	r.values = r.values[1:]
	if r.onValue != nil {
		r.onValue()
	}
	return nil
}

// Close runs the scheduled cancellation, if any, before returning the fixture's cleanup result.
func (r *edgeRows) Close() error {
	if r.onClose != nil {
		r.onClose()
	}
	return r.countRows.Close()
}

// TestEdgeObservationCut refuses malformed column declarations before reading any row and never delivers a set
// after cancellation during native iteration or at its natural close.
func TestEdgeObservationCut(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		types    []string
		cancelAt string
	}{
		{"Error: wrong parent column type", []string{"INTEGER", "BIGINT"}, ""},
		{"Error: missing child column", []string{"BIGINT"}, ""},
		{"Error: surplus column", []string{"BIGINT", "BIGINT", "BIGINT"}, ""},
		{"Error: canceled during first row", nil, "next"},
		{"Error: canceled on native close at EOF", nil, "close"},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		rows := &edgeRows{types: test.types}
		if test.cancelAt != "" {
			rows.values = [][2]driver.Value{{int64(0), int64(0)}}
		}
		switch test.cancelAt {
		case "next":
			rows.onValue = cancel
		case "close":
			rows.onClose = cancel
		}
		src := &countConnector{result: rows}
		db, err := sqldb.OpenConnector(src, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		got, err := scanDeleteEdges(ctx, db, engine.Statement{Query: safe.NewSafe("SELECT 0::BIGINT, 0::BIGINT")}, edgeBounds{parents: 1, children: 1, limit: 1})
		if cause := db.Close(); cause != nil {
			cancel()
			t.Fatal(cause)
		}
		cancel()
		if got != nil || src.calls != 1 || rows.closes != 1 || test.cancelAt != "" && !errors.Is(err, context.Canceled) || test.cancelAt == "" && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
			t.Errorf("%s: calls %d closes %d pairs %v: %v", test.name, src.calls, rows.closes, got, err)
		}
	}
}

// TestScanDeleteEdges ensures no native fault or bound refusal can deliver a partial adjacency.
func TestScanDeleteEdges(t *testing.T) {
	t.Parallel()
	fault := errors.New("native edge fault")
	valid := [2]driver.Value{int64(0), int64(1)}
	const internal = pb.ErrorKind_ERROR_KIND_INTERNAL
	tests := []struct {
		name        string
		pairs       [][2]driver.Value
		second      string
		next, close error
		kind        pb.ErrorKind
	}{
		{"Success: current child position is valid even beyond parent count", [][2]driver.Value{valid}, "", nil, nil, 0},
		{"Error: duplicate at limit is a bad result not exhaustion", [][2]driver.Value{valid, valid}, "", nil, nil, internal},
		{"Error: second valid pair exceeds budget", [][2]driver.Value{valid, {int64(0), int64(0)}}, "", nil, nil, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: parent one cannot take a child-only position", [][2]driver.Value{{int64(1), int64(0)}}, "", nil, nil, internal},
		{"Error: child at boundary", [][2]driver.Value{{int64(0), int64(2)}}, "", nil, nil, internal},
		{"Error: NULL position after valid pair", [][2]driver.Value{valid, {nil, int64(0)}}, "", nil, nil, internal},
		{"Error: driver string cannot convert to an integer", [][2]driver.Value{{int64(0), "1"}}, "", nil, nil, internal},
		{"Error: negative BIGINT", [][2]driver.Value{{int64(0), int64(-1)}}, "", nil, nil, internal},
		{"Error: wrong column type even with no pairs", nil, "INTEGER", nil, nil, internal},
		{"Error: iteration after valid pair", [][2]driver.Value{valid}, "", fault, nil, internal},
		{"Error: cleanup at EOF after valid pair", [][2]driver.Value{valid}, "", nil, fault, internal},
		{"Error: early decoder refusal retains close error", [][2]driver.Value{{nil, nil}}, "", nil, fault, internal},
	}
	stmt := engine.Statement{Query: safe.NewSafe("SELECT 0::BIGINT, 1::BIGINT")}
	for _, test := range tests {
		rows := &edgeRows{countRows: countRows{next: test.next, close: test.close}, values: test.pairs, secondType: test.second}
		src := &countConnector{result: rows}
		db, err := sqldb.OpenConnector(src, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		got, err := scanDeleteEdges(t.Context(), db, stmt, edgeBounds{parents: 1, children: 2, limit: 1})
		if closeErr := db.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		_, ok := got[DeleteEdge{Parent: 0, Child: 1}]
		if src.calls != 1 || rows.closes != 1 || test.kind == 0 && (err != nil || len(got) != 1 || !ok) ||
			test.kind != 0 && (got != nil || errors.Details(err).GetKind() != test.kind) ||
			(test.close != nil || test.next != nil) && !errors.Is(err, fault) {
			t.Errorf("%s: native calls %d closes %d pairs %v: %v", test.name, src.calls, rows.closes, got, err)
		}
	}
}
