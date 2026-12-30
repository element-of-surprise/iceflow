package main

import (
	"io"
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// rowSource supplies one scripted PostgreSQL result to the reference reader.
type rowSource struct {
	pgx.Tx
	rows *scriptedRows
}

// Query returns the scripted rows without executing SQL.
func (s rowSource) Query(context.Context, string, ...any) (pgx.Rows, error) { return s.rows, nil }

// scriptedRows reports a valid first row, then a caller-specified raw row or terminal error.
type scriptedRows struct {
	pgx.Rows
	data       [][][]byte
	label      string
	read       int
	err        error
	closed     bool
	beforeNext func(int)
}

// FieldDescriptions declares two text columns with the fixture's duplicate label.
func (s *scriptedRows) FieldDescriptions() []pgconn.FieldDescription {
	return []pgconn.FieldDescription{{Name: s.label, DataTypeOID: 25}, {Name: s.label, DataTypeOID: 25}}
}

// Next notifies the optional observer of the number of rows already delivered, then advances.
func (s *scriptedRows) Next() bool {
	if s.beforeNext != nil {
		s.beforeNext(s.read)
	}
	if s.read == len(s.data) {
		return false
	}
	s.read++
	return true
}

// RawValues returns the current row, including its actual field count.
func (s *scriptedRows) RawValues() [][]byte { return s.data[s.read-1] }

// Err returns the scripted terminal error.
func (s *scriptedRows) Err() error { return s.err }

// Close records that the reader released this result.
func (s *scriptedRows) Close() { s.closed = true }

// BenchmarkReadQuerySchema measures decoding an empty two-column text result without PostgreSQL or network I/O.
func BenchmarkReadQuerySchema(b *testing.B) {
	ctx := b.Context()
	src := rowSource{rows: &scriptedRows{label: "x"}}
	b.ReportAllocs()
	for b.Loop() {
		got, err := readQuery(ctx, src, "SELECT", true)
		if err != nil || len(got.Columns) != 2 || got.Columns[1].Type != "string" {
			b.Fatal("lost result schema", err)
		}
	}
}

// TestReadQueryRows requires the exact described width even after a valid row. SQL NULL is an explicit
// field, not a missing field; a late error discards both the accepted row and its schema. Labels and cells must
// survive JSON encoding without replacement.
func TestReadQueryRows(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		label   string
		last    [][]byte
		err     error
		wantErr bool
	}{
		{"Success: empty text and explicit NULL", "\ufffd", [][]byte{{}, nil}, nil, false},
		{"Error: missing field is not NULL", "x", [][]byte{{}}, nil, true},
		{"Error: extra field has no column", "x", [][]byte{{}, nil, {}}, nil, true},
		{"Error: terminal failure after two complete rows", "x", [][]byte{{}, nil}, io.ErrUnexpectedEOF, true},
		{"Error: invalid UTF-8 label", "\xff", [][]byte{{}, nil}, nil, true},
		{"Error: invalid UTF-8 cell after a complete row", "x", [][]byte{{0xff}, nil}, nil, true},
	} {
		r := &scriptedRows{label: test.label, data: [][][]byte{{[]byte("first"), []byte("row")}, test.last}, err: test.err}
		got, err := readQuery(t.Context(), rowSource{rows: r}, "SELECT", true)
		if !r.closed || (err != nil) != test.wantErr || (test.err != nil && err != test.err) {
			t.Fatalf("%s: closed %t, err %v", test.name, r.closed, err)
		}
		if test.wantErr {
			if got.Rows != nil || got.Columns != nil {
				t.Errorf("%s: partial result %+v", test.name, got)
			}
		} else if len(got.Rows) != 2 || !got.Rows[1][0].IsSet() || got.Rows[1][0].V() != "" || got.Rows[1][1].IsSet() {
			t.Errorf("%s: lost empty text or NULL: %+v", test.name, got)
		}
	}
}

// TestReadQueryCancellation refuses a buffered row or clean end returned by the driver after cancellation.
func TestReadQueryCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		at      int
		ordered bool
	}{
		{"Error: next buffered row after cancellation", 1, true},
		{"Error: ordered query ends after cancellation", 2, true},
		{"Error: unordered query ends after cancellation", 2, false},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		rows := &scriptedRows{label: "x", data: [][][]byte{{nil, nil}, {nil, nil}}, beforeNext: func(n int) {
			if n == test.at {
				cancel()
			}
		}}
		got, err := readQuery(ctx, rowSource{rows: rows}, "SELECT", test.ordered)
		cancel()
		if err != context.Canceled || !rows.closed || got.Rows != nil || got.Columns != nil {
			t.Errorf("%s: result %+v, closed %t, err %v", test.name, got, rows.closed, err)
		}
	}
}
