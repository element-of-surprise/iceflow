package duckdb

import (
	"database/sql/driver"
	"io"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// countConnector provides one scripted result for a query, without registering a global driver.
type countConnector struct {
	result driver.Rows
	calls  int
}

// Connect supplies a connection owned by this test's database.
func (c *countConnector) Connect(context.Context) (driver.Conn, error) {
	return countConn{owner: c}, nil
}

// Driver returns the connector itself; tests require Connect, never Open by name.
func (c *countConnector) Driver() driver.Driver { return c }

// Open refuses a connection outside the explicitly supplied connector.
func (*countConnector) Open(string) (driver.Conn, error) { return nil, errors.New("unexpected Open") }

// countConn supports only the synchronous query and close used by the fixture.
type countConn struct {
	owner *countConnector
}

// Prepare refuses a separate native prepare; the count uses QueryContext once.
func (countConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unexpected Prepare") }

// Begin refuses transactions on the scripted connection.
func (countConn) Begin() (driver.Tx, error) { return nil, errors.New("unexpected Begin") }

// Close releases the connection, which owns no external resources.
func (countConn) Close() error { return nil }

// QueryContext records the call and transfers its one result to database/sql.
func (c countConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	c.owner.calls++
	return c.owner.result, nil
}

// countRows returns a scripted number of BIGINT rows before EOF or the specified iteration error.
type countRows struct {
	left, closes int
	value        int64
	next, close  error
	more         bool
	transition   error
	onValue      func()
}

// HasNextResultSet keeps the first result open at EOF when a test schedules another result set.
func (r *countRows) HasNextResultSet() bool { return r.more }

// NextResultSet enters one empty second set, or reports the scheduled transition failure.
func (r *countRows) NextResultSet() error {
	if !r.more {
		return io.EOF
	}
	r.more = false
	return r.transition
}

// Columns describes the one aggregate result column.
func (*countRows) Columns() []string { return []string{"violations"} }

// ColumnTypeDatabaseTypeName reports the aggregate's exact native type.
func (*countRows) ColumnTypeDatabaseTypeName(int) string { return "BIGINT" }

// Next reports the configured count, then the scheduled failure or end of rows.
func (r *countRows) Next(dest []driver.Value) error {
	if r.left > 0 {
		r.left--
		dest[0] = r.value
		if r.onValue != nil {
			r.onValue()
		}
		return nil
	}
	if r.next != nil {
		return r.next
	}
	return io.EOF
}

// Close counts observable native cleanup attempts, including one performed by database/sql at natural EOF.
func (r *countRows) Close() error {
	r.closes++
	return r.close
}

// countFixture returns an otherwise valid one-row CHECK input without a database.
func countFixture(t *testing.T) CheckInput {
	t.Helper()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "ok", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	e := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000007", Name: "rule",
		Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: e}}})
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{ID: model.TableID{1}, Schema: s, Metadata: model.ObjectRef{Location: "fixture-only"}, Constraints: []model.Constraint{r}}
	batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "ok", Type: typ}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Boolean{Boolean: false}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: 2})
	if err != nil {
		t.Fatal(err)
	}
	return CheckInput{Compiler: c, Table: tb.Immutable(), Key: model.NewConstraintKey(tb.ID, r.ID()), Batch: batch}
}

// TestCheckMergeSource distinguishes a proven conflicting group from a native cleanup failure and requires
// a missing legacy key to fail before the database sees a query.
func TestCheckMergeSource(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := countFixture(t)
	tab := base.Table.Mutable()
	tab.Name = model.NewTableName("n", "t")
	id := base.Key.Constraint()
	k, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: id, Name: "pk", Definition: &pb.Constraint_PrimaryKey{
		PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}}})
	if err != nil {
		t.Fatal(err)
	}
	tab.Constraints = []model.Constraint{k}
	col := func(alias string) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Binding: alias, Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	}
	c, err := compile.New(ctx, compile.Limits{Nodes: 5, Depth: 2})
	if err != nil {
		t.Fatal(err)
	}
	fault := errors.New("native close failed")
	for _, test := range []struct {
		name        string
		count       int64
		close       error
		legacy      bool
		wantKind    pb.ErrorKind
		wantQueries int
	}{
		{"Success: clean empty conflict count", 0, nil, false, 0, 1},
		{"Error: positive count names the selected key", 1, nil, false, pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, 1},
		{"Error: failed close after positive count", 1, fault, false, pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: impossible positive count", 2, nil, false, pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: legacy request starts no scan", 0, nil, true, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT, 0},
	} {
		result := &countRows{left: 1, value: test.count, close: test.close}
		source := &countConnector{result: result}
		db, err := sqldb.OpenConnector(source, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		m := &pb.Merge{TargetKey: &pb.ConstraintReference{ConstraintId: id, TableUuid: tab.ID.String()},
			Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}, Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: base.Batch.Wire()}},
			Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL,
				Arguments: []*pb.Expression{col("target"), col("source")}}}}}
		if test.legacy {
			m.TargetKey = nil
		}
		err = CheckMergeSource(ctx, MergeInput{Database: db, Compiler: c, Operation: m, Table: tab.Immutable()})
		if closeErr := db.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		d := errors.Details(err)
		if (err != nil) != (test.wantKind != 0) || err != nil && d.GetKind() != test.wantKind ||
			test.close != nil && !errors.Is(err, fault) || source.calls != test.wantQueries || result.closes != test.wantQueries ||
			test.wantKind == pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION && d.GetConstraintId() != id {
			t.Errorf("%s: queries %d, closes %d, error %v", test.name, source.calls, result.closes, err)
		}
	}
}

// TestCountCheckCleanup drives the real connector and collection path. Consumers must not interpret a count
// if the native cursor failed on its next row, on transition, at natural EOF, or while closing after an early refusal.
// Even an empty second result set invalidates the observation.
func TestCountCheckCleanup(t *testing.T) {
	t.Parallel()
	input := countFixture(t)
	fault := errors.New("native result failed")
	tests := []struct {
		name    string
		result  countRows
		wantErr bool
	}{
		{"Success: clean positive count", countRows{left: 1, value: 1}, false},
		{"Error: iteration after positive count", countRows{left: 1, value: 1, next: fault}, true},
		{"Error: native close at EOF", countRows{left: 1, value: 1, close: fault}, true},
		{"Error: native close after extra row", countRows{left: 2, value: 1, close: fault}, true},
		{"Error: unexpected second result after zero count", countRows{left: 1, more: true}, true},
		{"Error: native result transition after positive count", countRows{left: 1, value: 1, more: true, transition: fault}, true},
		{"Error: count exceeds one input row", countRows{left: 1, value: 2}, true},
	}
	for _, test := range tests {
		wantBoth := test.result.left > 1 && test.result.close != nil
		source := &countConnector{result: &test.result}
		db, err := sqldb.OpenConnector(source, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		input.Database = db
		n, err := CountCheck(t.Context(), input)
		if closeErr := db.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if source.calls != 1 || test.result.closes != 1 {
			t.Errorf("%s: queries %d, closes %d", test.name, source.calls, test.result.closes)
		}
		if test.wantErr {
			wantFault := test.result.next != nil || test.result.close != nil || test.result.transition != nil
			if n != 0 || errors.Is(err, fault) != wantFault || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
				t.Errorf("%s: count %d, lost native fault or wrong classification: %v", test.name, n, err)
			}
			if wantBoth {
				joined, ok := err.(interface{ Unwrap() []error })
				if !ok || len(joined.Unwrap()) != 2 || errors.Is(joined.Unwrap()[0], fault) ||
					errors.Details(joined.Unwrap()[0]).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL || !errors.Is(joined.Unwrap()[1], fault) {
					t.Errorf("%s: row-bound refusal and native close error must both survive: %v", test.name, err)
				}
			}
		} else if n != 1 || err != nil {
			t.Errorf("%s: count %d, error %v", test.name, n, err)
		}
	}
}

// TestCountCheckDependencies requires an invalid-argument refusal without a query for each missing dependency.
func TestCountCheckDependencies(t *testing.T) {
	t.Parallel()
	input := countFixture(t)
	source := &countConnector{result: &countRows{left: 1, value: 1}}
	db, err := sqldb.OpenConnector(source, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name     string
		database *sqldb.DB
		compiler *compile.Compiler
	}{
		{"Error: missing database", nil, input.Compiler},
		{"Error: missing compiler", db, nil},
	} {
		input.Database, input.Compiler = test.database, test.compiler
		n, err := CountCheck(t.Context(), input)
		if n != 0 || source.calls != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: count %d, queries %d, error %v", test.name, n, source.calls, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
