package duckdb

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// DeleteMarksInput supplies native resources and a bounded pre-operation image for one frozen DELETE.
type DeleteMarksInput struct {
	// Database is a caller-owned isolated, resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler resolves the predicate against Rows.Table and enforces expression limits.
	Compiler *compile.Compiler
	// Rows must meet [compile.DeleteMarksArgs]'s identity, protection and completeness contract.
	Rows compile.DeleteMarksArgs
}

// ReadDeleteMarks returns a fresh direct-selection mask only after a complete bijection from native BIGINT
// positions to non-NULL BOOLEAN decisions and successful query cleanup. Result order need not match input
// order. Empty typed input succeeds with a non-nil empty mask. Malformed results, execution, close and
// cancellation errors discard every position. It does not expand cascades, authorize or execute a delete.
func ReadDeleteMarks(ctx context.Context, a DeleteMarksInput) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.Compiler == nil || a.Database == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("delete marks require native resources"))
	}
	stmt, err := a.Compiler.DeleteMarks(ctx, a.Rows)
	if err != nil {
		return nil, err
	}
	return scanDeleteMarks(ctx, a.Database, stmt, a.Rows.Before.NumRows())
}

// scanDeleteMarks reads the compiler's bounded two-column result directly into a private positional mask.
// It does not convert native values, expose partial decisions or interpret a missing position as false.
func scanDeleteMarks(ctx context.Context, db *sqldb.DB, stmt engine.Statement, n int) (out []bool, err error) {
	rows, err := db.Query(ctx, stmt.Query, stmt.Args.Copy()...)
	if err != nil {
		return nil, projectionError(ctx, err)
	}
	defer func() {
		if err = finishObservation(ctx, rows, err); err != nil {
			out = nil
		}
	}()
	cols, err := rows.ColumnTypes()
	if err != nil {
		return nil, projectionError(ctx, err)
	}
	if len(cols) != 2 || cols[0].DatabaseTypeName() != "BIGINT" || cols[1].DatabaseTypeName() != "BOOLEAN" {
		return nil, projectionError(ctx, errors.New("unexpected delete mark columns"))
	}
	mask, seen := make([]bool, n), make([]bool, n)
	count := 0
	var p, m any
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := rows.Scan(&p, &m); err != nil {
			return nil, projectionError(ctx, err)
		}
		pos, ok := p.(int64)
		mark, present := m.(bool)
		if !ok || !present || pos < 0 || pos >= int64(n) || seen[pos] {
			return nil, projectionError(ctx, errors.New("invalid or duplicate delete mark position or missing decision"))
		}
		seen[pos], mask[pos] = true, mark
		count++
	}
	if err := endSingleResult(ctx, rows); err != nil {
		return nil, err
	}
	if count != n {
		return nil, projectionError(ctx, errors.New("delete mark cardinality differs from input"))
	}
	return mask, nil
}
