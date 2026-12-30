package duckdb

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
)

// CheckInput supplies a single bounded materialized relation. Nothing here establishes that the batch contains
// all rows visible to the transaction or that the caller has permission to read them.
type CheckInput struct {
	// Database is a caller-owned isolated DuckDB with external access disabled and native resource limits set.
	Database *sqldb.DB
	// Compiler enforces the configured expression traversal limits.
	Compiler *compile.Compiler
	// Table is the caller's trusted hydrated overlay table, including its stored constraint definitions.
	Table model.ImTable
	// Key selects the exact table and constraint for this observation.
	Key model.ConstraintKey
	// Batch must contain the rows under examination in Table's stable field order.
	Batch model.Batch
}

// validate requires a database and compiler. The compiler verifies the key, table and batch before issuing SQL.
func (a CheckInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("constraint scan requires a database and compiler"))
	}
	return nil
}

// CountCheck returns the number of FALSE rows in Batch for Key, only after the native result closes successfully.
// A positive count is data, not an execution failure; zero is meaningful only with a nil error. It returns no
// proof, does not apply any other constraint, and neither modifies the table nor permits publication.
// Missing dependencies are InvalidArgument; compiler refusals propagate. Native faults and malformed counts are
// Internal unless cancellation intervenes. Cancellation observed before count delivery discards the result.
func CountCheck(ctx context.Context, a CheckInput) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := a.validate(ctx); err != nil {
		return 0, err
	}
	stmt, err := a.Compiler.CheckRows(ctx, a.Key, a.Table, a.Batch)
	if err != nil {
		return 0, err
	}
	return collectCount(ctx, a.Database, stmt, a.Batch.NumRows())
}

// RejectLocalViolation returns permanent ConstraintViolation with the stored rule's ID only after observing
// a verified positive count for CHECK, NOT NULL, UNIQUE or PRIMARY KEY. The caller must supply genuine
// candidate rows under the same authorized and protected overlay. Nil means only that this one batch did
// not witness this one violation; it is not a receipt, validation of omitted rows or permission to write.
// Compilation, execution, cleanup and cancellation failures are never converted to constraint violations.
// This checks the whole selected rule without consulting its transaction mode. Do not use the combined PK
// check for an immediate NULL-only check when uniqueness is deferred.
func RejectLocalViolation(ctx context.Context, a CheckInput) error {
	return rejectLocal(ctx, a, false)
}

// RejectPrimaryNullViolation rejects a verified NULL-bearing candidate row under a stored PK without
// rejecting duplicate non-NULL keys. It is the NULL-only counterpart to [RejectLocalViolation] for a caller
// that already determined uniqueness remains pending. Nil discharges neither uniqueness nor final validation.
// A non-PK rule is refused before execution; other refusal, cancellation and cleanup semantics are those of
// [RejectLocalViolation].
func RejectPrimaryNullViolation(ctx context.Context, a CheckInput) error {
	return rejectLocal(ctx, a, true)
}

// rejectLocal binds exactly the selected table-owned scan before executing it and classifying a verified result.
func rejectLocal(ctx context.Context, a CheckInput, primaryNullOnly bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	probe := a.Compiler.LocalRuleRows
	if primaryNullOnly {
		probe = a.Compiler.PrimaryKeyNullRows
	}
	stmt, err := probe(ctx, a.Key, a.Table, a.Batch)
	if err != nil {
		return err
	}
	return rejectCount(ctx, a.Database, stmt, a.Batch.NumRows(), a.Key.Constraint())
}

// rejectCount converts only a verified positive bounded count to a violation of the exact compiled definition.
func rejectCount(ctx context.Context, db *sqldb.DB, stmt engine.Statement, inputRows int, id string) error {
	n, err := collectCount(ctx, db, stmt, inputRows)
	if err != nil {
		return err
	}
	if n != 0 {
		return errors.ErrConstraintViolation(ctx, id, errors.New("candidate rows violate stored rule"))
	}
	return nil
}

// collectCount joins native cleanup before validating the count against the maximum number of input rows.
func collectCount(ctx context.Context, db *sqldb.DB, stmt engine.Statement, inputRows int) (int64, error) {
	b, err := collect(ctx, db, stmt, 1, sizes.KiB)
	if err != nil {
		return 0, err
	}
	return observedCount(ctx, b, inputRows)
}

// observedCount refuses missing, NULL, negative or impossible counts instead of interpreting them as zero.
func observedCount(ctx context.Context, b model.Batch, inputRows int) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	rows := b.Wire().GetRows()
	if len(rows) == 1 && len(rows[0].GetValues()) == 1 {
		cell := rows[0].Values[0]
		n, ok := cell.GetValue().(*pb.Scalar_Integer)
		if ok && cell.GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 && n.Integer >= 0 && n.Integer <= int64(inputRows) {
			return n.Integer, nil
		}
	}
	return 0, projectionError(ctx, errors.New("constraint scan returned no valid violation count for its input"))
}
