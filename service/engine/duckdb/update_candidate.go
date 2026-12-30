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

const (
	// updateCandidateBytes is the inclusive encoded size of a returned candidate, the compiler's precheck bound.
	updateCandidateBytes = 4 * sizes.MiB
	// updateObservationBytes bounds the native observation: a retained row's NULL values encode no larger than its
	// original cells, so the candidate bound plus each of at most 4096 rows' position and decision suffices.
	updateObservationBytes = updateCandidateBytes + 4096*32
)

// UpdateCandidateInput supplies native resources and a bounded pre-operation image for one frozen UPDATE.
type UpdateCandidateInput struct {
	// Database is a caller-owned isolated, resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler resolves the predicate and assignments against Rows.Table and enforces expression limits.
	Compiler *compile.Compiler
	// Rows must meet [compile.UpdateCandidateArgs]'s identity, protection and completeness contract.
	Rows compile.UpdateCandidateArgs
}

// ReadUpdateCandidate returns one frozen UPDATE's fresh candidate post-operation batch and direct-selection mask,
// both indexed by Before's input order, as [compile.Compiler.UpdateCandidate] defines them. The candidate has
// Before's schema and every input row once, in order, including duplicates: a selected row has its assigned values
// and every other cell unchanged, and a retained row is unchanged. It returns them only after a complete bijection
// from native BIGINT positions to non-NULL BOOLEAN decisions, NULL values on every retained row and successful query
// cleanup. If nothing is selected the candidate reuses the immutable input. Empty typed input succeeds with
// an empty candidate and a non-nil empty mask.
//
// A NULL assigned to a selected row's required field is refused as permanent InvalidArgument, as an Iceberg write
// of it would be; it is not a ConstraintViolation and names no stored NOT NULL rule. A candidate over 4 MiB encoded
// is permanent ResourceExhausted. Malformed results, execution, close and cancellation errors return no data. It
// checks no stored constraint, expands no cascade, and neither authorizes, stages nor publishes a write.
func ReadUpdateCandidate(ctx context.Context, a UpdateCandidateInput) (model.Batch, []bool, error) {
	if err := ctx.Err(); err != nil {
		return model.Batch{}, nil, err
	}
	if a.Compiler == nil || a.Database == nil {
		return model.Batch{}, nil, errors.ErrInvalidArgument(ctx, errors.New("update candidate requires native resources"))
	}
	stmt, err := a.Compiler.UpdateCandidate(ctx, a.Rows)
	if err != nil {
		return model.Batch{}, nil, err
	}
	targets := a.Rows.Request.UpdateTargetIDs(a.Rows.Operation)
	return scanUpdateCandidate(ctx, a.Database, stmt, a.Rows.Table.GetSchema().Wire(), a.Rows.Before, targets)
}

// scanUpdateCandidate collects one bounded compiler-owned observation of targets, the assigned field IDs in result
// order, and applies it to before, whose columns are schema's fields. It never reads before's rows from native
// results: only selected target cells are replaced, so retention, order and multiplicity come from before itself.
func scanUpdateCandidate(ctx context.Context, db *sqldb.DB, stmt engine.Statement, schema *pb.Schema, before model.Batch, targets []int32) (model.Batch, []bool, error) {
	cols := stmt.Result.Wire().GetColumns()
	at := make(map[int32]int, len(schema.GetFields()))
	for i, f := range schema.GetFields() {
		at[f.Id] = i
	}
	mismatch := func() (model.Batch, []bool, error) {
		return model.Batch{}, nil, projectionError(ctx, errors.New("update candidate statement differs from its targets"))
	}
	if before == (model.Batch{}) || len(cols) != 2+len(targets) {
		return mismatch()
	}
	index := make([]int, len(targets))
	for j, id := range targets {
		i, ok := at[id]
		if !ok || !cols[2+j].Type.EqualVT(schema.Fields[i].Type) {
			return mismatch()
		}
		index[j] = i
	}
	n := before.NumRows()
	b, err := collect(ctx, db, stmt, n, updateObservationBytes)
	if err != nil {
		return model.Batch{}, nil, err
	}
	if n != b.NumRows() {
		return model.Batch{}, nil, projectionError(ctx, errors.New("update candidate cardinality differs from input"))
	}
	var after *pb.Batch
	mask, seen := make([]bool, n), make([]bool, n)
	required := false
	for _, row := range b.Wire().GetRows() {
		if err := ctx.Err(); err != nil {
			return model.Batch{}, nil, err
		}
		if len(row.Values) != 2+len(targets) {
			return model.Batch{}, nil, projectionError(ctx, errors.New("missing update candidate columns"))
		}
		pos, ok := row.Values[0].GetValue().(*pb.Scalar_Integer)
		mark, present := row.Values[1].GetValue().(*pb.Scalar_Boolean)
		if !ok || !present || pos.Integer < 0 || pos.Integer >= int64(n) || seen[pos.Integer] {
			return model.Batch{}, nil, projectionError(ctx, errors.New("invalid or duplicate update position or missing decision"))
		}
		seen[pos.Integer], mask[pos.Integer] = true, mark.Boolean
		if mark.Boolean && after == nil {
			after = before.Wire()
		}
		for j, cell := range row.Values[2:] {
			f := schema.Fields[index[j]]
			switch null := cell.GetNull() != nil; {
			case !mark.Boolean && !null:
				return model.Batch{}, nil, projectionError(ctx, errors.New("retained row has an assigned value"))
			case mark.Boolean:
				required = required || (null && f.Required)
				after.Rows[pos.Integer].Values[index[j]] = cell
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return model.Batch{}, nil, err
	}
	if required {
		return model.Batch{}, nil, errors.ErrInvalidArgument(ctx, errors.New("UPDATE assigns NULL to a required field"))
	}
	if after == nil {
		if before.EncodedBytes() > updateCandidateBytes {
			return model.Batch{}, nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
				errors.Join(errors.New("UPDATE candidate exceeds its encoded bound"), errors.ErrPermanent))
		}
		if err := ctx.Err(); err != nil {
			return model.Batch{}, nil, err
		}
		return before, mask, nil
	}
	candidate, err := model.FreezeBoundedBatch(ctx, after, updateCandidateBytes)
	if err != nil {
		return model.Batch{}, nil, err
	}
	return candidate, mask, nil
}
