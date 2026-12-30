package duckdb

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
)

// MergeInput supplies a trusted, hydrated target table and the typed operation to check on a caller-owned database.
type MergeInput struct {
	// Database is an isolated DuckDB with native limits set and external access disabled.
	Database *sqldb.DB
	// Compiler bounds the predicate traversal and materialized source scan.
	Compiler *compile.Compiler
	// Table supplies the selected overlay's identity, flat schema and stored constraints.
	Table model.ImTable
	// Operation must remain unchanged until the synchronous check returns.
	Operation *pb.Merge
}

// MatchMergeSource checks the inline source's keys, then matches it to a caller-supplied complete target batch.
// Each source position receives one zero-based target position or -1 for no match. Multiple target matches
// refuse the entire observation rather than selecting a winner. SQL receives the same two immutable inputs
// throughout if the caller honors [MergeInput]'s borrowed-operation contract. It does not check unmatched
// target rows for constraint violations, apply any action or establish provenance or authorization.
func MatchMergeSource(ctx context.Context, a MergeInput, target model.Batch) (immutable.Slice[int], error) {
	var zero immutable.Slice[int]
	if err := CheckMergeSource(ctx, a); err != nil {
		return zero, err
	}
	stmt, err := a.Compiler.MergeMatches(ctx, a.Operation, a.Table, target)
	if err != nil {
		return zero, err
	}
	ns, nt := len(a.Operation.Source.GetRows().Rows), target.NumRows()
	rows, err := collect(ctx, a.Database, stmt, ns, 4*sizes.MiB)
	if err != nil {
		return zero, err
	}
	if rows.NumRows() != ns {
		return zero, projectionError(ctx, errors.New("merge match scan omitted source rows"))
	}
	out := make([]int, ns)
	seen := make(map[int64]bool)
	for i, r := range rows.Wire().Rows {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if len(r.Values) != 3 {
			return zero, projectionError(ctx, errors.New("merge match scan returned wrong width"))
		}
		src, srcOK := r.Values[0].GetValue().(*pb.Scalar_Integer)
		dst, dstOK := r.Values[1].GetValue().(*pb.Scalar_Integer)
		n, nOK := r.Values[2].GetValue().(*pb.Scalar_Integer)
		if !srcOK || src.Integer != int64(i) || !nOK || n.Integer < 0 || n.Integer > int64(nt) ||
			(n.Integer != 1 && r.Values[1].GetNull() == nil) || n.Integer == 1 && (!dstOK || dst.Integer < 0 || dst.Integer >= int64(nt)) {
			return zero, projectionError(ctx, errors.New("merge match scan returned inconsistent ordinals or count"))
		}
		if n.Integer > 1 {
			return zero, errors.ErrConstraintViolation(ctx, a.Operation.TargetKey.ConstraintId, errors.New("merge source matched multiple target rows"))
		}
		out[i] = -1
		if dstOK {
			if seen[dst.Integer] {
				return zero, projectionError(ctx, errors.New("distinct merge source keys matched the same target row"))
			}
			seen[dst.Integer] = true
			out[i] = int(dst.Integer)
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return immutable.NewSlice(out), nil
}

// validate requires both execution dependencies before compiling or running any source probe.
func (a MergeInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("merge source check requires a database and compiler"))
	}
	return nil
}

// CheckMergeSource refuses NULL or duplicate groups in the bounded inline source with a permanent
// ConstraintViolation naming the target key. Compilation, native execution, cancellation and result cleanup
// failures remain errors rather than evidence of a conflicting key. Nil is not authorization, target
// validation, a match result or a publication receipt.
func CheckMergeSource(ctx context.Context, a MergeInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	stmt, err := a.Compiler.MergeSourceKeys(ctx, a.Operation, a.Table)
	if err != nil {
		return err
	}
	return rejectCount(ctx, a.Database, stmt, len(a.Operation.Source.GetRows().Rows), a.Operation.TargetKey.ConstraintId)
}
