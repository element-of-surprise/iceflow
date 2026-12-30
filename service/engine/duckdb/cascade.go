package duckdb

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// DeleteEdge identifies one matching row pair in the exact two batches of a single FK scan, not persistent rows.
type DeleteEdge struct {
	// Parent is the zero-based referenced row position.
	Parent int
	// Child is the zero-based referencing row position.
	Child int
}

// DeleteEdgesInput supplies a caller-owned isolated database, protected input images and one edge count bound.
type DeleteEdgesInput struct {
	// Database is a caller-owned resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler resolves the selected operation's stored CASCADE and its columns.
	Compiler *compile.Compiler
	// Rows must be complete authorized pre-operation images. A self-reference uses Children in both roles.
	Rows compile.ForeignRowsArgs
	// Limit bounds the number of row pairs this call may retain, not the native join's work or memory.
	Limit int
}

// validate requires both native dependencies and a positive edge bound.
func (a DeleteEdgesInput) validate(ctx context.Context) error {
	if a.Compiler == nil || a.Database == nil || a.Limit <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("cascade edge scan requires a database, compiler and positive limit"))
	}
	return nil
}

// ReadDeleteEdges returns a caller-owned set, including a non-nil empty set on success. A malformed native row
// or duplicate pair is an internal error; a limit exceeded by a valid new pair is permanent ResourceExhausted.
// Cancellation, iteration and observable close failures return no set. database/sql may retain an iteration
// or cancellation error instead of a subsequent driver close error. No scan establishes input completeness, source row
// identity, authority, an operation-wide graph, or permission to delete.
func ReadDeleteEdges(ctx context.Context, a DeleteEdgesInput) (map[DeleteEdge]struct{}, error) {
	return readCascadeEdges(ctx, a, false)
}

// CascadeEdgesInput supplies the protected original relations and limits for either operation's edge scan.
type CascadeEdgesInput = DeleteEdgesInput

// CascadeEdge is a pair of original row positions, not evidence that either row is changed or deleted.
type CascadeEdge = DeleteEdge

// ReadUpdateEdges returns the bounded pre-operation matches of a stored ON UPDATE CASCADE. As in
// [ReadDeleteEdges], invalid native rows, repeated pairs, an overflow witness or failed cleanup return no set.
// The caller must retain each original row identity through any assignment and decide which parent keys actually
// change. This does not read after-images, apply an assignment, resolve a conflict or authorize a write.
func ReadUpdateEdges(ctx context.Context, a CascadeEdgesInput) (map[CascadeEdge]struct{}, error) {
	return readCascadeEdges(ctx, a, true)
}

// readCascadeEdges compiles the selected action's match and consumes its bounded positional result.
func readCascadeEdges(ctx context.Context, a CascadeEdgesInput, update bool) (map[CascadeEdge]struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	edges := a.Compiler.CascadeDeleteEdges
	if update {
		edges = a.Compiler.CascadeUpdateEdges
	}
	stmt, err := edges(ctx, a.Rows, a.Limit)
	if err != nil {
		return nil, err
	}
	parents, children := a.Rows.Parents.NumRows(), a.Rows.Children.NumRows()
	if a.Rows.Parent.GetID() == a.Rows.Child.GetID() {
		parents = children
	}
	return scanDeleteEdges(ctx, a.Database, stmt, edgeBounds{parents: parents, children: children, limit: a.Limit})
}

// edgeBounds records the applicable positional ranges and the independent returned pair count bound.
type edgeBounds struct{ parents, children, limit int }

// scanDeleteEdges decodes exactly two non-NULL BIGINTs without driver conversions. It joins native cleanup before
// delivering any pairs, requires exactly one result set and does not allocate based on the declared limit.
func scanDeleteEdges(ctx context.Context, db *sqldb.DB, stmt engine.Statement, b edgeBounds) (out map[DeleteEdge]struct{}, err error) {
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
	if len(cols) != 2 || cols[0].DatabaseTypeName() != "BIGINT" || cols[1].DatabaseTypeName() != "BIGINT" {
		return nil, projectionError(ctx, errors.New("unexpected cascade edge columns"))
	}
	out = make(map[DeleteEdge]struct{})
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var p, c any
		if err := rows.Scan(&p, &c); err != nil {
			return nil, projectionError(ctx, err)
		}
		parent, okP := p.(int64)
		child, okC := c.(int64)
		if !okP || !okC || parent < 0 || parent >= int64(b.parents) || child < 0 || child >= int64(b.children) {
			return nil, projectionError(ctx, errors.New("native cascade edge outside the paired input batches"))
		}
		edge := DeleteEdge{Parent: int(parent), Child: int(child)}
		if _, ok := out[edge]; ok {
			return nil, projectionError(ctx, errors.New("repeated native cascade edge"))
		}
		if len(out) == b.limit {
			return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("cascade edge count exceeds limit"), errors.ErrPermanent))
		}
		out[edge] = struct{}{}
	}
	if err := endSingleResult(ctx, rows); err != nil {
		return nil, err
	}
	return out, nil
}
