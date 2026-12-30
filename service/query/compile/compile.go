// Package compile resolves exact logical identities before generating trusted SQL.
package compile

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/db/sqldb"
)

// Limits bounds a single compilation. The root plan is at depth one; projections, orderings, relations and expressions
// each consume a node of their own beneath their parent. Both limits are inclusive. Exceeding either is a
// permanent ResourceExhausted refusal, not a reason to retry the same plan against the same limits.
type Limits struct {
	// Depth is the maximum nested plan-node depth.
	Depth int
	// Nodes is the maximum number of plan nodes per compilation.
	Nodes int
}

// Compiler builds typed statements. It owns no engine, credentials, session, table files or mutable request state.
type Compiler struct{ limits Limits }

// validate requires positive traversal bounds before a compiler accepts any request.
func (l Limits) validate(ctx context.Context) error {
	if l.Depth <= 0 || l.Nodes <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("compiler requires positive depth and node limits"))
	}
	return nil
}

// New creates a compiler with positive depth and node bounds. It neither opens a database nor executes SQL.
func New(ctx context.Context, limits Limits) (*Compiler, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := limits.validate(ctx); err != nil {
		return nil, err
	}
	return &Compiler{limits: limits}, nil
}

type QueryArgs struct {
	Plan     model.Query
	Bindings immutable.Slice[engine.Binding]
}

type MutationArgs struct {
	Operation *pb.Operation
	Overlay   *model.Overlay
	Bindings  immutable.Slice[engine.Binding]
}

// Query compiles the supported subset of a frozen plan. All string comparisons use binary collation,
// as in DELETE and stored CHECK predicates. Signed arithmetic uses the wider INT32 or INT64 operand width.
// Division truncates toward zero and refuses non-NULL division by zero. Unsupported shapes produce no statement.
func (c *Compiler) Query(ctx context.Context, args QueryArgs) (engine.Statement, error) {
	sel, err := c.selection(ctx)
	if err != nil {
		return engine.Statement{}, err
	}
	return sel.query(ctx, args.Plan.Wire(), args.Bindings, false)
}

// selection starts one statement with its own builder and traversal budget before copying a plan or materialized rows.
func (c *Compiler) selection(ctx context.Context) (selection, error) {
	if err := ctx.Err(); err != nil {
		return selection{}, err
	}
	if c == nil || c.limits.Depth <= 0 || c.limits.Nodes <= 0 {
		return selection{}, errors.ErrInvalidArgument(ctx, errors.New("uninitialized query compiler"))
	}
	return selection{builder: duckdbx.Builder(), depth: c.limits.Depth, remaining: c.limits.Nodes}, nil
}

// query emits bound literals and qualified generated column names against at most one prebound relation.
// Global projections may compute expressions over aggregates and filter their single group with HAVING, but cannot
// project or order by fields outside aggregates. An aggregate solely in ORDER BY also forms a global group.
// Without grouping keys HAVING introduces one group,
// even on empty input and when neither the predicate nor the projections contain an aggregate.
// DISTINCT deduplicates complete flat output rows and permits
// ordering only by admitted projected expressions, including a repeated supported aggregate.
// Explicitly grouped projections
// may compute expressions over grouping keys
// and aggregate values; only an aggregate argument may reference an ungrouped field. A window compiles every
// projected expression in input scope, where even a nested aggregate is refused.
func (sel *selection) query(ctx context.Context, q *pb.QueryPlan, bindings immutable.Slice[engine.Binding], window bool) (engine.Statement, error) {
	var zero engine.Statement
	if q == nil || len(q.Select) == 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("query requires a frozen projection"))
	}
	builder := sel.builder
	if err := sel.step(ctx, 1); err != nil {
		return zero, err
	}
	if err := sel.bind(ctx, q.From, bindings); err != nil {
		return zero, err
	}
	sel.bindSumFilter(q.Filter)
	keys, err := sel.groupKeys(ctx, q.GroupBy)
	if err != nil {
		return zero, err
	}
	sel.beginSelect(q.Distinct)
	schema := &pb.ResultSchema{}
	for i, p := range q.Select {
		if err := sel.step(ctx, 2); err != nil {
			return zero, err
		}
		if i != 0 {
			builder.Add(", ")
		}
		scope := projectionScope
		if window {
			scope = inputScope
		} else if len(keys) != 0 {
			scope = groupScope
		}
		typ, err := sel.expression(ctx, p.Expression, 3, scope)
		if err != nil {
			return zero, err
		}
		if sel.projectionAggregate && sel.projectionField {
			return zero, unsupported(ctx, "global aggregate expression references an ungrouped input field")
		}
		if q.Distinct {
			if !flatKey(typ) && !(sel.profile == compareFields && compareFields.permits(typ)) {
				return zero, unsupported(ctx, "unsupported DISTINCT output type for this query")
			}
			sel.distinctKey(typ, p.Expression)
		}
		schema.Columns = append(schema.Columns, &pb.ResultColumn{Label: p.Label, Type: typ})
	}
	if sel.alias != "" {
		builder.Add(" FROM ").Ident(sel.alias)
	}
	if q.Filter != nil {
		builder.Add(" WHERE ")
		typ, err := sel.expression(ctx, q.Filter, 2, inputScope)
		if err != nil {
			return zero, err
		}
		if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("filter expression must be boolean"))
		}
	}
	sel.emitGroup(keys)
	if q.Having != nil {
		scope := groupScope
		if len(keys) == 0 {
			builder.Add(" GROUP BY ()")
			scope = projectionScope
		}
		builder.Add(" HAVING ")
		typ, err := sel.expression(ctx, q.Having, 2, scope)
		if err != nil {
			return zero, err
		}
		if scope == projectionScope && sel.projectionField {
			return zero, unsupported(ctx, "global HAVING forbids ungrouped fields")
		}
		if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("HAVING expression must be boolean"))
		}
	}
	if err := sel.page(ctx, q); err != nil {
		return zero, err
	}
	return finishStatement(ctx, builder, schema)
}

// finishStatement owns the positional values and result schema of a completely emitted read statement.
func finishStatement(ctx context.Context, builder *sqldb.Builder, schema *pb.ResultSchema) (engine.Statement, error) {
	var zero engine.Statement
	wire, values, err := builder.Build()
	if err != nil {
		return zero, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	result, err := model.FreezeResultSchema(ctx, schema)
	if err != nil {
		return zero, err
	}
	stmt := engine.Statement{Query: wire, Args: immutable.NewSlice(values), Result: result}
	if err := stmt.Validate(ctx); err != nil {
		return zero, err
	}
	return stmt, nil
}

// Mutation refuses mutation compilation; a supported SELECT does not enable an unchecked write.
func (c *Compiler) Mutation(ctx context.Context, args MutationArgs) (engine.Statement, error) {
	if err := ctx.Err(); err != nil {
		return engine.Statement{}, err
	}
	return engine.Statement{}, unsupported(ctx, "mutation compilation is not implemented")
}

// Check compiles a read-only count of FALSE rows; TRUE and SQL NULL both satisfy CHECK. The caller supplies the
// overlay's trusted table/constraint key and must register that table's complete authorized relation as _if_t0.
// The compiler checks the key and column mapping, not the native registration, definition version or completeness.
// The scan consumes one node at depth one; the predicate starts at depth two. Compilation does not enforce a rule.
func (c *Compiler) Check(ctx context.Context, key model.ConstraintKey, rule model.Constraint, b engine.Binding) (engine.Statement, error) {
	e, err := c.predicateFor(ctx, key, rule, b.Table)
	if err != nil {
		return engine.Statement{}, err
	}
	sel, err := c.selection(ctx)
	if err != nil {
		return engine.Statement{}, err
	}
	return sel.check(ctx, e, b)
}

// predicateFor returns the matching stored CHECK predicate before any relation or SQL is built.
func (c *Compiler) predicateFor(ctx context.Context, key model.ConstraintKey, rule model.Constraint, table model.TableID) (*pb.Expression, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c == nil || c.limits.Depth <= 0 || c.limits.Nodes <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("uninitialized query compiler"))
	}
	wire := rule.Wire()
	if wire == nil || key.Table().IsZero() || key.Table() != table || key.Constraint() != wire.Id {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("constraint does not match its table binding or definition ID"))
	}
	if wire.GetCheck() == nil {
		return nil, unsupported(ctx, "violation scan requires a CHECK constraint")
	}
	return wire.GetCheck().GetPredicate(), nil
}

// check appends a violation count to this selection's empty builder or its already bound materialized CTE.
func (sel *selection) check(ctx context.Context, e *pb.Expression, b engine.Binding) (engine.Statement, error) {
	if err := sel.step(ctx, 1); err != nil {
		return engine.Statement{}, err
	}
	if err := sel.bindFields(ctx, b); err != nil {
		return engine.Statement{}, err
	}
	sel.builder.Add("SELECT COUNT(*) FROM ").Ident(sel.alias).Add(" WHERE (NOT ")
	typ, err := sel.expression(ctx, e, 2, inputScope)
	if err != nil {
		return engine.Statement{}, err
	}
	if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
		return engine.Statement{}, errors.ErrInvalidArgument(ctx, errors.New("CHECK expression must be boolean"))
	}
	sel.builder.Add(")")
	count := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	return finishStatement(ctx, sel.builder, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "violations", Type: count}}})
}
