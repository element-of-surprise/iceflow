package compile

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
)

// CascadeDeleteEdges compiles the (parent position, child position) matches of one stored ON DELETE CASCADE
// over complete, caller-protected pre-operation batches. A self-reference uses Children in both roles
// and never reads or validates Parents.
// Positions are zero-based and local to their input batch. A NULL child component does not match; string
// comparisons are binary. Distinct matching row pairs are not collapsed even for duplicate keys. Two scan nodes
// and one node per component at depth two are required. Other delete actions return UnsupportedOperation.
// A positive limit permits at most that many edges. The query allows one overflow witness: its consumer must
// reject the entire result if it contains more than limit rows, and require clean EOF and close otherwise.
// This bounds emitted rows, not native join work or memory. Binding errors propagate, invalid batches or limits
// return InvalidArgument, and traversal or relation bounds return permanent ResourceExhausted. Refusals return
// no statement. This does not establish parent uniqueness, build a closure, authorize or execute a delete.
func (c *Compiler) CascadeDeleteEdges(ctx context.Context, a ForeignRowsArgs, limit int) (engine.Statement, error) {
	return c.cascadeEdges(ctx, a, limit, false)
}

// CascadeUpdateEdges compiles the original referencing row pairs of one stored ON UPDATE CASCADE. Both inputs
// must be complete pre-operation images, never a partially updated parent or child. As in [Compiler.CascadeDeleteEdges],
// self-references use Children twice and the consumer must refuse the overflow witness. The result includes
// unchanged parents: these are possible dependencies, not assignments. No updated values, uniqueness proof,
// directly assigned fields, conflicting effects, transitive closure or permission to write are established.
func (c *Compiler) CascadeUpdateEdges(ctx context.Context, a ForeignRowsArgs, limit int) (engine.Statement, error) {
	return c.cascadeEdges(ctx, a, limit, true)
}

// cascadeEdges uses the bound FK's operation-specific action before compiling its old-key match. Non-key decimal
// and fixed-width binary fields in the supplied batches do not participate in that match.
func (c *Compiler) cascadeEdges(ctx context.Context, a ForeignRowsArgs, limit int, update bool) (engine.Statement, error) {
	var zero engine.Statement
	binding, err := constraintbind.BindForeignKey(ctx, a.Key, a.Child, a.Parent)
	if err != nil {
		return zero, err
	}
	if c == nil || c.limits.Depth <= 0 || c.limits.Nodes <= 0 || limit <= 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("cascade scan requires a compiler and positive edge bound"))
	}
	pairs := binding.Pairs
	if update && binding.OnUpdate != pb.ReferenceAction_REFERENCE_ACTION_CASCADE {
		return zero, unsupported(ctx, "update edge scan requires stored ON UPDATE CASCADE")
	}
	if !update && binding.OnDelete != pb.ReferenceAction_REFERENCE_ACTION_CASCADE {
		return zero, unsupported(ctx, "delete edge scan requires stored ON DELETE CASCADE")
	}
	b := duckdbx.Builder()
	s := selection{builder: b, depth: c.limits.Depth, remaining: c.limits.Nodes}
	for range 2 {
		if err := s.step(ctx, 1); err != nil {
			return zero, err
		}
	}
	for range pairs.All() {
		if err := s.step(ctx, 2); err != nil {
			return zero, err
		}
	}
	child, err := (rowSource{table: a.Child, batch: a.Children, profile: joinFields, numbered: true}).bind(ctx, b)
	if err != nil {
		return zero, err
	}
	b.Add("SELECT ").Ident("p").Add(".").Ident("_if_pos").Add(", ").Ident("c").Add(".").Ident("_if_pos")
	b.Add(" FROM ").Ident(child.Alias).Add(" AS ").Ident("c").Add(" JOIN ")
	parentRows := a.Children.NumRows()
	if a.Child.GetID() == a.Parent.GetID() {
		b.Ident(child.Alias)
	} else {
		b.Add("(")
		parent, err := (rowSource{table: a.Parent, batch: a.Parents, profile: joinFields, numbered: true}).bind(ctx, b)
		if err != nil {
			return zero, err
		}
		b.Add("SELECT * FROM ").Ident(parent.Alias).Add(")")
		parentRows = a.Parents.NumRows()
	}
	b.Add(" AS ").Ident("p").Add(" ON ")
	for i, pair := range pairs.All() {
		if i != 0 {
			b.Add(" AND ")
		}
		foreignField(b, "c", pair.Child, pair.Type)
		b.Add(" = ")
		foreignField(b, "p", pair.Parent, pair.Type)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	// Both bound sources have at most 4096 rows. Clamp before adding the witness even for a MaxInt limit.
	b.Add(" LIMIT ").Value(int64(min(limit, parentRows*a.Children.NumRows())) + 1)
	return finishStatement(ctx, b, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "parent_pos", Type: typ}, {Label: "child_pos", Type: typ}}})
}
