package compile_test

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"google.golang.org/protobuf/proto"
)

// TestLocalRuleRows requires the stored kind to select the same statement as the corresponding explicit probe,
// with identical positional arguments and result shape. A foreign key cannot use a single-table probe.
func TestLocalRuleRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "x", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "x", Type: typ}}}, Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Boolean{Boolean: true}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 3, Nodes: 3})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: s}
	const id = "00000000-0000-4000-8000-000000000007"
	k := &pb.KeyConstraint{FieldIds: []int32{7}}
	field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 7}}}}
	fk := &pb.ForeignKeyConstraint{ChildFieldIds: k.FieldIds, ParentTableUuid: tab.ID.String(), ParentConstraintId: "00000000-0000-4000-8000-000000000008", OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}
	tests := []struct {
		name  string
		rule  *pb.Constraint
		probe func(context.Context, model.ConstraintKey, model.ImTable, model.Batch) (engine.Statement, error)
	}{
		{"Success: CHECK", &pb.Constraint{Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: field}}}, c.CheckRows},
		{"Success: NOT NULL", &pb.Constraint{Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 7}}}, c.NotNullRows},
		{"Success: UNIQUE", &pb.Constraint{Definition: &pb.Constraint_Unique{Unique: k}}, c.UniqueRows},
		{"Success: PRIMARY KEY", &pb.Constraint{Definition: &pb.Constraint_PrimaryKey{PrimaryKey: k}}, c.PrimaryKeyRows},
		{"Error: FK needs parent", &pb.Constraint{Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}}, nil},
	}
	for _, test := range tests {
		test.rule.Id, test.rule.Name = id, "rule"
		r, err := model.FreezeConstraint(ctx, test.rule)
		if err != nil {
			t.Fatal(err)
		}
		tab.Constraints = []model.Constraint{r}
		key := model.NewConstraintKey(tab.ID, id)
		stmt, err := c.LocalRuleRows(ctx, key, tab.Immutable(), b)
		if test.probe == nil {
			d := errors.Details(err)
			if !d.GetPermanent() || d.GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Errorf("%s: statement or wrong refusal: %v", test.name, err)
			}
			continue
		}
		want, cause := test.probe(ctx, key, tab.Immutable(), b)
		if err != nil || cause != nil || !stmt.Query.IsSafe() || stmt.Query.String() != want.Query.String() || !slices.Equal(stmt.Args.Copy(), want.Args.Copy()) || !proto.Equal(stmt.Result.Wire(), want.Result.Wire()) {
			t.Errorf("%s: statements differ: %q vs %q, %v %v", test.name, stmt.Query.String(), want.Query.String(), err, cause)
		}
	}
}
