package duckdb_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestRecheckDeferred keeps an initially deferred NO ACTION FK from a check-only child. Canceled and failed native
// reads cannot discharge it. An explicit typed empty child, unlike a missing batch, can satisfy the obligation.
func TestRecheckDeferred(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	closed := openMemory(t)
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Nodes: 3, Depth: 2})
	if err != nil {
		t.Fatal(err)
	}
	const key, fid = "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"
	p := model.Table{Name: model.NewTableName("test", "p"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "parent"}}
	ch := model.Table{Name: model.NewTableName("test", "c"), ID: model.TableID{2}, Metadata: model.ObjectRef{Location: "child"}}
	unique, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: key, Name: "unique", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}})
	if err != nil {
		t.Fatal(err)
	}
	const noAction = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{1}, ParentTableUuid: p.ID.String(), ParentConstraintId: key, OnDelete: noAction, OnUpdate: noAction}
	deferred, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: fid, Name: "pending", Deferrable: true, InitiallyDeferred: true, Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})
	if err != nil {
		t.Fatal(err)
	}
	p.Constraints, ch.Constraints = []model.Constraint{unique}, []model.Constraint{deferred}
	base := model.CatalogSnapshot{Tables: map[model.TableName]model.ImTable{p.Name: p.Immutable(), ch.Name: ch.Immutable()}}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: typ}}}}
	empty, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	wire.Rows = []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: 5}}}}}
	one, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	req := integrity.SnapshotDeleteInput{Snapshot: base.Immutable(), Target: p.ID, Direct: []bool{true}, Database: db, Compiler: c,
		Relations: map[model.TableID]integrity.DeleteRelation{p.ID: {Schema: schema, Before: one}, ch.ID: {Schema: schema, Before: one}},
		Limits:    integrity.DeleteSelectionLimits{Tables: 2, Definitions: 2, Participants: 2, TableDepth: 0, InputRows: 2, Rows: 1, Edges: 1, Work: 1, RowDepth: 0}}
	o, err := integrity.CheckSnapshotDelete(ctx, req, nil)
	if err != nil {
		t.Fatal(err)
	}
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	tests := []struct {
		name string
		kind pb.ErrorKind
	}{
		{"Error: canceled before checking", pb.ErrorKind_ERROR_KIND_CANCELED}, {"Error: closed database", pb.ErrorKind_ERROR_KIND_INTERNAL},
		{"Error: nil compiler", invalid}, {"Error: nil database", invalid}, {"Error: zero row limit", invalid},
		{"Success: both relations typed empty", 0}, {"Error: check-only child still orphaned", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION},
	}
	for _, test := range tests {
		input := integrity.DeferredDeleteInput{Compiler: c, Database: db, InputRows: 1, After: map[model.TableID]model.Batch{p.ID: empty, ch.ID: one}}
		call, cancel := context.WithCancel(ctx)
		switch test.name {
		case "Error: canceled before checking":
			cancel()
		case "Error: closed database":
			input.Database = closed
		case "Error: nil compiler":
			input.Compiler = nil
		case "Error: nil database":
			input.Database = nil
		case "Error: zero row limit":
			input.InputRows = 0
		case "Success: both relations typed empty":
			input.After[ch.ID] = empty
		}
		err := o.RecheckDeferred(call, input)
		cancel()
		d := errors.Details(err)
		if (err != nil) != (test.kind != 0) || err != nil && d.GetKind() != test.kind || test.kind == pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION && d.GetConstraintId() != fid {
			t.Errorf("%s: wrong recheck outcome: %v", test.name, err)
		}
	}
}
