package duckdb

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// TestRejectForeignViolation bounds the native count by child rows, not parent rows, and never mistakes
// a failed close or an unbound parent definition for a named violation. Its RESTRICT rows require zero for
// an empty set of parent changes, even with a nonempty child relation. A marked self-FK result cannot
// exceed the number of survivors or witness a restriction with no deletions. A paired self-update requires both
// images, and a positive result cannot outlive a cleanup failure or exceed the post-update child count.
func TestRejectForeignViolation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := countFixture(t)
	parent := model.Table{ID: model.TableID{2}, Schema: base.Table.GetSchema(), Metadata: base.Table.GetMetadata()}
	child := model.Table{ID: base.Table.GetID(), Schema: base.Table.GetSchema(), Metadata: base.Table.GetMetadata()}
	const pid = "00000000-0000-4000-8000-000000000008"
	freeze := func(w *pb.Constraint) model.Constraint {
		t.Helper()
		r, err := model.FreezeConstraint(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	parent.Constraints = []model.Constraint{freeze(&pb.Constraint{Id: pid, Name: "target", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}})}
	fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{1}, ParentTableUuid: parent.ID.String(), ParentConstraintId: pid, OnDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}
	child.Constraints = []model.Constraint{freeze(&pb.Constraint{Id: base.Key.Constraint(), Name: "child", Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})}
	wire := base.Batch.Wire()
	wire.Rows = nil
	empty, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	wire = base.Batch.Wire()
	wire.Rows[0].Values[0].Value = &pb.Scalar_Boolean{Boolean: true}
	changed, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	wire.Rows = append(wire.Rows, wire.Rows[0])
	two, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	wire.Rows = append(wire.Rows, wire.Rows[0])
	three, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: 5})
	if err != nil {
		t.Fatal(err)
	}
	fault := errors.New("failed native close")
	tests := []struct {
		name              string
		children, parents model.Batch
		count             int64
		close             error
		mode              string
		want              pb.ErrorKind
		queries           int
	}{
		{"Success: zero count", base.Batch, base.Batch, 0, nil, "", 0, 1},
		{"Error: verified orphan with no parent rows", base.Batch, empty, 1, nil, "", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, 1},
		{"Error: positive count without child rows", empty, base.Batch, 1, nil, "", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: failed cleanup invalidates orphan result", base.Batch, empty, 1, fault, "", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: wrong parent refuses before native query", base.Batch, base.Batch, 1, nil, "parent", pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT, 0},
		{"Error: missing compiler", base.Batch, base.Batch, 1, nil, "compiler", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: missing database", base.Batch, base.Batch, 1, nil, "database", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: delete reference count with no deleted rows", base.Batch, empty, 1, nil, "restrict", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Success: zero delete references", base.Batch, empty, 0, nil, "restrict", 0, 1},
		{"Error: verified reference names the child FK", base.Batch, base.Batch, 1, nil, "restrict", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, 1},
		{"Error: delete check needs a compiler", base.Batch, base.Batch, 1, nil, "restrict-compiler", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: delete check needs a database", base.Batch, base.Batch, 1, nil, "restrict-database", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: delete check refuses other actions before execution", base.Batch, base.Batch, 1, nil, "restrict-action", pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, 0},
		{"Error: failed cleanup invalidates a positive delete reference count", base.Batch, base.Batch, 1, fault, "restrict", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Success: zero references to changed old keys", empty, base.Batch, 0, nil, "update", 0, 1},
		{"Error: clean positive update count names the child FK", base.Batch, base.Batch, 1, nil, "update", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, 1},
		{"Error: update reference count without parent updates", base.Batch, empty, 1, nil, "update", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: failed close invalidates an update count", base.Batch, base.Batch, 1, fault, "update", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: no compiler for update check", base.Batch, base.Batch, 0, nil, "update-compiler", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: no database for update check", base.Batch, base.Batch, 0, nil, "update-database", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: wrong update action never enters native execution", base.Batch, base.Batch, 1, nil, "update-action", pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, 0},
		{"Error: no deleted self parent cannot witness a violation", two, empty, 1, nil, "self-none", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: no surviving self child cannot witness a violation", two, empty, 1, nil, "self-all", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: self count cannot exceed one survivor", two, empty, 2, nil, "self", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: one clean self witness names the stored rule", two, empty, 1, nil, "self", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, 1},
		{"Error: two survivors may reference a single deletion", three, empty, 2, nil, "self-two-survivors", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, 1},
		{"Error: one survivor cannot yield two witnesses to two deletions", three, empty, 2, nil, "self-one-survivor", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: self scan requires native database", two, empty, 1, nil, "self-database", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: self scan requires compiler", two, empty, 1, nil, "self-compiler", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: invalid self selection is not executed", two, empty, 1, nil, "self-short", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: failed close is not a self-FK violation", two, empty, 1, fault, "self", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: self update cannot yield more witnesses than rows", base.Batch, changed, 2, nil, "paired-self", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: self update cleanup failure is not a named violation", base.Batch, changed, 1, fault, "paired-self", pb.ErrorKind_ERROR_KIND_INTERNAL, 1},
		{"Error: missing before image is not an empty self update", model.Batch{}, empty, 0, nil, "paired-self", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
		{"Error: missing after image is not an empty self update", empty, model.Batch{}, 0, nil, "paired-self", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, 0},
	}
	for _, test := range tests {
		rows := &countRows{left: 1, value: test.count, close: test.close}
		src := &countConnector{result: rows}
		db, err := sqldb.OpenConnector(src, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		in := ForeignInput{Database: db, Compiler: c, Rows: compile.ForeignRowsArgs{Key: base.Key, Child: child.Immutable(), Parent: parent.Immutable(), Children: test.children, Parents: test.parents}}
		switch test.mode {
		case "parent":
			in.Rows.Parent = child.Immutable()
		case "compiler", "restrict-compiler", "update-compiler", "self-compiler":
			in.Compiler = nil
		case "database", "restrict-database", "update-database", "self-database":
			in.Database = nil
		case "restrict-action":
			rel := child
			rule := child.Constraints[0].Wire()
			rule.GetForeignKey().OnDelete = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
			rel.Constraints = []model.Constraint{freeze(rule)}
			in.Rows.Child = rel.Immutable()
		}
		if test.mode == "paired-self" {
			rel := child
			rule := child.Constraints[0].Wire()
			rule.GetForeignKey().ParentTableUuid = child.ID.String()
			rule.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
			rel.Constraints = []model.Constraint{freeze(rule), parent.Constraints[0]}
			err = RejectRestrictedSelfUpdate(ctx, SelfUpdateInput{Database: in.Database, Compiler: in.Compiler,
				Rows: compile.SelfUpdateArgs{Key: base.Key, Table: rel.Immutable(), Before: test.children, After: test.parents}})
		} else if strings.HasPrefix(test.mode, "self") {
			rel := child
			rule := child.Constraints[0].Wire()
			rule.GetForeignKey().ParentTableUuid = child.ID.String()
			rel.Constraints = []model.Constraint{freeze(rule), parent.Constraints[0]}
			mask := []bool{test.mode != "self-none", test.mode == "self-all"}
			switch test.mode {
			case "self-two-survivors":
				mask = []bool{true, false, false}
			case "self-one-survivor":
				mask = []bool{true, true, false}
			case "self-short":
				mask = mask[:1]
			}
			err = RejectRestrictedSelfDelete(ctx, SelfDeleteInput{Database: in.Database, Compiler: in.Compiler, Rows: compile.SelfDeleteArgs{Key: base.Key, Table: rel.Immutable(), Before: test.children, Deleted: mask}})
		} else if strings.HasPrefix(test.mode, "restrict") {
			err = RejectRestrictedDelete(ctx, RestrictDeleteInput{Database: in.Database, Compiler: in.Compiler, Rows: compile.RestrictDeleteArgs{
				Key: base.Key, Child: in.Rows.Child, Parent: in.Rows.Parent, References: test.children, Deleted: test.parents}})
		} else if strings.HasPrefix(test.mode, "update") {
			rel := child
			rule := child.Constraints[0].Wire()
			if test.mode != "update-action" {
				rule.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
			}
			rel.Constraints = []model.Constraint{freeze(rule)}
			after := changed
			if test.parents.NumRows() == 0 {
				after = empty
			}
			err = RejectRestrictedUpdate(ctx, RestrictUpdateInput{Database: in.Database, Compiler: in.Compiler, Rows: compile.RestrictUpdateArgs{
				Key: base.Key, Child: rel.Immutable(), Parent: in.Rows.Parent, References: test.children, Before: test.parents, After: after}})
		} else {
			err = RejectForeignViolation(ctx, in)
		}
		if cause := db.Close(); cause != nil {
			t.Fatal(cause)
		}
		id := ""
		if test.want == pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION {
			id = base.Key.Constraint()
		}
		d := errors.Details(err)
		if (err != nil) != (test.want != 0) || d.GetKind() != test.want || d.GetConstraintId() != id || id != "" && !d.GetPermanent() || test.close != nil && !errors.Is(err, fault) || src.calls != test.queries || rows.closes != test.queries {
			t.Errorf("%s: queries %d closes %d err %v", test.name, src.calls, rows.closes, err)
		}
	}
}
