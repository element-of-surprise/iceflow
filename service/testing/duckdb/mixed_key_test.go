package duckdb_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	native "github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/safe"
)

// TestMixedKeyRows exercises the same mixed boolean, int32 and binary string key as a parent PK and an FK
// target. One component is optional; collisions must use a whole tuple, not independent component matches.
func TestMixedKeyRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation='nocase'")); err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: 5})
	if err != nil {
		t.Fatal(err)
	}
	var fields []*pb.Field
	var cols []*pb.ResultColumn
	for i, p := range []pb.PrimitiveType{pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_STRING} {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}}
		name := []string{"enabled", "number", "label"}[i]
		fields = append(fields, &pb.Field{Id: int32(i + 1), Name: name, Type: typ, Required: i != 2})
		cols = append(cols, &pb.ResultColumn{Label: name, Type: typ})
	}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	parent := model.Table{ID: model.TableID{2}, Schema: sc, Metadata: model.ObjectRef{Location: "parent"}}
	child := model.Table{ID: model.TableID{1}, Schema: sc, Metadata: model.ObjectRef{Location: "child"}}
	const pid, fid = "00000000-0000-4000-8000-000000000008", "00000000-0000-4000-8000-000000000007"
	ids := []int32{2, 3, 1}
	key, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: pid, Name: "target", Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: ids}}})
	if err != nil {
		t.Fatal(err)
	}
	parent.Constraints = []model.Constraint{key}
	rule, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: fid, Name: "fk", Definition: &pb.Constraint_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{ParentTableUuid: parent.ID.String(), ParentConstraintId: pid, ChildFieldIds: ids, OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}}})
	if err != nil {
		t.Fatal(err)
	}
	child.Constraints = []model.Constraint{rule}
	type tuple struct {
		flag bool
		n    int64
		text string
		null bool
	}
	batch := func(tuples ...tuple) model.Batch {
		t.Helper()
		w := &pb.Batch{Schema: &pb.ResultSchema{Columns: cols}}
		for _, v := range tuples {
			str := &pb.Scalar{Type: fields[2].Type, Value: &pb.Scalar_Text{Text: v.text}}
			if v.null {
				str.Value = &pb.Scalar_Null{Null: &pb.Null{}}
			}
			w.Rows = append(w.Rows, &pb.Row{Values: []*pb.Scalar{{Type: fields[0].Type, Value: &pb.Scalar_Boolean{Boolean: v.flag}}, {Type: fields[1].Type, Value: &pb.Scalar_Integer{Integer: v.n}}, str}})
		}
		out, err := model.FreezeBatch(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	a := tuple{true, -2147483648, "a", false}
	b := tuple{false, 2147483647, "A", false}
	parents := batch(a, b)
	candidates := batch(a, b, tuple{true, -2147483648, "A", false}, tuple{false, -2147483648, "a", false}, tuple{true, 2147483647, "a", false}, tuple{true, 0, "", true})
	in := compile.ForeignRowsArgs{Key: model.NewConstraintKey(child.ID, fid), Child: child.Immutable(), Parent: parent.Immutable(), Children: candidates, Parents: parents}
	stmt, err := c.ForeignKeyRows(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&n); err != nil || n != 3 {
		t.Fatalf("mixed FK count %d want 3: %v", n, err)
	}
	tests := []struct {
		name    string
		rows    model.Batch
		invalid bool
	}{
		{"Success: mixed key distinct", parents, false},
		{"Error: duplicate mixed key", batch(a, b, a), true},
		{"Error: NULL optional component in PK", batch(tuple{true, 0, "", true}), true},
	}
	for _, test := range tests {
		input := native.CheckInput{Database: db, Compiler: c, Table: parent.Immutable(), Batch: test.rows, Key: model.NewConstraintKey(parent.ID, pid)}
		err := native.RejectLocalViolation(ctx, input)
		if !test.invalid && err != nil || test.invalid && (errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION || errors.Details(err).GetConstraintId() != pid) {
			t.Errorf("%s: %v", test.name, err)
		}
	}

	// The remaining cases use a separate deferrable definition, not the FK target above.
	w := key.Wire()
	w.Deferrable, w.InitiallyDeferred = true, true
	key, err = model.FreezeConstraint(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	parent.Constraints = []model.Constraint{key}
	k := model.NewConstraintKey(parent.ID, pid)
	now := map[model.ConstraintKey]pb.ConstraintMode{k: pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE}
	for _, test := range []struct {
		name    string
		rows    model.Batch
		modes   map[model.ConstraintKey]pb.ConstraintMode
		invalid bool
	}{
		{"Success: deferred uniqueness does not reject repeated non-NULL rows", batch(a, a), nil, false},
		{"Error: immediate override detects repeated non-NULL rows", batch(a, a), now, true},
		{"Error: deferred PK still rejects NULL", batch(tuple{true, 0, "", true}), nil, true},
	} {
		check, err := integrity.StatementCheck(ctx, k, parent.Immutable(), test.modes)
		if err != nil {
			t.Fatal(err)
		}
		in := native.CheckInput{Database: db, Compiler: c, Table: parent.Immutable(), Key: k, Batch: test.rows}
		switch check {
		case integrity.CheckLocalRows:
			err = native.RejectLocalViolation(ctx, in)
		case integrity.CheckPrimaryNulls:
			err = native.RejectPrimaryNullViolation(ctx, in)
		default:
			t.Fatalf("%s: unexpected obligation %d", test.name, check)
		}
		d := errors.Details(err)
		if test.invalid && (!d.GetPermanent() || d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION || d.GetConstraintId() != pid) || !test.invalid && err != nil {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}
