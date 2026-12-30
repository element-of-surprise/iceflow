package integrity_test

import (
	"maps"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
)

// BenchmarkStatementCheck measures timing selection without scanning any row of the composite primary key.
func BenchmarkStatementCheck(b *testing.B) {
	ctx := b.Context()
	const id = "00000000-0000-4000-8000-000000000007"
	fields := make([]int32, 64)
	for i := range fields {
		fields[i] = int32(i + 1)
	}
	r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: id, Name: "pk", Deferrable: true, InitiallyDeferred: true,
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: fields}}})
	if err != nil {
		b.Fatal(err)
	}
	fixture := model.Table{ID: model.TableID{1}, Constraints: []model.Constraint{r}}
	tab := fixture.Immutable()
	key := model.NewConstraintKey(tab.GetID(), id)
	b.ReportAllocs()
	for b.Loop() {
		if got, err := integrity.StatementCheck(ctx, key, tab, nil); err != nil || got != integrity.CheckPrimaryNulls {
			b.Fatal(got, err)
		}
	}
}

// TestStatementCheck distinguishes absent overrides from corrupt values, initial mode from current mode and
// a deferred PK's immediate NULL requirement from deferral of the entire uniqueness or FK row check.
func TestStatementCheck(t *testing.T) {
	t.Parallel()
	const id = "00000000-0000-4000-8000-000000000007"
	const immediate, deferred = pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE, pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED
	tests := []struct {
		name, kind                          string
		deferrable, initial, present, other bool
		mode                                pb.ConstraintMode
		want                                integrity.RowObligation
		err                                 pb.ErrorKind
	}{
		{name: "Success: NOT NULL always local", kind: "nn", want: integrity.CheckLocalRows},
		{name: "Success: explicit immediate on non-deferrable CHECK", kind: "check", present: true, mode: immediate, want: integrity.CheckLocalRows},
		{name: "Error: cannot defer CHECK", kind: "check", present: true, mode: deferred, err: pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{name: "Success: PK uniqueness immediate overrides initial deferral", kind: "pk", deferrable: true, initial: true, present: true, mode: immediate, want: integrity.CheckLocalRows},
		{name: "Success: FK initial deferral independent of cascade actions", kind: "cascade", deferrable: true, initial: true, want: integrity.CheckDeferred},
		{name: "Success: UNIQUE initially immediate", kind: "unique", deferrable: true, want: integrity.CheckLocalRows},
		{name: "Success: deferred UNIQUE pending", kind: "unique", deferrable: true, initial: true, want: integrity.CheckDeferred},
		{name: "Success: explicit immediate overrides initial deferral", kind: "unique", deferrable: true, initial: true, present: true, mode: immediate, want: integrity.CheckLocalRows},
		{name: "Success: initial PK deferral retains immediate NULL requirement", kind: "pk", deferrable: true, initial: true, want: integrity.CheckPrimaryNulls},
		{name: "Success: override defers only PK uniqueness", kind: "pk", deferrable: true, present: true, mode: deferred, want: integrity.CheckPrimaryNulls},
		{name: "Success: mode on another table has no effect", kind: "pk", deferrable: true, present: true, other: true, mode: deferred, want: integrity.CheckLocalRows},
		{name: "Success: immediate FK checks parent", kind: "fk", want: integrity.CheckForeignRows},
		{name: "Success: deferred FK row check remains pending", kind: "fk", deferrable: true, present: true, mode: deferred, want: integrity.CheckDeferred},
		{name: "Error: cannot defer NOT NULL", kind: "nn", present: true, mode: deferred, err: pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{name: "Error: cannot defer a non-deferrable UNIQUE", kind: "unique", present: true, mode: deferred, err: pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{name: "Error: present unspecified override is not initial mode", kind: "pk", present: true, err: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: unknown override never skips work", kind: "fk", deferrable: true, present: true, mode: 99, err: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		tab := model.Table{ID: model.TableID{1}}
		k := &pb.KeyConstraint{FieldIds: []int32{1}}
		w := &pb.Constraint{Id: id, Name: "stored", Deferrable: test.deferrable, InitiallyDeferred: test.initial}
		switch test.kind {
		case "pk":
			w.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: k}
		case "unique":
			w.Definition = &pb.Constraint_Unique{Unique: k}
		case "nn":
			w.Definition = &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}
		case "check":
			w.Definition = &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}}}
		case "fk", "cascade":
			w.Definition = &pb.Constraint_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{ChildFieldIds: k.FieldIds, ParentTableUuid: tab.ID.String(), ParentConstraintId: "00000000-0000-4000-8000-000000000008", OnDelete: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}}
			if test.kind == "cascade" {
				w.GetForeignKey().OnDelete = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
			}
		}
		r, err := model.FreezeConstraint(t.Context(), w)
		if err != nil {
			t.Fatal(err)
		}
		tab.Constraints = []model.Constraint{r}
		key := model.NewConstraintKey(tab.ID, id)
		var modes map[model.ConstraintKey]pb.ConstraintMode
		if test.present {
			target := key
			if test.other {
				target = model.NewConstraintKey(model.TableID{9}, id)
			}
			modes = map[model.ConstraintKey]pb.ConstraintMode{target: test.mode}
		}
		before := maps.Clone(modes)
		got, err := integrity.StatementCheck(t.Context(), key, tab.Immutable(), modes)
		if !maps.Equal(before, modes) || got != test.want || (err != nil) != (test.err != 0) || errors.Details(err).GetKind() != test.err || err != nil && !errors.Details(err).GetPermanent() {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}

// TestStatementSelection refuses to schedule the wrong, absent or ambiguous stored rule, and an already
// canceled call must not produce an obligation even when the table has exactly one matching definition.
func TestStatementSelection(t *testing.T) {
	t.Parallel()
	const id = "00000000-0000-4000-8000-000000000007"
	r, err := model.FreezeConstraint(t.Context(), &pb.Constraint{Id: id, Name: "rule", Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		table  model.TableID
		rules  []model.Constraint
		cancel bool
		kind   pb.ErrorKind
	}{
		{"Error: table key differs", model.TableID{2}, []model.Constraint{r}, false, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: absent stored rule", model.TableID{1}, nil, false, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{"Error: ambiguous stored rule", model.TableID{1}, []model.Constraint{r, r}, false, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{"Error: canceled before selection", model.TableID{1}, []model.Constraint{r}, true, 0},
	}
	for _, test := range tests {
		tab := model.Table{ID: test.table, Constraints: test.rules}
		ctx, cancel := context.WithCancel(t.Context())
		if test.cancel {
			cancel()
		}
		got, err := integrity.StatementCheck(ctx, model.NewConstraintKey(model.TableID{1}, id), tab.Immutable(), nil)
		cancel()
		if got != 0 || err == nil || test.cancel && !errors.Is(err, context.Canceled) || !test.cancel && (errors.Details(err).GetKind() != test.kind || !errors.Details(err).GetPermanent()) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}
