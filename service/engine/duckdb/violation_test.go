package duckdb

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/db/sqldb"
)

// TestRejectLocalViolation distinguishes a verified, named violation from a native failure after a positive
// value, a count outside the input bounds, or a rule selection failure before execution.
func TestRejectLocalViolation(t *testing.T) {
	t.Parallel()
	fault := errors.New("close fault")
	tests := []struct {
		name  string
		value int64
		close error
		mode  string
		want  pb.ErrorKind
	}{
		{"Success: no violation observed", 0, nil, "", 0},
		{"Error: verified positive names stored constraint", 1, nil, "", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION},
		{"Error: verified positive for non CHECK rule", 1, nil, "unique", pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION},
		{"Error: failed cleanup invalidates a positive count", 1, fault, "", pb.ErrorKind_ERROR_KIND_INTERNAL},
		{"Error: impossible positive count", 2, nil, "", pb.ErrorKind_ERROR_KIND_INTERNAL},
		{"Error: absent selected constraint", 1, nil, "absent", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: wrong table", 1, nil, "table", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: FK never issues local SQL", 1, nil, "fk", pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: PK NULL check never accepts ordinary CHECK", 1, nil, "pk-only", pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: cancellation during positive delivery", 1, nil, "cancel", 0},
	}
	for _, test := range tests {
		in := countFixture(t)
		rows := &countRows{left: 1, value: test.value, close: test.close}
		src := &countConnector{result: rows}
		db, err := sqldb.OpenConnector(src, sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		in.Database = db
		queries := 1
		switch test.mode {
		case "absent":
			queries = 0
			in.Key = model.NewConstraintKey(in.Table.GetID(), "00000000-0000-4000-8000-000000000099")
		case "table":
			queries = 0
			in.Key = model.NewConstraintKey(model.TableID{9}, in.Key.Constraint())
		case "unique", "fk":
			w := &pb.Constraint{Id: in.Key.Constraint(), Name: "rule", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}}
			if test.mode == "fk" {
				queries = 0
				w.Definition = &pb.Constraint_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{ChildFieldIds: []int32{1}, ParentTableUuid: in.Table.GetID().String(), ParentConstraintId: "00000000-0000-4000-8000-000000000008", OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}}
			}
			r, err := model.FreezeConstraint(t.Context(), w)
			if err != nil {
				t.Fatal(err)
			}
			tab := model.Table{ID: in.Table.GetID(), Metadata: in.Table.GetMetadata(), Schema: in.Table.GetSchema(), Constraints: []model.Constraint{r}}
			in.Table = tab.Immutable()
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.mode == "cancel" {
			rows.onValue = cancel
		}
		probe := RejectLocalViolation
		if test.mode == "pk-only" {
			queries = 0
			probe = RejectPrimaryNullViolation
		}
		err = probe(ctx, in)
		cancel()
		if closeErr := db.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		wantID := ""
		if test.want == pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION {
			wantID = in.Key.Constraint()
		}
		d := errors.Details(err)
		if test.mode == "cancel" {
			if !errors.Is(err, context.Canceled) || d.GetConstraintId() != "" || src.calls != 1 || rows.closes != 1 {
				t.Errorf("%s: queries %d closes %d err %v", test.name, src.calls, rows.closes, err)
			}
			continue
		}
		if (err != nil) != (test.want != 0) || d.GetKind() != test.want || d.GetConstraintId() != wantID ||
			(test.close != nil && !errors.Is(err, fault)) || src.calls != queries || rows.closes != queries || wantID != "" && !d.GetPermanent() {
			t.Errorf("%s: queries %d, closes %d, error %v", test.name, src.calls, rows.closes, err)
		}
	}
}
