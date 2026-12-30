package compile_test

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
)

// TestUniqueRows requires the stored UNIQUE kind, stable component order, exact scan budget, binary strings
// only, materialized schema bounds, required-field handling and a single BIGINT result; a refusal leaves no statement.
func TestUniqueRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const num = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
	integer := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: num}}
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 3, Name: "a", Type: text}, {Id: 9, Name: "b", Type: integer, Required: true}}})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name             string
		depth, nodes     int
		pk, null, absent bool
		want             pb.ErrorKind
		primary, single  bool
		extraRows        int
		nullOnly         bool
		notNull          bool
		oversizedSchema  bool
	}{
		{name: "Success: exact budget for two components", depth: 2, nodes: 3},
		{name: "Error: second key exceeds node budget", depth: 2, nodes: 2, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: key exceeds depth budget", depth: 1, nodes: 3, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: PRIMARY KEY cannot use nullable UNIQUE semantics", depth: 2, nodes: 3, pk: true, want: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: physically required key field is NULL", depth: 2, nodes: 3, null: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: absent component precedes a fixed limit", depth: 1, nodes: 1, absent: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: oversized declaration precedes key field lookup", depth: 2, nodes: 3, oversizedSchema: true, absent: true, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: primary key must observe physically required NULLs", depth: 2, nodes: 3, pk: true, null: true, primary: true},
		{name: "Error: PK node budget", depth: 2, nodes: 2, pk: true, primary: true, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: PK depth budget", depth: 1, nodes: 3, pk: true, primary: true, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: PK absent field before budget", depth: 1, nodes: 1, pk: true, primary: true, absent: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: PK NULL allowance does not bypass cell limit", depth: 2, nodes: 3, pk: true, primary: true, null: true, extraRows: 2048, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: UNIQUE cannot use primary key NULL semantics", depth: 2, nodes: 3, primary: true, want: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: primary key cannot excuse a non-key required NULL", depth: 2, nodes: 3, pk: true, null: true, primary: true, single: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Success: stored PK NULLs only", depth: 2, nodes: 3, pk: true, null: true, nullOnly: true},
		{name: "Error: PK NULL only cannot check a UNIQUE", depth: 2, nodes: 3, nullOnly: true, want: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: PK NULL only cannot check a NOT NULL rule", depth: 3, nodes: 3, nullOnly: true, notNull: true, want: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: PK NULL-only component node budget", depth: 2, nodes: 2, pk: true, nullOnly: true, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: PK NULL-only component depth budget", depth: 1, nodes: 3, pk: true, nullOnly: true, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: PK NULL only cannot excuse nonkey NULL", depth: 2, nodes: 3, pk: true, single: true, null: true, nullOnly: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		ids := []int32{9, 3}
		if test.single {
			ids = ids[1:]
		}
		if test.absent {
			ids[1] = 77
		}
		key := &pb.KeyConstraint{FieldIds: ids}
		p := &pb.Constraint{Id: "00000000-0000-4000-8000-000000000007", Name: "key", Definition: &pb.Constraint_Unique{Unique: key}}
		if test.pk {
			p.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: key}
		}
		if test.notNull {
			p.Definition = &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 9}}
		}
		r, err := model.FreezeConstraint(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		tab := model.Table{ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture-only"}, Schema: sc, Constraints: []model.Constraint{r}}
		if test.oversizedSchema {
			wire := sc.Wire()
			wire.Fields[0].Documentation = strings.Repeat("x", 4*sizes.MiB)
			tab.Schema, err = model.FreezeSchema(ctx, wire)
			if err != nil {
				t.Fatal(err)
			}
		}
		ival := &pb.Scalar{Type: integer, Value: &pb.Scalar_Integer{Integer: 1}}
		if test.null {
			ival.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		w := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "a", Type: text}, {Label: "b", Type: integer}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{Text: "a'?"}}, ival}}}}
		for range test.extraRows {
			w.Rows = append(w.Rows, w.Rows[0])
		}
		b, err := model.FreezeBatch(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		c, err := compile.New(ctx, compile.Limits{Depth: test.depth, Nodes: test.nodes})
		if err != nil {
			t.Fatal(err)
		}
		probe := c.UniqueRows
		if test.primary {
			probe = c.PrimaryKeyRows
		}
		if test.nullOnly {
			probe = c.PrimaryKeyNullRows
		}
		stmt, err := probe(ctx, model.NewConstraintKey(tab.ID, r.ID()), tab.Immutable(), b)
		if test.want != 0 {
			d := errors.Details(err)
			if d.GetKind() != test.want || !d.GetPermanent() || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Errorf("%s: partial statement or wrong refusal: %v", test.name, err)
			}
			continue
		}
		suffix := `FROM "_if_t0" WHERE "_if_f9" IS NOT NULL AND "_if_f3" IS NOT NULL GROUP BY "_if_f9", "_if_f3" COLLATE "C" HAVING COUNT(*) > 1) AS "_if_conflicts"`
		if test.primary {
			suffix = `FROM "_if_t0" GROUP BY "_if_f9", "_if_f3" COLLATE "C" HAVING COUNT(*) > 1 OR COUNT("_if_f9") = 0 OR COUNT("_if_f3") = 0) AS "_if_conflicts"`
		}
		cols := stmt.Result.Wire().GetColumns()
		label := "conflicting_groups"
		suffix = `SELECT COUNT(*) FROM (SELECT 1 ` + suffix
		if test.nullOnly {
			suffix = `SELECT COUNT(*) FROM "_if_t0" WHERE "_if_f9" IS NULL OR "_if_f3" IS NULL`
			label = "null_rows"
		}
		if err != nil || !stmt.Query.IsSafe() || !strings.HasSuffix(stmt.Query.String(), suffix) || stmt.Args.Len() != 2 ||
			len(cols) != 1 || cols[0].Label != label || cols[0].Type.GetPrimitive() != num {
			t.Errorf("%s: SQL %q, columns %v, error %v", test.name, stmt.Query.String(), cols, err)
		}
	}
}
