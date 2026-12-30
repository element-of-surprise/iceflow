package integrity

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// TestUpdateCascadeAssign exercises ambiguous parents, physical NULL refusal and repeated scalar expansion on
// already bound positions. It does not construct edges, authenticate a scan or validate child constraints.
func TestUpdateCascadeAssign(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	table := func(id byte, required bool) model.ImTable {
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "k", Type: typ, Required: required}}})
		if err != nil {
			t.Fatal(err)
		}
		tb := model.Table{ID: model.TableID{id}, Schema: s}
		return tb.Immutable()
	}
	batch := func(value string, null bool, rows int) model.Batch {
		cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: value}}
		if null {
			cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "k", Type: typ}}}}
		for range rows {
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
		}
		frozen, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	tests := []struct {
		name                      string
		required, null, ambiguous bool
		bytes                     int
		wantErr                   pb.ErrorKind
	}{
		{"Success: NULL assigned to all nullable child keys", false, true, false, 0, 0},
		{"Success: all four copies fit together", false, false, false, sizes.MiB - sizes.KiB, 0},
		{"Error: required physical child key cannot become NULL", true, true, false, 0, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: two original parents for one child even with identical new values", false, false, true, 1, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: one replacement fits but three expanded cells do not", false, false, false, 3 * sizes.MiB / 2, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: expanded child fits alone but not beside its parent", false, false, false, sizes.MiB, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	}
	for _, test := range tests {
		n := 1
		if test.ambiguous {
			n++
		}
		step := CascadeStep{Parent: &UpdatePreview{table: table(1, false), before: batch("old", false, n), after: batch(strings.Repeat("x", test.bytes), test.null, n),
			matched: immutable.NewSlice([]bool{true, true}[:n])}, Child: table(2, test.required), Before: batch("old", false, 3)}
		edges := map[duckdb.CascadeEdge]struct{}{{Parent: 0, Child: 0}: {}, {Parent: 0, Child: 1}: {}, {Parent: 0, Child: 2}: {}}
		if test.ambiguous {
			edges[duckdb.CascadeEdge{Parent: 1, Child: 2}] = struct{}{}
		}
		fields := immutable.NewSlice([]ForeignKeyPair{{Child: 1, Parent: 1, Type: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}})
		err := step.assign(ctx, []cascadeMatches{{fields, edges}})
		if test.wantErr != 0 {
			if err == nil || errors.Details(err).GetKind() != test.wantErr || step.After.Wire() != nil || step.Changed.Len() != 0 {
				t.Fatalf("%s: partial candidate or wrong refusal: %v", test.name, err)
			}
		} else if err != nil || step.After.NumRows() != 3 || step.Changed.Len() != 3 {
			t.Fatalf("%s: incomplete candidate: %v", test.name, err)
		} else {
			for i, r := range step.After.Wire().Rows {
				v := r.Values[0]
				if !step.Changed.Get(i) || (v.GetNull() != nil) != test.null || !test.null && v.GetText() != strings.Repeat("x", test.bytes) {
					t.Fatalf("%s: assignment was not propagated", test.name)
				}
			}
		}
	}
}
