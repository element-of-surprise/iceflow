package integrity

import (
	"fmt"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// TestSelfCascadeInput checks direct selection and bounds before binding. The fixture has no table or FK;
// reaching binding produces InvalidConstraint, not a successful empty mask or an InvalidArgument mask refusal.
func TestSelfCascadeInput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "v", Type: typ}}}}
	empty, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	wire.Rows = []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Boolean{Boolean: true}}}}}
	one, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Nodes: 3, Depth: 2})
	if err != nil {
		t.Fatal(err)
	}
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	tests := []struct {
		name   string
		before model.Batch
		direct []bool
		depth  int
		want   pb.ErrorKind
	}{
		{"Error: absent selection on typed empty relation", empty, nil, 0, invalid},
		{"Error: one missing direct bit", one, []bool{}, 0, invalid},
		{"Error: one surplus direct bit", one, []bool{false, true}, 0, invalid},
		{"Error: invalid bound checked before binding", one, []bool{false}, -1, invalid},
		{"Error: empty selection still resolves the FK", empty, []bool{}, 0, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{"Error: all false does not excuse a missing FK", one, []bool{false}, 0, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
	}
	for _, test := range tests {
		a := SelfCascadeInput{Database: new(sqldb.DB), Compiler: c, Before: test.before, Direct: test.direct, Rows: 1, Edges: 1, Work: 1, Depth: test.depth}
		got, err := SelfCascadeDeletes(ctx, a)
		if got != nil || errors.Details(err).GetKind() != test.want {
			t.Errorf("%s: mask %v: %v", test.name, got, err)
		}
	}
	ended, cancel := context.WithCancel(ctx)
	var additional []model.ConstraintKey
	for i := range 64 {
		additional = append(additional, model.NewConstraintKey(model.TableID{1}, fmt.Sprint(i)))
	}
	for _, test := range []struct {
		count int
		kind  pb.ErrorKind
	}{{63, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT}, {64, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED}} {
		a := SelfCascadeInput{Database: new(sqldb.DB), Compiler: c, Before: one, Direct: []bool{false}, Additional: additional[:test.count], Rows: 1, Edges: 1, Work: 1}
		got, err := SelfCascadeDeletes(ctx, a)
		if got != nil || errors.Details(err).GetKind() != test.kind {
			t.Errorf("%d additional rules: %v %v", test.count, got, err)
		}
	}
	cancel()
	if got, err := SelfCascadeDeletes(ended, SelfCascadeInput{}); got != nil || !errors.Is(err, ended.Err()) {
		t.Fatalf("canceled selection: %v %v", got, err)
	}
}
