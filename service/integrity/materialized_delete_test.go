package integrity

import (
	"fmt"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// TestDeleteImagesInput distinguishes structural refusals from exhausted bounds before any FK or native scan.
func TestDeleteImagesInput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	left, right := model.TableID{1}, model.TableID{2}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "v", Type: typ}}}}
	empty, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	row := &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Boolean{Boolean: true}}}}
	wire.Rows = []*pb.Row{row, row}
	two, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name  string
		count int
		limit int
		kind  pb.ErrorKind
	}{
		{"Error: no rules", 0, 2, invalid}, {"Success: 64 rules with empty parent", 64, 2, 0},
		{"Error: 65 rules", 65, 2, full}, {"Error: repeated rule", 2, 2, invalid},
		{"Error: repeated rule with different parent", 2, 2, invalid}, {"Error: zero parent ID", 1, 2, invalid},
		{"Error: short mask", 1, 2, invalid}, {"Error: missing empty mask", 1, 2, invalid},
		{"Error: malformed image before row limit", 1, 1, invalid}, {"Error: over row limit", 1, 1, full},
	}
	for _, test := range tests {
		parent := right
		if test.name == "Error: zero parent ID" {
			parent = model.TableID{}
		}
		child := DeleteImage{Table: (&model.Table{ID: left}).Immutable(), Before: two, Direct: []bool{false, true}}
		other := DeleteImage{Table: (&model.Table{ID: parent}).Immutable(), Before: empty, Direct: []bool{}}
		a := DeleteImagesInput{Database: new(sqldb.DB), Compiler: new(compile.Compiler), InputRows: test.limit, Edges: 1, Rows: 1, Work: 1}
		for i := range test.count {
			a.Rules = append(a.Rules, DeleteLink{Key: model.NewConstraintKey(left, fmt.Sprint(i)), Parent: parent})
		}
		switch test.name {
		case "Error: repeated rule", "Error: repeated rule with different parent":
			a.Rules[1].Key = a.Rules[0].Key
			if test.name == "Error: repeated rule with different parent" {
				a.Rules[1].Parent = left
			}
		case "Error: short mask":
			child.Direct = child.Direct[:1]
		case "Error: missing empty mask", "Error: malformed image before row limit":
			other.Direct = nil
		}
		if test.count != 0 {
			a.Images = map[model.TableID]DeleteImage{left: child, parent: other}
		}
		attempts := 1
		if test.name == "Error: malformed image before row limit" {
			attempts = 128
		}
		for range attempts {
			err := a.validate(ctx)
			if (err != nil) != (test.kind != 0) || err != nil && errors.Details(err).GetKind() != test.kind {
				t.Fatalf("%s: wrong pre-scan decision: %v", test.name, err)
			}
		}
	}
}
