package model_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestRequestProjectionRead checks that selection preserves both plans and join order rather than declaration
// order, and that changing a wire copy cannot change the selected shape or either frozen plan.
func TestRequestProjectionRead(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		mismatch bool
	}{
		{"Success: reversed declarations retain operation and result", false},
		{"Error: reversed join operands in result", true},
	} {
		w := mixedRequest()
		w.ReadSet, w.WriteSet = []*pb.TableIdentifier{table("a"), table("z")}, nil
		q := literalQuery()
		q.From = &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: pb.JoinKind_JOIN_KIND_CROSS,
			Left: scan("z", ""), Right: scan("a", "")}}}
		result := q.CloneVT()
		result.Select[0].Label = "result"
		if test.mismatch {
			j := result.From.GetJoin()
			j.Left, j.Right = j.Right, j.Left
		}

		w.Operations = []*pb.Operation{{Operation: &pb.Operation_Query{Query: q}}}
		w.Results = []*pb.ResultProjection{{Query: result}}
		r, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "local", TenantID: "test", SubjectID: "reader"}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q.Select[0].Label = "changed"
		op, out, names, ok := r.ProjectionRead()
		if test.mismatch {
			if ok || op != (model.Query{}) || out != (model.Query{}) || names != ([2]model.TableName{}) {
				t.Fatal(test.name, "partial selection")
			}
			continue
		}
		if !ok || names != ([2]model.TableName{model.NewTableName("sales", "z"), model.NewTableName("sales", "a")}) {
			t.Fatal(test.name, "wrong source order", names)
		}
		out.Wire().Select[0].Label = "changed"
		if op.Wire().Select[0].Label != "original" || out.Wire().Select[0].Label != "result" {
			t.Fatal(test.name, "wrong projections or mutable alias")
		}
	}
}

// TestSelfJoinSources requires both direct scans to name the one declared table with different explicit aliases.
// Changing the result's binding or adding an unrelated declaration must not produce partial source names.
func TestSelfJoinSources(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, left, right string
		edit              func(*pb.ExecuteTransactionRequest)
		wantErr           bool
	}{
		{"Success: distinct case-sensitive aliases", "X", "x", nil, false},
		{"Error: same alias", "x", "x", nil, true},
		{"Error: missing explicit alias", "", "x", nil, true},
		{"Error: wrong declaration", "l", "r", func(w *pb.ExecuteTransactionRequest) { w.ReadSet[0] = table("other") }, true},
		{"Error: extra declaration", "l", "r", func(w *pb.ExecuteTransactionRequest) { w.ReadSet = append(w.ReadSet, table("other")) }, true},
		{"Error: changed result alias", "l", "r", func(w *pb.ExecuteTransactionRequest) {
			w.Results[0].Query.From.GetJoin().Right.GetTable().Alias = "other"
		}, true},
	} {
		q := literalQuery()
		q.From = &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: pb.JoinKind_JOIN_KIND_CROSS,
			Left: scan("t", test.left), Right: scan("t", test.right)}}}
		w := &pb.ExecuteTransactionRequest{ReadSet: []*pb.TableIdentifier{table("t")},
			Operations: []*pb.Operation{{Operation: &pb.Operation_Query{Query: q}}}, Results: []*pb.ResultProjection{{Query: q.CloneVT()}}}
		if test.edit != nil {
			test.edit(w)
		}
		names, ok := model.JoinedReadSources(w)
		name := model.NewTableName("sales", "t")
		if ok == test.wantErr || ok && names != [2]model.TableName{name, name} || !ok && names != [2]model.TableName{} {
			t.Fatal(test.name, names, ok)
		}
	}
}
