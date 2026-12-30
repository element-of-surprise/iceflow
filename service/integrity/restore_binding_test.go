package integrity

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestBindRestoreRequest distinguishes operation order from sorted declarations and rejects substituting a
// valid UUID of another current table, mixing operations or repeating a target to hide an omitted writer.
// It also checks that dependency planning treats unchanged FK peers as readers, not writers.
func TestBindRestoreRequest(t *testing.T) {
	t.Parallel()
	base := captureSource(t)
	a, b := &pb.TableIdentifier{Namespace: "test", Name: "1"}, &pb.TableIdentifier{Namespace: "test", Name: "3"}
	restore := func(t *pb.TableIdentifier, id, source byte) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_Restore{Restore: &pb.Restore{Table: t, SourceTableUuid: model.TableID{id}.String(), SourceSnapshotId: model.SnapshotID{source}.String()}}}
	}
	x, y := restore(a, 1, 7), restore(b, 3, 9)
	unsupported := pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
	tests := []struct {
		name          string
		ops           []*pb.Operation
		writes, reads []*pb.TableIdentifier
		bound         int
		wantErr       pb.ErrorKind
	}{
		{"Success: reversed operations retain their own source versions", []*pb.Operation{y, x}, []*pb.TableIdentifier{a, b}, nil, 4, 0},
		{"Success: two tables sharing a historical version request one root", []*pb.Operation{y, restore(a, 1, 9)}, []*pb.TableIdentifier{a, b}, nil, 4, 0},
		{"Error: one source names another table UUID", []*pb.Operation{restore(b, 1, 9), x}, []*pb.TableIdentifier{a, b}, nil, 4, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: repeated target hides missing write", []*pb.Operation{x, x}, []*pb.TableIdentifier{a, b}, nil, 4, unsupported},
		{"Error: extra declared writer", []*pb.Operation{x}, []*pb.TableIdentifier{a, b}, nil, 4, unsupported},
		{"Error: undeclared target", []*pb.Operation{y}, []*pb.TableIdentifier{a}, nil, 4, unsupported},
		{"Error: mixed DELETE and restore", []*pb.Operation{x, base.Request.Wire().Operations[0]}, []*pb.TableIdentifier{a, b}, nil, 4, unsupported},
		{"Error: disjoint declared read", []*pb.Operation{x}, []*pb.TableIdentifier{a}, []*pb.TableIdentifier{b}, 4, unsupported},
		{"Error: exceeded target bound", []*pb.Operation{y, x}, []*pb.TableIdentifier{a, b}, nil, 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	}
	for _, test := range tests {
		w := base.Request.Wire()
		w.Operations, w.WriteSet, w.ReadSet = test.ops, test.writes, test.reads
		r, err := model.FreezeRequest(t.Context(), base.Request.Principal(), w)
		if err != nil {
			t.Fatalf("%s: invalid fixture: %v", test.name, err)
		}
		got, err := BindRestoreRequest(t.Context(), r, base.Snapshot, UpdateRuleLimits{Tables: 4, Definitions: 7}, test.bound)
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: test.bound, Constraints: 7}}}
		sets, planErr := v.Plan(t.Context(), PlanArgs{Base: base.Snapshot, Request: r})
		if test.wantErr != 0 {
			if planErr == nil || errors.Details(planErr).GetKind() != test.wantErr || sets.Reads.Len()+sets.Writes.Len()+sets.Definitions.Len() != 0 {
				t.Fatalf("%s: wrong planner refusal or partial sets: %+v %v", test.name, sets, planErr)
			}
			if err == nil || errors.Details(err).GetKind() != test.wantErr || got.Selections != nil || got.Writes != nil || got.Roots != nil || got.Rules.Reads != nil || got.Rules.Local != nil || got.Rules.Foreign != nil {
				t.Fatalf("%s: wrong error or partial result: %+v %v", test.name, got, err)
			}
			continue
		}
		want := []model.RestoreSelection{{Name: model.NewTableName("test", "3"), Table: model.TableID{3}, Source: model.SnapshotID{9}}, {Name: model.NewTableName("test", "1"), Table: model.TableID{1}, Source: model.SnapshotID{7}}}
		if test.ops[1].GetRestore().SourceSnapshotId == model.SnapshotID([16]byte{9}).String() {
			want[1].Source = model.SnapshotID{9}
		}
		if err != nil || !slices.Equal(got.Selections, want) || !slices.Equal(got.Roots, []model.SnapshotID{{9}}) || !slices.Equal(got.Writes, []model.TableID{{1}, {3}}) || !slices.Equal(got.Rules.Reads, []model.TableID{{1}, {2}, {3}}) {
			t.Fatalf("%s: wrong binding: %+v %v", test.name, got, err)
		}
		if planErr != nil || !slices.Equal(sets.Reads.Copy(), got.Rules.Reads) || !slices.Equal(sets.Writes.Copy(), got.Writes) || sets.Definitions.Len() != len(got.Rules.Reads) {
			t.Fatalf("%s: wrong restore sets: %+v %v", test.name, sets, planErr)
		}
		for _, id := range got.Rules.Reads {
			if _, ok := sets.Definitions.Get(id); !ok {
				t.Fatalf("%s: missing definition digest for %s", test.name, id.String())
			}
		}
	}
}
