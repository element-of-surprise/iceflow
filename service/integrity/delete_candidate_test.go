package integrity

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TestDeleteCandidateRefusals checks that unsupported enforcement state or a non-writer cannot induce even
// a payload GET. Successful no-match and replacement candidates require the tagged native writer fixture.
func TestDeleteCandidateRefusals(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		constraints bool
		index       bool
		writer      bool
		want        pb.ErrorKind
	}{
		{"Error: changed table with constraint", true, false, true, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: changed table with index", false, true, true, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: check-only participant cannot be replaced", false, false, false, pb.ErrorKind_ERROR_KIND_INTERNAL},
	} {
		base := discoverySnapshot(t, 1, nil)
		for name, tb := range base.Tables {
			m := tb.Mutable()
			if !test.constraints {
				m.Constraints = nil
			}
			if test.index {
				m.Indexes = []model.IndexRef{{ConstraintID: discoveryID(1)}}
			}
			base.Tables[name] = m.Immutable()
			r := &buildReadback{files: []catalog.IcebergOutputFile{{Table: name, Object: catalog.ClosureObject{Role: catalog.RoleIcebergMetadata}}}}
			r.plan.base.Snapshot = base.Immutable()
			if test.writer {
				r.plan.execution.Sets.Writes = immutable.NewSlice([]model.TableID{m.ID})
			}
			b := DeleteBuild{readback: r}
			if got, err := b.ReadbackCandidate(t.Context(), 1024); got != nil || errors.Details(err).GetKind() != test.want {
				t.Fatalf("%s: candidate %v, error %v", test.name, got, err)
			}
		}
	}
}

// TestDeleteValidationTarget checks the narrow profile independently of any row match or claimed selection.
func TestDeleteValidationTarget(t *testing.T) {
	t.Parallel()
	source := captureSource(t)
	wire := source.Request.Wire()
	wire.Operations = wire.Operations[:1]
	request, err := model.FreezeRequest(t.Context(), source.Request.Principal(), wire)
	if err != nil {
		t.Fatal(err)
	}
	name, _ := request.InitialDeleteTarget(0)
	id := model.TableID{3}
	tests := []struct {
		name        string
		constraint  bool
		index       bool
		inbound     bool
		participant bool
		wantErr     bool
	}{
		{name: "Success: unrelated constraints need no new validation"},
		{name: "Error: no-match cannot evade target constraints", constraint: true, wantErr: true},
		{name: "Error: no-match cannot evade target indexes", index: true, wantErr: true},
		{name: "Error: unlisted inbound FK on another table", inbound: true, wantErr: true},
		{name: "Error: additional planned participant", participant: true, wantErr: true},
	}
	for _, test := range tests {
		var edges []discoveryEdge
		if test.inbound {
			edges = []discoveryEdge{{1, 3, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT}}
		}
		base := discoverySnapshot(t, 3, edges)
		target := base.Tables[name]
		m := target.Mutable()
		if !test.constraint {
			m.Constraints = nil
		}
		if test.index {
			m.Indexes = []model.IndexRef{{ConstraintID: discoveryID(3)}}
		}
		base.Tables[name] = m.Immutable()
		p := DeletePlan{request: request, base: catalog.View{Snapshot: base.Immutable()}}
		p.execution.Sets.Writes = immutable.NewSlice([]model.TableID{id})
		p.execution.Sets.Reads = p.execution.Sets.Writes
		if test.participant {
			p.execution.Sets.Reads = immutable.NewSlice([]model.TableID{{1}, id})
		}
		got, err := p.validationTarget(t.Context())
		if (err != nil) != test.wantErr || err == nil && got != id ||
			test.wantErr && (got != (model.TableID{}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION) {
			t.Fatalf("%s: target %v, error %v", test.name, got, err)
		}
	}
}
