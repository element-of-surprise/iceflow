package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestTicketRenewalLineage gives a cold domain two validly encoded renewal bodies but changes only their persisted
// request identities, gate leases or registry conditions. A fresh target version does not repair contradictory history.
func TestTicketRenewalLineage(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		replace string
		wantErr bool
	}{
		{"Success: registry renewal may use the same opaque version as the status object", "status-tag", false},
		{"Error: second renewal repeats the installation predecessor", "install-tag", true},
		{"Error: second renewal repeats the installation operation", "install-id", true},
		{"Error: second renewal repeats the first renewal operation", "renew-id", true},
		{"Error: second renewal repeats the first attempt operation", "allocate-id", true},
		{"Error: second renewal repeats the identity create operation", "identity-id", true},
		{"Error: second renewal repeats the initial status create operation", "status-id", true},
		{"Error: second renewal claims the lane lease as its registry gate", "lane-id", true},
		{"Error: observed earlier renewal claims the lane lease as its registry gate", "old-lane-id", true},
		{"Error: terminal status repeats an observed renewal operation", "terminal-id", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, renew: true}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		f.secondRenewal(t)
		r := f.attempt.Reservation
		n := r.Renewals[1]
		if test.replace != "terminal-id" {
			f.attempt.Terminal = nil
			f.status = f.admitting
			n.Observed = false
		}
		switch test.replace {
		case "status-tag":
			n.IfMatch = f.attempt.IfMatch
		case "install-tag":
			n.IfMatch = r.IfMatch
		case "install-id":
			n.OperationId = r.OperationId
		case "renew-id":
			n.OperationId = r.Renewals[0].OperationId
		case "allocate-id":
			n.OperationId = f.attempt.OperationId
		case "identity-id":
			n.OperationId = f.slot.Create.OperationId
		case "status-id":
			n.OperationId = f.slot.Status.OperationId
		case "lane-id":
			n.GateLeaseId = f.oldLane
		case "old-lane-id":
			r.Renewals[0].GateLeaseId = f.oldLane
		case "terminal-id":
			f.attempt.Terminal.OperationId = n.OperationId
		}
		s, p := newHEPool(t, ctx, f)
		before := s.objects[p.root].tag
		d := &identityDomain{pool: p}
		err := d.recover(ctx)
		if (err != nil) != test.wantErr || test.wantErr && (kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent)) ||
			d.ready == test.wantErr || (s.objects[p.root].tag == before) != test.wantErr || s.targetPuts != 0 ||
			test.wantErr && s.rootPuts != 0 || !test.wantErr && s.rootPuts != 1 {
			t.Errorf("%s: ready %t, provider writes %d, target writes %d, err %v", test.name, d.ready, s.rootPuts, s.targetPuts, err)
		}
		if !test.wantErr {
			got, _, _, err := p.load(ctx)
			want := proto.CloneOf(f.root)
			i, _ := allocationIndex(want, f.tx)
			want.Allocations[i].FirstAttempt.Reservation.Renewals[1].Observed = true
			if err != nil || !proto.Equal(want, got) {
				t.Errorf("%s: wanted only the latest confirmation: %v", test.name, err)
			}
		}
	}
}
