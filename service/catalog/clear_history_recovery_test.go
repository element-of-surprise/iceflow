package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestClearHistoryRecovery supplies exact removal bytes at a fresh version, but changes the persisted clear's own
// condition, gate lease or operation identity. A cold domain cannot use contradictory history to settle or credit it.
// ETags on the status object are not registry predecessors, even when the strings coincide.
func TestClearHistoryRecovery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		edit     func(*heFixture)
		observed bool
		wantErr  bool
	}{
		{"Success: clear condition equals an unrelated status condition", func(f *heFixture) { f.attempt.Reservation.Clear.IfMatch = f.attempt.IfMatch }, false, false},
		{"Error: clear conditions on the replaced installation predecessor", func(f *heFixture) { f.attempt.Reservation.Clear.IfMatch = f.attempt.Reservation.IfMatch }, false, true},
		{"Error: pending clear claims the lane lease as its registry gate", func(f *heFixture) { f.attempt.Reservation.Clear.GateLeaseId = f.oldLane }, false, true},
		{"Error: observed clear claims the lane lease as its registry gate", func(f *heFixture) { f.attempt.Reservation.Clear.GateLeaseId = f.oldLane }, true, true},
		{"Error: clear conditions on a nonlatest renewal predecessor", func(f *heFixture) { f.attempt.Reservation.Clear.IfMatch = f.attempt.Reservation.Renewals[0].IfMatch }, false, true},
		{"Error: clear repeats a nonlatest renewal operation ID", func(f *heFixture) {
			f.attempt.Reservation.Clear.OperationId = f.attempt.Reservation.Renewals[0].OperationId
		}, false, true},
		{"Error: observed clear with a repeated operation ID is still inconsistent", func(f *heFixture) {
			f.attempt.Reservation.Clear.OperationId = f.attempt.Reservation.Renewals[0].OperationId
		}, true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		c := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, renew: true}
		f := newHEFixture(t, ctx, c, heSucc{kind: c.kind, mode: c.mode})
		f.secondRenewal(t)
		f.attempt.Reservation.Clear = f.clear(test.observed)
		test.edit(f)
		f.registry = f.cleared
		s, p := newHEPool(t, ctx, f)
		before := s.objects[p.root].tag
		d := &identityDomain{pool: p}
		err := d.recover(ctx)
		if (err != nil) != test.wantErr || test.wantErr && (kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent)) ||
			d.ready == test.wantErr || (s.objects[p.root].tag == before) != test.wantErr || s.targetPuts != 0 ||
			test.wantErr && s.rootPuts != 0 || !test.wantErr && (s.rootPuts != 1 || !heClear(t, s, f.tx).Observed) {
			t.Errorf("%s: ready %t, provider writes %d, target writes %d, err %v", test.name, d.ready, s.rootPuts, s.targetPuts, err)
		}
	}
}
