package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestClearSettlementCAS separates a successful target read from the provider CAS that actually retires the
// one version-one envelope. Each fresh recovery reads durable state. The peer runs before the first CAS is
// evaluated; neither a lost acknowledgement nor a stale condition changes another field or permits a target write.
// The target already holds the desired bytes. This fixture models typed provider outcomes, not SDK classification.
func TestClearSettlementCAS(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		reply       heOutcome
		peer        bool
		peerErr     errors.Type
		wantErr     errors.Type
		settled     bool
		firstWrites int
	}{
		{name: "Success: acknowledged confirmation", settled: true, firstWrites: 1},
		{name: "Error: lost confirmation response but charge durably retired", reply: heLostReply,
			wantErr: errors.TypeIndeterminateCommit, settled: true, firstWrites: 1},
		{name: "Error: dropped confirmation leaves both charges until next recovery", reply: heDropped,
			wantErr: errors.TypeIndeterminateCommit, firstWrites: 1},
		{name: "Error: competing cold domain wins the only confirmation", peer: true,
			wantErr: errors.TypePreconditionFailed, settled: true, firstWrites: 2},
		{name: "Error: peer wins but loses its own confirmation reply", peer: true, reply: heLostReply,
			peerErr: errors.TypeIndeterminateCommit, wantErr: errors.TypePreconditionFailed, settled: true, firstWrites: 2},
		{name: "Success: dropped peer CAS leaves original observation eligible", peer: true, reply: heDropped,
			peerErr: errors.TypeIndeterminateCommit, settled: true, firstWrites: 2},
	}

	for _, test := range tests {
		ctx := t.Context()
		c := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, revision: 126}
		f := newHEFixture(t, ctx, c, heSucc{kind: c.kind, mode: c.mode})
		initial := f.clear(false)
		f.attempt.Reservation.Clear = initial
		f.registry = f.cleared
		s, p := newHEPool(t, ctx, f)
		before := s.objects[p.root].tag
		free, ops, pending := heBalance(t, ctx, p)
		r := f.attempt.Reservation
		delta := int64(len(r.Body)-len(r.PriorBody)) - max(0, int64(len(f.cleared)-len(r.PriorBody)))
		if len(f.cleared) != len(r.PriorBody)+1 {
			t.Fatalf("%s: fixture must retain the extra revision byte after removing the ticket", test.name)
		}
		s.outcome = test.reply
		if test.peer {
			s.beforeRoot = func() {
				peer := &identityDomain{pool: p}
				err := peer.recover(ctx)
				if (err != nil) != (test.peerErr != 0) || (err != nil && kindOf(err) != test.peerErr) || peer.ready != (err == nil) {
					t.Fatalf("%s: competing recovery ready %t, error %v", test.name, peer.ready, err)
				}
			}
		}
		d := &identityDomain{pool: p}
		err := d.recover(ctx)
		// The cold caller must not enter on a stale or ambiguous CAS, even when the observation was persisted.
		if (err != nil) != (test.wantErr != 0) || (err != nil && kindOf(err) != test.wantErr) || d.ready != (err == nil) {
			t.Errorf("%s: first recovery ready %t, error %v", test.name, d.ready, err)
		}
		check := func(settled bool, writes int) {
			t.Helper()
			want := proto.CloneOf(f.root)
			i, _ := allocationIndex(want, f.tx)
			want.Allocations[i].FirstAttempt.Reservation.Clear.Observed = settled
			wf, wo, wp := free, ops, pending
			if settled {
				wf, wo, wp = free+delta, ops+1, pending+int64(len(r.Body))
			}
			var got dispatch.ScopeCells
			if err := proto.Unmarshal(s.objects[p.root].data, &got); err != nil {
				t.Fatal(err)
			}
			gf, goCount, gp := heBalance(t, ctx, p)
			rootDiff := !proto.Equal(want, &got)
			if rootDiff || (s.objects[p.root].tag != before) != settled || gf != wf || goCount != wo ||
				gp != wp || s.rootPuts != writes || s.targetPuts != 0 || s.leases != 0 || s.releases != 0 || s.other != 0 {
				t.Errorf("%s: root differs %t (want settled %t), balance (%d,%d,%d), provider/target writes %d/%d, leases %d/%d, other %d",
					test.name, rootDiff, settled, gf, goCount, gp, s.rootPuts, s.targetPuts, s.leases, s.releases, s.other)
			}
		}
		check(test.settled, test.firstWrites)
		if err := (&identityDomain{pool: p}).recover(ctx); err != nil {
			t.Fatalf("%s: fresh cold recovery: %v", test.name, err)
		}
		finalWrites := test.firstWrites
		if !test.settled {
			finalWrites++
		}
		check(true, finalWrites)
	}
}

// TestClearSettlementVersion requires a new target version as well as the exact removal bytes before retiring a
// pending clearance. The inconsistent pairs are synthetic storage responses, not reachable honest strong versions.
func TestClearSettlementVersion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		version func(*dispatch.RegistryReservation) string
		wantErr bool
	}{
		{"Success: fresh version with exact cleared bytes", func(*dispatch.RegistryReservation) string { return `"fresh"` }, false},
		{"Error: clear predecessor version", func(r *dispatch.RegistryReservation) string { return r.Clear.IfMatch }, true},
		{"Error: installation predecessor version", func(r *dispatch.RegistryReservation) string { return r.IfMatch }, true},
		{"Error: renewal predecessor version", func(r *dispatch.RegistryReservation) string { return r.Renewals[0].IfMatch }, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		c := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, renew: true}
		f := newHEFixture(t, ctx, c, heSucc{kind: c.kind, mode: c.mode})
		r := f.attempt.Reservation
		r.Clear = f.clear(false)
		f.registry = f.cleared
		s, p := newHEPool(t, ctx, f)
		loc := newLayout(hpScope).location(lifetimesName)
		obj := s.objects[loc]
		obj.tag = blob.ETag(test.version(r))
		s.objects[loc] = obj
		proposed := proto.CloneOf(f.root)
		i, _ := allocationIndex(proposed, f.tx)
		preErr := confirmRegistry(ctx, proposed, obj.tag, f.cleared)
		if (preErr != nil) != test.wantErr || preErr != nil && kindOf(preErr) != errors.TypeTemporaryUnavailable ||
			proposed.Allocations[i].FirstAttempt.Reservation.Clear.Observed == test.wantErr {
			t.Errorf("%s: backed registry update's local confirmation: %v", test.name, preErr)
		}
		before := s.objects[p.root].tag
		d := &identityDomain{pool: p}
		err := d.recover(ctx)
		writes := 1
		if test.wantErr {
			writes = 0
		}
		if (err != nil) != test.wantErr || (err != nil && (kindOf(err) != errors.TypeTemporaryUnavailable || errors.Is(err, errors.ErrPermanent))) ||
			d.ready == test.wantErr || heClear(t, s, f.tx).Observed == test.wantErr || (s.objects[p.root].tag == before) != test.wantErr ||
			s.targetPuts != 0 || s.rootPuts != writes {
			t.Errorf("%s: recovery ready %t, observed %t, root writes %d, error %v", test.name, d.ready, heClear(t, s, f.tx).Observed, s.rootPuts, err)
		}
	}
}
