package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestTicketReadVersion uses synthetic target replies pairing the renewed bytes with a known predecessor
// version. Neither confirmation of a pending renewal nor a new observation of a settled ticket may accept it.
func TestTicketReadVersion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		tag     blob.ETag
		wantErr bool
	}{
		{"Success: fresh version of renewed registry", `"fresh"`, false},
		{"Error: renewed bytes at installation predecessor", `"h3"`, true},
		{"Error: renewed bytes at first renewal predecessor", `"h4"`, true},
		{"Error: renewed bytes at latest renewal predecessor", `"h6"`, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, renew: true}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		f.secondRenewal(t)
		r := f.attempt.Reservation
		s, p := newHEPool(t, ctx, f)
		holder := heAttach(t, ctx, heRecovered(t, ctx, p), f.holder, [3]blob.LeaseID{1: heLease(t, f.oldLane)})
		loc := newLayout(hpScope).location(lifetimesName)
		o := s.objects[loc]
		o.tag = test.tag
		s.objects[loc] = o
		got, _, err := holder.heldRegistry(ctx, r)
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypeTemporaryUnavailable || err == nil && got != test.tag {
			t.Errorf("%s: holder version %q, error %v", test.name, got, err)
		}
		p.bound = true
		obs, err := p.observePredecessor(ctx, f.tx)
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypePreconditionFailed || err == nil && obs.registry != test.tag {
			t.Errorf("%s: predecessor version %q, error %v", test.name, obs.registry, err)
		}
		// Restore the earlier provider stage before the renewal was observed and before the terminal status.
		f.attempt.Terminal = nil
		f.status = f.admitting
		r.Renewals[1].Observed = false
		f.install(t, s, p)
		s.objects[loc] = o
		local := proto.CloneOf(f.root)
		i, _ := allocationIndex(local, f.tx)
		err = confirmRegistry(ctx, local, o.tag, o.data)
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypeTemporaryUnavailable || local.Allocations[i].FirstAttempt.Reservation.Renewals[1].Observed == test.wantErr {
			t.Errorf("%s: local candidate confirmation: %v", test.name, err)
		}
		before := s.objects[p.root].tag
		d := &identityDomain{pool: p}
		err = d.recover(ctx)
		root, _, _, loadErr := p.load(ctx)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypeTemporaryUnavailable || d.ready == test.wantErr ||
			root.Allocations[i].FirstAttempt.Reservation.Renewals[1].Observed == test.wantErr || (s.objects[p.root].tag == before) != test.wantErr || s.targetPuts != 0 {
			t.Errorf("%s: cold confirmation ready %t, error %v", test.name, d.ready, err)
		}
	}
}
