package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestHandoffStatusVersion pairs exact terminal bytes with versions of the same or a different object.
// Cold settlement and both unwired handoff observers must not accept a status at a version that an earlier
// write to that status replaced. A version string used by the registry is not status history.
func TestHandoffStatusVersion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		tag     blob.ETag
		wantErr bool
	}{
		{"Success: same opaque ETag as unrelated registry condition", `"h3"`, false},
		{"Success: same opaque ETag as unrelated registry clear condition", `"h5"`, false},
		{"Error: terminal at admitting status predecessor", `"h1"`, true},
		{"Error: terminal at its own predecessor", `"h2"`, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		s, p := newHEPool(t, ctx, f)
		p.bound = true
		status := newLayout(hpScope).location(statusName(f.tx))
		o := s.objects[status]
		o.tag = test.tag
		s.objects[status] = o
		got, err := p.observePredecessor(ctx, f.tx)
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypePreconditionFailed || err == nil && got.status != test.tag {
			t.Errorf("%s: no-clear observation: %v", test.name, err)
		}
		r := f.attempt.Reservation
		r.Clear = f.clear(false)
		f.install(t, s, p)
		s.objects[status] = o
		loc := newLayout(hpScope).location(lifetimesName)
		reg := s.objects[loc]
		reg.tag = blob.ETag(r.Clear.IfMatch)
		s.objects[loc] = reg
		pend, err := p.observePendingClear(ctx, f.tx)
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypePreconditionFailed || err == nil && (pend.status != test.tag || pend.state != clearUnconfirmed) {
			t.Errorf("%s: pending-clear observation: %v", test.name, err)
		}
		r.Clear = nil
		f.attempt.Terminal.Observed = false
		f.install(t, s, p)
		s.objects[status] = o
		before := s.objects[p.root].tag
		d := &identityDomain{pool: p}
		err = d.recover(ctx)
		root, tag, _, loadErr := p.load(ctx)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		i, _ := allocationIndex(root, f.tx)
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypeTemporaryUnavailable || d.ready == test.wantErr ||
			root.Allocations[i].FirstAttempt.Terminal.Observed == test.wantErr || (tag == before) != test.wantErr || s.targetPuts != 0 {
			t.Errorf("%s: terminal confirmation ready %t, error %v", test.name, d.ready, err)
		}
	}
}
