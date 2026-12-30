package catalog

import (
	"bytes"
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestTicketFinalRevisionHistory checks that the refusal of a new ticket installation or renewal that would
// take the final registry revision, does not reach stored history. A ticket installed or renewed at the final revision
// before that refusal existed still loads and passes the allocation check that recovery uses, and the no-clear observer
// still refuses it as an exhausted revision rather than as corrupt metadata. The controls hold the latest ticket one
// revision below the final one, which the observer reports with a clear that takes the final revision.
func TestTicketFinalRevisionHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, key: "drain-1"}
	installed, renewed, exhausted, exhaustedRenewal := drain, drain, drain, drain
	installed.revision, exhausted.revision = math.MaxUint64-2, math.MaxUint64-1
	renewed.revision, renewed.renew = math.MaxUint64-3, true
	exhaustedRenewal.revision, exhaustedRenewal.renew = math.MaxUint64-2, true

	tests := []struct {
		name    string
		config  hpConfig
		wantErr bool
	}{
		{name: "Success: an installation one revision below the final one", config: installed},
		{name: "Error: an installation at the final revision", config: exhausted, wantErr: true},
		{name: "Success: a renewal one revision below the final one", config: renewed},
		{name: "Error: a renewal at the final revision", config: exhaustedRenewal, wantErr: true},
	}
	for _, test := range tests {
		f := newHPFixture(t, ctx, test.config)
		s := &hpStore{objects: map[string]hpObject{}}
		p, err := canonicalPool(ctx, func() blob.Store { return s }, hpScope, hpCapacity)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		f.install(t, s, p)
		p.bound = true

		root, _, _, err := p.load(ctx)
		if err != nil {
			t.Errorf("%s: loader got %v, want the stored history accepted", test.name, err)
			continue
		}
		i, ok := allocationIndex(root, f.tx)
		if !ok {
			t.Errorf("%s: root has no allocation for the transaction", test.name)
			continue
		}
		slot, _, err := p.slot(f.tx).load(ctx)
		if err != nil {
			t.Errorf("%s: cell load got %v, want nil", test.name, err)
			continue
		}
		if err := checkAllocation(ctx, root.Allocations[i], slot); err != nil {
			t.Errorf("%s: checkAllocation got %v, want the stored history accepted", test.name, err)
			continue
		}

		got, err := p.observePredecessor(ctx, f.tx)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("%s: got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("%s: got err == %v, want err == nil", test.name, err)
		case err != nil:
			// A permanent UnsupportedOperation stops this handoff path; corrupt metadata would instead report the
			// stored history as damaged.
			if d := errors.Details(err); errors.Type(d.GetKind()) != errors.TypeUnsupportedOperation || !d.GetPermanent() {
				t.Errorf("%s: got %v (permanent %t), want a permanent UnsupportedOperation", test.name, err, d.GetPermanent())
			}
		case !bytes.Equal(got.cleared, f.cleared):
			t.Errorf("%s: cleared registry is not the latest ticket with its reservation removed", test.name)
		default:
			var cleared storage.LifetimesRecord
			if err := decodeRecord(ctx, got.cleared, &cleared); err != nil || cleared.Revision != math.MaxUint64 {
				t.Errorf("%s: cleared registry at revision %d (%v), want the final revision", test.name, cleared.Revision, err)
			}
		}
	}
}
