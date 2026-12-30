package catalog

import (
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestCursorFinalRevisionHistory checks historical, already-confirmed insertion and renewal records. Recovery
// accepts their exact transitions even when a new one at that revision would be refused. It does not repair
// an exhausted registry or imply that the cursor can be released.
func TestCursorFinalRevisionHistory(t *testing.T) {
	t.Parallel()
	for _, renewals := range []int{0, 1} {
		ctx := t.Context()
		f := newHPFixture(t, ctx, hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, revision: 6})
		f.root.Allocations = nil
		m, base := f.manifest(t, ctx, hpStandalone, true)
		f.addRoots(m)
		r := f.cursor(t, ctx, hpReader(m, base, nil), renewals)
		f.root.Cursors = []*dispatch.CursorLease{r}
		r.Release = nil
		withRevision := func(body []byte, revision uint64) []byte {
			t.Helper()
			var rec storage.LifetimesRecord
			if err := decodeRecord(ctx, body, &rec); err != nil {
				t.Fatal(err)
			}
			rec.Revision = revision
			return hpEncode(t, ctx, &rec)
		}
		r.PriorBody = withRevision(r.PriorBody, math.MaxUint64-uint64(renewals)-1)
		r.Body = withRevision(r.Body, math.MaxUint64-uint64(renewals))
		r.Sha256 = hpSum(r.Body)
		f.registry = r.Body
		if renewals != 0 {
			n := r.Renewals[0]
			n.Body = withRevision(n.Body, math.MaxUint64)
			n.Sha256, n.PriorSha256 = hpSum(n.Body), hpSum(r.Body)
			f.registry = n.Body
		}
		s := &hpStore{objects: map[string]hpObject{}}
		p, err := canonicalPool(ctx, func() blob.Store { return s }, hpScope, hpCapacity)
		if err != nil {
			t.Fatal(err)
		}
		f.install(t, s, p)
		d := &identityDomain{pool: p}
		if err := d.recover(ctx); err != nil || !d.ready || s.other != 0 {
			t.Errorf("confirmed history with %d renewals: ready %t, non-GET calls %d, error %v", renewals, d.ready, s.other, err)
		}
	}
}
