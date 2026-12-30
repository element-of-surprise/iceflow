package catalog

import (
	"crypto/sha256"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestPendingClearAdmission contrasts two canonical attachments over the same fixture objects. One domain
// recovered before a pending clear appeared; the other starts afterward. Failed refresh does not revoke the
// former's local readiness, and attach does not grant the latter readiness. The warm non-holder's attempted
// removal stops after one registry read at the holder and lease receipt check; the cold one stops before I/O.
// The provider CAS seeds the pending enrollment; heStore grants lease requests but enforces no lease exclusion.
func TestPendingClearAdmission(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	f := newHEFixture(t, ctx, c, heSucc{kind: c.kind, mode: c.mode})
	s, p := newHEPool(t, ctx, f)
	warm := heRecovered(t, ctx, p)
	root, tag, _, err := p.load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	i, _ := allocationIndex(root, f.tx)
	loc := newLayout(hpScope).location(lifetimesName)
	end := f.clear(false)
	end.IfMatch = string(s.objects[loc].tag)
	root.Allocations[i].FirstAttempt.Reservation.Clear = end
	if err := p.saveRoot(ctx, tag, root); err != nil {
		t.Fatal(err)
	}
	before := s.objects[p.root].tag
	for _, test := range []struct {
		name string
		d    *identityDomain
		warm bool
	}{
		{"Success: existing ready domain retains local lease access only", warm, true},
		{"Error: cold domain cannot enter on the same pending bytes", &identityDomain{pool: p}, false},
	} {
		reads := s.reads
		err := test.d.recover(ctx)
		if test.d.ready != test.warm || (err == nil) != test.warm || (s.reads == reads) != test.warm ||
			(err != nil && kindOf(err) != errors.TypeTemporaryUnavailable) {
			t.Fatalf("%s: recovery ready %t, reads %d, error %v", test.name, test.d.ready, s.reads-reads, err)
		}
		client, err := test.d.bindCanonical(ctx, ControlAttachArgs{Scope: hpScope, Incarnation: hpID(), RetainedControlBytes: hpCapacity})
		if err != nil {
			t.Fatal(err)
		}
		reads = s.reads
		if err := client.Refresh(ctx); kindOf(err) != errors.TypeTemporaryUnavailable || (s.reads > reads) != test.warm {
			t.Fatalf("%s: refresh made %d reads, error %v", test.name, s.reads-reads, err)
		}
		leases, releases := s.leases, s.releases
		want := 0
		if test.warm {
			want = 1
		}
		id := blob.LeaseID(uuid.New())
		_, err = client.AcquireLease(ctx, blob.LeaseArgs{Location: loc, ID: id, Duration: 15 * time.Second})
		if (err == nil) != test.warm || s.leases-leases != want ||
			(err != nil && kindOf(err) != errors.TypeTemporaryUnavailable) {
			t.Fatalf("%s: lease requests %d, error %v", test.name, s.leases-leases, err)
		}
		reads = s.reads
		w := ControlWrite{ID: uuid.New(), Use: ControlRequired, Put: blob.PutArgs{Location: loc, IfMatch: blob.ETag(end.IfMatch),
			LeaseID: id, Size: int64(len(f.cleared)), SHA256: sha256.Sum256(f.cleared), Body: &bodyReader{data: f.cleared}}}
		if _, err := client.Write(ctx, w); kindOf(err) != errors.TypeTemporaryUnavailable || s.reads-reads != want {
			t.Fatalf("%s: non-holder removal made %d reads, error %v", test.name, s.reads-reads, err)
		}
		if test.warm {
			if err := client.ReleaseLease(ctx, loc, id); err != nil {
				t.Fatal(err)
			}
		}
		if s.other != 0 || s.releases-releases != want || s.rootPuts != 1 || s.targetPuts != 0 ||
			s.objects[p.root].tag != before || !proto.Equal(heClear(t, s, f.tx), end) {
			t.Errorf("%s: admission probe changed funding or sent a target write", test.name)
		}
	}
}
