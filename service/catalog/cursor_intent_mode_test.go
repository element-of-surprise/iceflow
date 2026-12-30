package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestCursorIntentMode checks that matching every reference in a cursor enrollment cannot turn a publication
// intent into a durable read. The pending insert has exact readback at a fresh ETag; the observed insert is history.
func TestCursorIntentMode(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		observed bool
		wantErr  bool
	}{
		{"Success: durable read insertion can be confirmed", false, false},
		{"Success: confirmed durable reader is valid history", true, false},
		{"Error: publication intent cannot confirm a reader insertion", false, true},
		{"Error: historical reader cannot name a publication intent", true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindExecute, mode: storage.ExecutionMode_EXECUTION_MODE_READ_ONLY}
		shape := hpRead
		if test.wantErr {
			cfg = hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
			shape = hpWriter
		}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION})
		if !test.wantErr {
			f.attempt.Reservation = nil
		}
		f.attempt.Terminal, f.status = nil, f.admitting
		m, base := f.manifest(t, ctx, shape, true)
		v := f.intent(t, ctx, m, base, hpID(), f.holder, true)
		f.addRoots(m)
		g := hpReader(m, base, v)
		prior := f.prior
		if test.wantErr {
			prior = f.latest
		}
		var reg storage.LifetimesRecord
		if err := decodeRecord(ctx, prior, &reg); err != nil {
			t.Fatal(err)
		}
		reg.Registrations = append(reg.Registrations, g)
		reg.Revision++
		body := hpEncode(t, ctx, &reg)
		r := &dispatch.CursorLease{RegistrationId: g.Id, Incarnation: g.Incarnation, OperationId: hpID(), IfMatch: `"before-insert"`,
			GateLeaseId: hpID(), PriorBody: prior, Body: body, Sha256: hpSum(body), Observed: test.observed}
		f.root.Cursors = []*dispatch.CursorLease{r}
		f.registry = r.Body
		s, p := newHEPool(t, ctx, f)
		before := s.objects[p.root].tag
		d := &identityDomain{pool: p}
		err := d.recover(ctx)
		writes := 0
		if !test.observed && !test.wantErr {
			writes = 1
		}
		if (err != nil) != test.wantErr || test.wantErr && (kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent)) ||
			d.ready == test.wantErr || s.rootPuts != writes || (s.objects[p.root].tag != before) != (writes != 0) || s.targetPuts != 0 {
			t.Errorf("%s: ready %t, provider writes %d, target writes %d: %v", test.name, d.ready, s.rootPuts, s.targetPuts, err)
		}
		if !test.wantErr {
			root, _, _, err := p.load(ctx)
			want := proto.CloneOf(f.root)
			want.Cursors[0].Observed = true
			if err != nil || !proto.Equal(want, root) {
				t.Errorf("%s: expected exactly the confirmed reader: %v", test.name, err)
			}
		}
	}
}
