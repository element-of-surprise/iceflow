package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// checkedWriterRow binds the stored row to the actual immutable intent and roots and to this Pin's request.
func checkedWriterRow(t *testing.T, x *pcTx, g *storage.Registration, deadline time.Time) {
	t.Helper()
	tx := string(x.id.Transaction)
	name := "transactions/" + tx + "/attempts/1/intent.pb"
	obj, ok := x.e.fb.object(name)
	var v storage.IntentRecord
	ocDecode(t, x.e, name, &v)
	ref := g.GetAttempt().GetIntent()
	m := v.GetRootManifest()
	rootsName := "control/roots/" + m.GetSha256() + ".pb"
	roots, found := x.e.fb.object(rootsName)
	if !ok || !found || ref.GetLocation() != x.e.fb.location(name) || ref.GetSha256() != fmt.Sprintf("%x", sha256.Sum256(obj.Data)) ||
		m.GetLocation() != x.e.fb.location(rootsName) || m.GetSha256() != fmt.Sprintf("%x", sha256.Sum256(roots.Data)) ||
		g.Kind != storage.RegistrationKind_REGISTRATION_KIND_WRITER || g.State != storage.RegistrationState_REGISTRATION_STATE_LIVE ||
		g.Attempt.TransactionId != tx || v.TransactionId != tx || g.Attempt.AttemptId != 1 || v.AttemptId != 1 || g.Id == "" || g.Id != v.RegistrationId ||
		v.GetReservationTicketId() != x.ticket.ID || g.Incarnation != x.ticket.Holder || v.RegistrationIncarnation != g.Incarnation ||
		!proto.Equal(g.RootSnapshot, v.Base) || !proto.Equal(g.RootManifest, m) || !proto.Equal(g.AbsoluteDeadline, v.AbsoluteDeadline) ||
		!slices.Equal(g.OutputPrefixes, v.OutputPrefixes) || !g.AbsoluteDeadline.AsTime().Equal(deadline) ||
		!g.ExpiresAt.AsTime().After(x.e.fb.clock.Now()) || g.ExpiresAt.AsTime().After(deadline) {
		t.Fatal("stored live writer differs from the issued ticket, intent, roots or Pin deadline")
	}
}

// TestWriterPinCuts loses a single registry or status replacement's reply during a first DrainMember Pin over
// the fake control provider. Two rows plant the prior bytes at a new ETag before returning the lost reply.
// Planting the registry bypasses the held lease to test byte comparison, not a competing writer's access.
// The original Store reads the target instead of resending. A fresh Store resolves during the live ticket window.
func TestWriterPinCuts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                string
		status, wantErr     bool
		reply               fakeReply
		wantRows, wantSends int
		replaced            bool
	}{
		{"Success: registry write landed and the original Pin verifies it", false, false, fakeLost, 1, 1, false},
		{"Error: registry write dropped before status replacement", false, true, fakeDropped, 0, 0, false},
		{"Success: status write landed and the original Pin verifies it", true, false, fakeLost, 1, 1, false},
		{"Error: status write dropped after writer registration landed", true, true, fakeDropped, 1, 1, false},
		{"Error: another registry version does not contain the writer", false, true, fakeLost, 0, 0, true},
		{"Error: another status version does not contain NEW", true, true, fakeLost, 1, 1, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		x := pcReserve(t, e, e.open())
		status := rtTxRel(x.id.Transaction, "status.pb")
		prior, ok := e.fb.object(status)
		ticket, held := e.fb.object(crRegistry)
		if !ok || !held {
			t.Fatal("missing reserved predecessor")
		}
		target := crRegistry
		if test.status {
			target = status
		}
		cut := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, target), Hold: true})
		targetBefore, _ := e.fb.object(target)
		deadline := e.fb.clock.Now().Add(3 * time.Minute)
		mark := len(e.fb.events())
		call := chGo(ctx, func() error {
			return x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Reservation: &x.ticket, Deadline: deadline})
		})
		req := cut.InFlight()
		if test.reply == fakeLost {
			applied := cut.Apply()
			if applied.Status/100 != 2 || applied.ETag == targetBefore.ETag {
				t.Fatal("fault did not apply the proposed conditional replacement")
			}
		}
		if test.replaced {
			e.fb.seed(target, targetBefore.Data)
		}
		cut.Respond(test.reply)
		err := call.wait(t)
		if diff := rcCheckErr(err, test.wantErr, errors.TypeIndeterminateCommit, rcRetryable); diff != "" {
			t.Fatalf("%s: Pin: %s", test.name, diff)
		}
		events := e.fb.events()[mark:]
		rw, sw := cwWrites(events, e.fb.on(fakePut, crRegistry)), cwWrites(events, e.fb.on(fakePut, status))
		if len(rw) != 1 || rw[0].Request.IfMatch != ticket.ETag || rw[0].Request.Lease == (blob.LeaseID{}) || len(sw) != test.wantSends ||
			len(sw) != 0 && (sw[0].Seq <= rw[0].Seq || sw[0].Request.IfMatch != prior.ETag || sw[0].Request.Lease != (blob.LeaseID{})) {
			t.Fatalf("%s: wrong conditional sends: registry %v status %v", test.name, rw, sw)
		}
		ret := slices.IndexFunc(events, func(ev fakeEvent) bool {
			return ev.Kind == fakeReturned && ev.Request.Seq == req.Seq && ev.Err != nil
		})
		readTag, _ := e.fb.object(target)
		get := e.fb.on(fakeGet, target)
		if ret < 0 || !slices.ContainsFunc(events[ret+1:], func(ev fakeEvent) bool {
			return ev.Kind == fakeApplied && get(ev.Request) && ev.Status/100 == 2 && ev.ETag == readTag.ETag &&
				(test.status || len(sw) == 0 || ev.Seq < sw[0].Seq)
		}) {
			t.Fatalf("%s: no failed target reply followed by a read of its current version", test.name)
		}
		var reg storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &reg)
		after, ok := e.fb.object(status)
		if !ok || len(reg.Registrations) != test.wantRows || reg.Reservation.GetTicketId() != x.ticket.ID {
			t.Fatalf("%s: missing status or wrong ticket/registration", test.name)
		}
		regObj, _ := e.fb.object(crRegistry)
		if test.wantRows != 0 {
			checkedWriterRow(t, x, reg.Registrations[0], deadline)
			if rw[0].Request.Digest != sha256.Sum256(regObj.Data) || rw[0].Request.Size != int64(len(regObj.Data)) {
				t.Fatal("landed registry differs from dispatched bytes")
			}
		} else if !bytes.Equal(regObj.Data, ticket.Data) || (regObj.ETag != ticket.ETag) != test.replaced {
			t.Fatal("wrong registry predecessor after refusal")
		}
		if test.wantErr {
			if (after.ETag != prior.ETag) != (test.status && test.replaced) || !bytes.Equal(after.Data, prior.Data) {
				t.Fatalf("%s: unresolved Pin altered the admitting status", test.name)
			}
		} else {
			g, pin := reg.Registrations[0], x.pinned.Registration
			if pin.ID.String() != g.Id || pin.Incarnation != g.Incarnation || pin.Attempt != 1 || pin.Transaction != x.id.Transaction ||
				!pin.Deadline.Equal(deadline) || !pin.ExpiresAt.After(e.fb.clock.Now()) || pin.ExpiresAt.After(g.ExpiresAt.AsTime()) {
				t.Fatal("Pin returned another writer or expiry")
			}
			if err := catalog.ProbeWriterStatus(ctx, x.intent, g, prior.Data, after.Data); err != nil {
				t.Fatalf("%s: acknowledged writer: %v", test.name, err)
			}
		}
		mark = len(e.fb.events())
		res, err := e.open().s.ResolveTransaction(ctx, x.id.Transaction)
		if diff := rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable); diff != "" ||
			res.Type() != model.TransactionResultTypeIndeterminate {
			t.Fatalf("%s: fresh resolution: %v %v", test.name, res.Type(), err)
		}
		observed := e.fb.events()[mark:]
		if err := cwReadsOnly(observed); err != nil {
			t.Fatalf("%s: fresh resolver: %v", test.name, err)
		}
		for _, target := range []struct {
			name string
			tag  blob.ETag
		}{{status, after.ETag}, {crRegistry, regObj.ETag}} {
			get := e.fb.on(fakeGet, target.name)
			if !slices.ContainsFunc(observed, func(ev fakeEvent) bool {
				return ev.Kind == fakeApplied && get(ev.Request) && ev.Status/100 == 2 && ev.ETag == target.tag
			}) {
				t.Fatalf("%s: fresh resolver did not read %s at %s", test.name, target.name, target.tag)
			}
		}
	}
}
