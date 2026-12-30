package catalog_test

// Self-checks of the control dispatcher fake's admission of a fresh-ID resend of a lost create, as the catalog's create
// sends once more after an ambiguous create's read-back finds the name absent. Only the permanent status record's
// resend is covered by the pending create it repeats; every other name is charged in full.

import (
	"cmp"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// chResendSize is the size S of the record a resend test creates first.
const chResendSize = 50

// chLeader is how a resend test's first create fares.
type chLeader uint8

const (
	// chLeaderDropped is written and never applied: its call returns IndeterminateCommit and it stays pending.
	chLeaderDropped chLeader = iota
	// chLeaderStalled is still forwarding, parked before it leaves, until the test lets it fail unsent.
	chLeaderStalled
	// chLeaderHeld is in flight when its call is abandoned; the test applies it late.
	chLeaderHeld
)

// launch starts w on c in a group call and waits until the dispatcher recorded it or the call returned, reporting
// whether it was recorded. A refused write records nothing and returns.
func (e chEnv) launch(t *testing.T, c catalog.ControlClient, w catalog.ControlWrite) (*chCall, bool) {
	t.Helper()
	returned := false
	call := chGo(t.Context(), func() error {
		_, err := c.Write(t.Context(), w)
		e.d.mu.Lock()
		returned = true
		e.d.notifyLocked()
		e.d.mu.Unlock()
		return err
	})
	if err := e.d.await(t.Context(), func() bool { return returned || e.d.ops[w.ID] != nil }); err != nil {
		t.Fatalf("chEnv.launch(%s): %v", w.Put.Location, err)
	}
	_, ok := e.d.op(w.ID)
	return call, ok
}

// deleted reports whether the model treats rel as deleted through a client.
func (e chEnv) deleted(rel string) bool {
	name := e.fb.name(rel)
	e.d.mu.Lock()
	defer e.d.mu.Unlock()
	return e.d.deleted[name]
}

// TestCHFakeResend creates a record of S bytes for an identity initialization begun with an exact budget, loses the
// create, and resends it under a fresh operation ID. Each row changes one input from the first.
func TestCHFakeResend(t *testing.T) {
	t.Parallel()
	const s = chResendSize

	tests := []struct {
		name string
		// rel is the record created twice, under transactions/<T>/; "" is status.pb.
		rel string
		// budget is the identity initialization's completion budget; 0 is exactly S.
		budget int64
		// size is the resend's size; 0 is S, the first create's bytes.
		size int
		// deleted deletes the record through a client, finding it absent, before the first create.
		deleted bool
		leader  chLeader
		// deleteStatus deletes the record through a client while the admitted resend is pending.
		deleteStatus bool
		// wantErr expects the resend refused with ResourceExhausted, unrecorded and unsent.
		wantErr bool
		// wantEnvelope is the admitted resend's own retained growth.
		wantEnvelope int64
	}{
		{name: "Success: a same-bytes status resend is covered by the pending create it repeats"},
		{name: "Success: a status resend one byte larger is charged only that byte", budget: s + 1, size: s + 1, wantEnvelope: 1},
		{name: "Error: a status resend one byte larger than the exhausted budget is refused", size: s + 1, wantErr: true},
		{name: "Error: a resend of a record that is not permanent is charged in full", rel: "other.pb", wantErr: true},
		{name: "Error: a resend of a status once deleted through a client is charged in full", deleted: true, wantErr: true},
		{
			name: "Success: a create still forwarding covers no resend and its void refunds only itself", budget: 2 * s,
			leader: chLeaderStalled, wantEnvelope: s,
		},
		{name: "Success: a covered resend adds nothing when the create it repeats applies late", leader: chLeaderHeld},
		{name: "Error: deleting the status while a covered resend may apply is refused unsent", deleteStatus: true},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newCHEnv(t, nil)
		tx := chNewTx()
		work := catalog.ControlWork{Transaction: tx}
		rel := chTxRel(tx, cmp.Or(test.rel, "status.pb"))
		size := cmp.Or(test.size, s)
		c := e.attach(t)
		e.refresh(t, c)
		if test.deleted {
			if err := c.Delete(ctx, e.fb.location(rel), chUnknownETag); chStatus(err) != 404 {
				t.Errorf("TestCHFakeResend(%s): deleting the absent record: got %v, want a 404", test.name, err)
				continue
			}
		}
		e.write(t, c, chW(work, catalog.ControlNewGrowth, chBegin(cmp.Or(test.budget, s)), e.create(chTxRel(tx, "identity.pb"), chBytes(60, 'i'))))

		lead := chW(work, catalog.ControlRequired, nil, e.create(rel, chBytes(s, 's')))
		var h1 *fakeArmed
		var call1 *chCall
		switch test.leader {
		case chLeaderDropped:
			e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Reply: fakeDropped})
			if _, err := c.Write(ctx, lead); chCheckErr(err, true, errors.TypeIndeterminateCommit, chAnyPerm) != "" {
				t.Errorf("TestCHFakeResend(%s): the lost create: got %v, want IndeterminateCommit", test.name, err)
				continue
			}
		case chLeaderStalled:
			h1 = e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Stall: true, Unsent: fakeNoConnection})
			call1 = chGo(ctx, func() error {
				_, err := c.Write(ctx, lead)
				return err
			})
			h1.Stalled()
		case chLeaderHeld:
			h1 = e.held(t, c, rel, lead)
		}
		release := func() {
			switch test.leader {
			case chLeaderStalled:
				h1.Send()
				call1.wait(t)
			case chLeaderHeld:
				h1.Respond(fakeDropped)
			}
		}

		before := e.d.state()
		resend := chW(work, catalog.ControlRequired, nil, e.create(rel, chBytes(size, 's')))
		if test.wantErr {
			_, err := c.Write(ctx, resend)
			if msg := chCheckErr(err, true, errors.TypeResourceExhausted, chRetryable); msg != "" {
				t.Errorf("TestCHFakeResend(%s): %s", test.name, msg)
			}
			_, recorded := e.d.op(resend.ID)
			if after := chLedger(e.d.state()); recorded || e.puts(rel) != 1 || !chSameLedger(after, chLedger(before)) {
				t.Errorf("TestCHFakeResend(%s): the refused resend was recorded %t with %d Puts and changed the accounting from %+v to %+v, want it unrecorded with 1 Put and no change",
					test.name, recorded, e.puts(rel), chLedger(before), after)
			}
			release()
			continue
		}

		h2 := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Hold: true})
		call2, ok := e.launch(t, c, resend)
		if !ok {
			t.Errorf("TestCHFakeResend(%s): got the resend refused with %v, want it admitted", test.name, call2.wait(t))
			release()
			continue
		}
		h2.InFlight()
		op, _ := e.d.op(resend.ID)
		rec, _ := e.d.work(work)
		st := e.d.state()
		if op.Envelope != test.wantEnvelope || rec.Remaining != 0 || st.Debt != s+test.wantEnvelope || st.PendingOps != 2 || st.PendingBytes != int64(s+size) {
			t.Errorf("TestCHFakeResend(%s): got resend envelope %d, budget %d, debt %d, %d pending operations of %d bytes, want %d, 0, %d, 2 of %d",
				test.name, op.Envelope, rec.Remaining, st.Debt, st.PendingOps, st.PendingBytes, test.wantEnvelope, s+test.wantEnvelope, s+size)
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeResend(%s): with the resend admitted: %s", test.name, msg)
		}

		wantLead, wantPuts := chCharged, 2
		switch {
		case test.deleteStatus:
			err := c.Delete(ctx, e.fb.location(rel), chUnknownETag)
			if msg := chCheckErr(err, true, errors.TypeInvalidArgument, chAnyPerm); msg != "" {
				t.Errorf("TestCHFakeResend(%s): %s", test.name, msg)
			}
			if n := len(e.fb.journal(fakeSent, e.fb.on(fakeDelete, rel))); n != 0 || e.deleted(rel) {
				t.Errorf("TestCHFakeResend(%s): the refused Delete sent %d requests and marked the status deleted %t, want none and false", test.name, n, e.deleted(rel))
			}
		case test.leader == chLeaderStalled:
			h1.Send()
			if err := call1.wait(t); chCheckErr(err, true, errors.TypeTemporaryUnavailable, chAnyPerm) != "" {
				t.Errorf("TestCHFakeResend(%s): the create that never left: got %v, want TemporaryUnavailable", test.name, err)
			}
			rec, _ := e.d.work(work)
			if st := e.d.state(); e.opState(lead.ID) != chVoid || rec.Remaining != s || st.Debt != test.wantEnvelope {
				t.Errorf("TestCHFakeResend(%s): after the first create failed unsent got it %v, budget %d and debt %d, want void, %d and %d",
					test.name, e.opState(lead.ID), rec.Remaining, st.Debt, s, test.wantEnvelope)
			}
			wantLead, wantPuts = chVoid, 1
		case test.leader == chLeaderHeld:
			h1.Apply()
			if msg := chCheckBound(e.d); msg != "" {
				t.Errorf("TestCHFakeResend(%s): after the first create applied late: %s", test.name, msg)
			}
		}

		h2.Apply()
		h2.Respond(fakeAnswered)
		err := call2.wait(t)
		switch {
		case test.leader == chLeaderHeld:
			if err == nil || e.opState(resend.ID) != chCharged {
				t.Errorf("TestCHFakeResend(%s): the resend after the late create got %v and is %v, want a conflict and charged", test.name, err, e.opState(resend.ID))
			}
		case err != nil || e.opState(resend.ID) != chApplied:
			t.Errorf("TestCHFakeResend(%s): the resend got %v and is %v, want nil and applied", test.name, err, e.opState(resend.ID))
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeResend(%s): after the resend's answer: %s", test.name, msg)
		}

		if err := c.Reconcile(ctx, work); err != nil {
			t.Errorf("TestCHFakeResend(%s): Reconcile: %v", test.name, err)
		}
		st = e.d.state()
		switch {
		case e.opState(lead.ID) != wantLead:
			t.Errorf("TestCHFakeResend(%s): after Reconcile the first create is %v, want %v", test.name, e.opState(lead.ID), wantLead)
		case st.Debt != 0 || st.PendingOps != 0 || st.PendingBytes != 0:
			t.Errorf("TestCHFakeResend(%s): after Reconcile got debt %d and %d pending operations of %d bytes, want none", test.name, st.Debt, st.PendingOps, st.PendingBytes)
		case e.d.bound() != chActual(e.fb):
			t.Errorf("TestCHFakeResend(%s): after Reconcile the model accounts for %d bytes, want exactly the %d retained", test.name, e.d.bound(), chActual(e.fb))
		}
		if n := e.puts(rel); n != wantPuts {
			t.Errorf("TestCHFakeResend(%s): got %d Puts of the record, want %d", test.name, n, wantPuts)
		}
		if test.leader == chLeaderHeld {
			h1.Respond(fakeAnswered)
		}
	}
}
