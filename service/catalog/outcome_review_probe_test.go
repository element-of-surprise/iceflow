package catalog_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestOutcomeReviewCapture checks that a publication already visible on the authenticated current ancestry is
// resolved Committed even when the optional history capture, which a History promotion starts on the next current
// read, cannot read an old snapshot. The first resolution sees the commit and warms the verified ancestry; true time
// then passes History so the next current read promotes the pending genesis frontier and walks back to it.
func TestOutcomeReviewCapture(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// faults is how many reads of the base (genesis) snapshot fail before they are sent.
		faults int
		// lookup resolves through an OutcomeOnly Lookup instead of ResolveTransaction.
		lookup bool
	}{
		{name: "Control: no capture read fails"},
		{name: "Success: a failed capture read does not hide the visible commit", faults: 2},
		{name: "Control: Lookup with no capture read failing", lookup: true},
		{name: "Success: a failed capture read does not hide the visible commit from Lookup", faults: 2, lookup: true},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		w.prepared()
		w.publish()
		first, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
		if err != nil || first != w.committedResult() {
			t.Fatalf("TestOutcomeReviewCapture(%s): first resolution: got %+v, %v, want %+v", test.name, first, err, w.committedResult())
		}

		w.lapse()
		w.e.fb.clock.Advance(time.Hour + 5*time.Minute)
		w.hold()
		genesis := "catalog/snapshots/" + w.intent.GetBase().GetSnapshotId() + ".pb"
		armed := make([]*fakeArmed, 0, test.faults)
		for range test.faults {
			armed = append(armed, w.e.fb.arm(fakeFault{Match: w.e.fb.on(fakeGet, genesis), Unsent: fakeNoConnection}))
		}
		mark := len(w.e.fb.events())

		var got any
		var diff string
		if test.lookup {
			var receipt model.Receipt
			receipt, err = w.p.s.Lookup(t.Context(), catalog.LookupArgs{
				Credential: w.e.access.credential(w.principal), Key: w.cmd.Key(), OutcomeOnly: true,
			})
			got, diff = receipt.State, ocDiff(receipt, ocPublished(w, w.committedResult()))
		} else {
			var result model.TransactionResult
			result, err = w.p.s.ResolveTransaction(t.Context(), w.tx)
			if got = result; result != w.committedResult() {
				diff = fmt.Sprintf("got %+v, want %+v", result, w.committedResult())
			}
		}
		failed := 0
		for _, ev := range w.e.fb.events()[mark:] {
			if ev.Kind == fakeReturned && ev.Request.Op == fakeGet && ev.Request.Name == w.e.fb.name(genesis) && ev.Err != nil {
				failed++
			}
		}
		t.Logf("TestOutcomeReviewCapture(%s): resolution failed %d genesis reads; got %+v, err %v", test.name, failed, got, err)
		if msg := rcCheckErr(err, false, errors.TypeUnknown, rcAnyPermanence); msg != "" {
			t.Errorf("TestOutcomeReviewCapture(%s): %s (kind %v, permanent %v)", test.name, msg, errors.Type(errors.Details(err).GetKind()), errors.Details(err).GetPermanent())
		}
		if diff != "" {
			t.Errorf("TestOutcomeReviewCapture(%s): %s", test.name, diff)
		}

		// The public Current still records history, so any fault the resolution left unread is consumed by capture.
		for i := 0; i < len(armed) && !ocMatched(armed[i]); {
			if _, err := w.p.s.Current(t.Context()); err == nil {
				t.Errorf("TestOutcomeReviewCapture(%s): Current succeeded while a capture read of %s was armed to fail", test.name, genesis)
				break
			}
			for i < len(armed) && ocMatched(armed[i]) {
				i++
			}
		}
		if _, err := w.p.s.Current(t.Context()); err != nil {
			t.Errorf("TestOutcomeReviewCapture(%s): Current after the faults: %v", test.name, err)
		}
	}
}

func ocMatched(h *fakeArmed) bool {
	h.svc.mu.Lock()
	defer h.svc.mu.Unlock()
	return h.req != nil
}

// TestOutcomeReviewFencedCommit checks that a publication landing while the fence waits for its pointer lease is
// settled COMMITTED from the fence's ancestry, and that a later resolution verifies that fence evidence.
func TestOutcomeReviewFencedCommit(t *testing.T) {
	t.Parallel()
	w := ocAdmit(t)
	w.prepared()
	w.lapse()
	h := w.e.fb.arm(fakeFault{Match: w.e.fb.on(fakeAcquire, "catalog/current.pb"), Stall: true})

	var got model.TransactionResult
	call := chGo(t.Context(), func() error {
		var err error
		got, err = w.p.s.ResolveTransaction(t.Context(), w.tx)
		return err
	})
	h.Stalled()
	w.publish()
	h.Send()
	if err := call.wait(t); err != nil {
		t.Fatalf("TestOutcomeReviewFencedCommit: %v", err)
	}
	if want := w.committedResult(); got != want {
		t.Errorf("TestOutcomeReviewFencedCommit: got %+v, want %+v", got, want)
	}
	if msg := ocFencedAs(storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED)(w); msg != "" {
		t.Errorf("TestOutcomeReviewFencedCommit: %s", msg)
	}
	again, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
	if err != nil || again != got {
		t.Errorf("TestOutcomeReviewFencedCommit: resolving the fenced commit again: got %+v, %v, want %+v", again, err, got)
	}
}
