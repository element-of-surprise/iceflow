package catalog_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestLookupPrincipalPreflight checks that a successful authentication with a malformed principal cannot reach
// administrative grant evaluation, and that an explicit malformed target is a request error, not a lookup.
func TestLookupPrincipalPreflight(t *testing.T) {
	t.Parallel()
	w := ocAdmit(t)
	malformed := w.principal
	malformed.SubjectID = ""
	for _, test := range []struct {
		name           string
		caller, target model.Principal
		want           errors.Type
	}{
		{"Success: existing owner", w.principal, w.principal, errors.TypeUnknown},
		{"Error: malformed caller for another target", malformed, w.principal, errors.TypeUnauthorized},
		{"Error: malformed requested target", w.principal, malformed, errors.TypeInvalidArgument},
	} {
		mark, n := len(w.e.fb.events()), len(w.e.access.calls())
		args := catalog.LookupArgs{Credential: w.e.access.credential(test.caller), Principal: test.target, Key: w.cmd.Key(), OutcomeOnly: true}
		got, err := w.p.s.Lookup(t.Context(), args)
		if test.want == errors.TypeUnknown {
			if err != nil || got.Transaction != w.tx {
				t.Fatal(test.name, err)
			}
			continue
		}
		calls := w.e.access.calls()[n:]
		if fakeTypeOf(err) != test.want || got.Transaction != "" || len(w.e.fb.events()) != mark || len(calls) != 1 || calls[0].Op != "authenticate" {
			t.Errorf("%s: got transaction %q, err %v, %d storage events and %d access calls", test.name, got.Transaction, err, len(w.e.fb.events())-mark, len(calls))
		}
	}
}

// TestLookupOversizedKey checks that a key which cannot fit even without its principal and scope needs no
// catalog reads or administrative grant evaluation. Authentication still precedes that refusal.
func TestLookupOversizedKey(t *testing.T) {
	t.Parallel()
	w := ocAdmit(t)
	caller := newTestPrincipal()
	key := strings.Repeat("k", 64*sizes.MiB+1)
	args := catalog.LookupArgs{Credential: w.e.access.credential(caller), Principal: w.principal, Key: key, OutcomeOnly: true}
	mark, calls := len(w.e.fb.events()), len(w.e.access.calls())
	receipt, err := w.p.s.Lookup(t.Context(), args)
	if fakeTypeOf(err) != errors.TypeInvalidArgument || receipt.Transaction != "" || len(w.e.fb.events()) != mark {
		t.Fatal("oversized cross-principal key reached storage or returned a receipt", err)
	}
	for _, call := range w.e.access.calls()[calls:] {
		if call.Op == "administer" {
			t.Fatal("oversized key reached administrative authorization")
		}
	}
	args.ExpectedCaller = w.principal
	if _, err := w.p.s.Lookup(t.Context(), args); fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatal("oversized key masked caller mismatch", err)
	}
}

// TestLookupAdminCapture checks that an administrator's Lookup of another principal's visible commit authorizes
// against the authenticated current snapshot alone. The optional history capture that a History promotion starts on
// the next current read therefore cannot deny it. The fixture is TestOutcomeReviewCapture's, with a cross-principal
// caller whose administer grant the policy allows. That grant cannot satisfy a command's expected-caller check.
func TestLookupAdminCapture(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// faults is how many reads of the base (genesis) snapshot fail before they are sent.
		faults int
	}{
		{name: "Control: an administrator's Lookup with no capture read failing"},
		{name: "Success: a failed capture read does not deny an administrator the visible commit", faults: 3},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		w.prepared()
		w.publish()
		first, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
		if err != nil || first != w.committedResult() {
			t.Fatalf("TestLookupAdminCapture(%s): first resolution: got %+v, %v, want %+v", test.name, first, err, w.committedResult())
		}

		w.lapse()
		w.e.fb.clock.Advance(time.Hour + 5*time.Minute)
		w.hold()
		admin := newTestPrincipal()
		w.e.access.policy.allow(admin, "administer")
		// Continuation of the owner's command is not an administrative lookup, even for this granted admin.
		mark := len(w.e.fb.events())
		refused, err := w.p.s.Lookup(t.Context(), catalog.LookupArgs{Credential: w.e.access.credential(admin),
			ExpectedCaller: w.principal, Principal: w.principal, Key: w.cmd.Key(), OutcomeOnly: true})
		if fakeTypeOf(err) != errors.TypeUnauthorized || refused.Transaction != "" || len(w.e.fb.events()) != mark {
			t.Fatalf("%s: caller mismatch accessed storage or returned a receipt: %v", test.name, err)
		}
		genesis := "catalog/snapshots/" + w.intent.GetBase().GetSnapshotId() + ".pb"
		armed := make([]*fakeArmed, 0, test.faults)
		for range test.faults {
			armed = append(armed, w.e.fb.arm(fakeFault{Match: w.e.fb.on(fakeGet, genesis), Unsent: fakeNoConnection}))
		}
		mark, calls := len(w.e.fb.events()), len(w.e.access.calls())

		receipt, err := w.p.s.Lookup(t.Context(), catalog.LookupArgs{
			Credential: w.e.access.credential(admin), Principal: w.principal, Key: w.cmd.Key(),
			OutcomeOnly: true,
		})
		failed := 0
		for _, ev := range w.e.fb.events()[mark:] {
			if ev.Kind == fakeReturned && ev.Request.Op == fakeGet && ev.Request.Name == w.e.fb.name(genesis) && ev.Err != nil {
				failed++
			}
		}
		t.Logf("TestLookupAdminCapture(%s): Lookup failed %d genesis reads; got %+v, err %v", test.name, failed, receipt.State, err)
		if msg := rcCheckErr(err, false, errors.TypeUnknown, rcAnyPermanence); msg != "" {
			t.Errorf("TestLookupAdminCapture(%s): %s (kind %v, permanent %v)", test.name, msg, errors.Type(errors.Details(err).GetKind()), errors.Details(err).GetPermanent())
		}
		if msg := ocDiff(receipt, ocPublished(w, w.committedResult())); msg != "" {
			t.Errorf("TestLookupAdminCapture(%s): %s", test.name, msg)
		}
		administered := 0
		for _, c := range w.e.access.calls()[calls:] {
			if c.Op != "administer" {
				continue
			}
			administered++
			if c.Principal != admin || c.Target != w.principal {
				t.Errorf("TestLookupAdminCapture(%s): administer check of %v over %v, want %v over %v", test.name, c.Principal, c.Target, admin, w.principal)
			}
		}
		if administered != 1 {
			t.Errorf("TestLookupAdminCapture(%s): made %d administer checks, want 1", test.name, administered)
		}

		// The public Current still records history, so each fault Lookup left unread fails one capture.
		for range armed {
			if !slices.ContainsFunc(armed, func(h *fakeArmed) bool { return !ocMatched(h) }) {
				break
			}
			if _, err := w.p.s.Current(t.Context()); err == nil {
				t.Errorf("TestLookupAdminCapture(%s): Current succeeded while a capture read of %s was armed to fail", test.name, genesis)
				break
			}
		}
		if _, err := w.p.s.Current(t.Context()); err != nil {
			t.Errorf("TestLookupAdminCapture(%s): Current after the faults: %v", test.name, err)
		}
	}
}
