package catalog_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TestLateReadReceipt holds the physical READ_COMPLETE status replacement past cancellation and writer close.
// A GET-only reader must distinguish a dropped write from a late install despite the same stored result bytes,
// with no control recovery, result fetch or replay. Once the status is installed, the completed receipt must
// already be visible before the held reply is discarded. The backend and authenticator are fixtures.
func TestLateReadReceipt(t *testing.T) {
	t.Parallel()
	for _, installed := range []bool{false, true} {
		checkLateReadReceipt(t, installed)
	}
}

// checkLateReadReceipt settles one abandoned status request. A late install permits cold admission; if the request
// was dropped, a GET-only lookup stays pending and the provider cannot confirm its enrolled terminal transition.
func checkLateReadReceipt(t *testing.T, installed bool) {
	t.Helper()
	ctx := t.Context()
	e, pub, _ := signedMetadata(t)
	writer, _, _, restart := restartableProvider(t, e, 8)
	call := ptDurable(t, e, rcProcess{s: writer})
	pin, err := writer.Pin(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	tx := call.Identity.Transaction
	next := e.publish(e.fb.clock.Now(), ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV1))
	e.fb.seed(next.Rel, next.Raw)
	match := e.fb.on(fakePut, "transactions/"+string(tx)+"/status.pb")
	before := len(e.fb.journal(fakeSent, match))
	h := e.fb.arm(fakeFault{Match: match, Hold: true})
	args := catalog.CompleteReadArgs{Pin: pin, Command: call.Command, Identity: *call.Identity, Result: pcResult(t, 2)}
	c, cancel := context.WithCancel(ctx)
	defer cancel()
	g := context.Pool(ctx).Group()
	var receipt model.Receipt
	var completeErr error
	g.Go(ctx, func(context.Context) error { receipt, completeErr = writer.CompleteRead(c, args); return nil })
	h.InFlight()
	cancel()
	if err := g.Wait(ctx); err != nil || fakeTypeOf(completeErr) != errors.TypeIndeterminateCommit ||
		errors.Is(completeErr, errors.ErrPermanent) || receipt.Transaction != "" || !h.Abandoned() {
		t.Fatalf("completion was not abandoned without a receipt: %v, %v", err, completeErr)
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if cold, err := restart(); cold != nil || fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatalf("cold admission did not refuse unresolved status: %v", err)
	}
	sigs, err := signature.New(ctx, immutable.NewSlice([]ed25519.PublicKey{pub}))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := catalog.NewMetadata(ctx, catalog.MetadataArgs{Scope: e.scope, Signatures: sigs, Clock: rcClock,
		Authenticator: e.access, Get: e.fb.client("late-receipt", 1).Get})
	if err != nil {
		t.Fatal(err)
	}
	lookup := func() model.Receipt {
		t.Helper()
		r, err := reader.ReadOutcome(ctx, call.Credential, call.Command.Key())
		if err != nil || r.Transaction != tx || r.Principal != call.Command.Principal() || r.Attempt != pin.Registration.Attempt || r.Results.Len() != 0 {
			t.Fatalf("invalid outcome-only receipt: %v, %v", r, err)
		}
		return r
	}
	if got := lookup(); got.State.Type() != model.ExecutionResultTypePending {
		t.Fatal("unapplied completion was reported as terminal")
	}
	var beforeReply model.Receipt
	if installed {
		h.Apply()
		beforeReply = lookup()
		h.Respond(fakeLost)
		if beforeReply.State.Type() != model.ExecutionResultTypeReadComplete {
			t.Fatal("installed status was not visible while its reply was held")
		}
	} else {
		h.Respond(fakeDropped)
	}
	got := lookup()
	result := "transactions/" + string(tx) + "/attempts/1/result.pb"
	body, ok := e.fb.object(result)
	if !ok {
		t.Fatal("result payload was not installed before the held status write")
	}
	if installed {
		if got.State.Type() != model.ExecutionResultTypeReadComplete {
			t.Fatalf("installed status returned state %v, want completed read", got.State.Type())
		}
		proof := got.State.ReadComplete()
		if proof != beforeReply.State.ReadComplete() || proof.Snapshot != pin.View.Snapshot.GetID() ||
			proof.Result.Location != e.fb.location(result) || proof.Result.Digest != sha256.Sum256(body.Data) {
			t.Fatal("late completion did not recover its historical snapshot and result reference")
		}
	} else if got.State.Type() != model.ExecutionResultTypePending {
		t.Fatal("stored result bytes were reported as completion after the status write was dropped")
	}
	cold, err := restart()
	if installed {
		if err != nil {
			t.Fatal(err)
		}
		settled, err := cold.Lookup(ctx, catalog.LookupArgs{Credential: call.Credential, Key: call.Command.Key(), OutcomeOnly: true})
		if err != nil || settled.Transaction != tx || settled.Attempt != got.Attempt || settled.State.Type() != got.State.Type() ||
			settled.State.ReadComplete() != got.State.ReadComplete() || settled.Results.Len() != 0 {
			t.Fatalf("reopened Store disagrees with GET-only reader: %v", err)
		}
	} else if cold != nil || fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatalf("cold admission accepted unconfirmed terminal enrollment: %v", err)
	}
	if n := len(e.fb.journal(fakeSent, func(r fakeRequest) bool {
		return (r.Client == "restart" || r.Client == "cold-store") && r.Op == fakePut
	})); n != 0 {
		t.Fatalf("cold recovery sent %d catalog writes", n)
	}
	if len(e.fb.journal(fakeSent, match)) != before+1 || len(e.fb.journal(fakeSent, func(r fakeRequest) bool {
		return r.Client == "late-receipt" && (r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb"))
	})) != 0 {
		t.Fatal("receipt recovery replayed a status write or fetched result rows")
	}
}

// TestReadResultStore separates ambiguous upload, result, terminal and cleanup effects. Only the first three can
// prevent a durable completion receipt. Before control recovery, replay of the same command must find its identity
// without reading result rows or sending new work. The supplied result is a fixture, not query execution.
func TestReadResultStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, target string
		reply        fakeReply
		wantErr      bool
	}{
		{"Success: confirmed result and duplicate completion", "", fakeAnswered, false},
		{"Success: lost upload acknowledgement", "/uploads/", fakeLost, false},
		{"Error: unapplied upload declaration", "/uploads/", fakeDropped, true},
		{"Success: lost result acknowledgement", "/result.pb", fakeLost, false},
		{"Error: unapplied result", "/result.pb", fakeDropped, true},
		{"Success: lost terminal acknowledgement", "/status.pb", fakeLost, false},
		{"Error: unapplied terminal status", "/status.pb", fakeDropped, true},
		{"Success: lost cleanup acknowledgement", crRegistry, fakeLost, false},
		{"Success: durable receipt despite an unapplied cleanup", crRegistry, fakeDropped, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance, restart := restartableProvider(t, e, 8)
		call := ptDurable(t, e, rcProcess{s: s})
		pin, err := s.Pin(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		match := func(r fakeRequest) bool {
			return r.Client == "borrow" && r.Op == fakePut && strings.Contains(r.Name, test.target)
		}
		before := len(e.fb.journal(fakeSent, match))
		if test.target != "" {
			e.fb.arm(fakeFault{Match: match, Reply: test.reply})
		}
		args := catalog.CompleteReadArgs{Pin: pin, Command: call.Command, Identity: *call.Identity, Result: pcResult(t, 2)}
		receipt, err := s.CompleteRead(ctx, args)
		if (err != nil) != test.wantErr || (receipt.State.Type() == model.ExecutionResultTypeReadComplete) == test.wantErr {
			t.Fatalf("%s: CompleteRead: %v, %v", test.name, receipt.State, err)
		}
		notOutcomeRead := func(r fakeRequest) bool { return r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb") }
		prior := len(e.fb.journal(fakeSent, notOutcomeRead))
		replayed, found, replayErr := s.Replay(ctx, call.Credential, call.Command)
		if !found || replayed.Transaction != call.Identity.Transaction || replayed.Principal != call.Command.Principal() ||
			replayed.Attempt != pin.Registration.Attempt || replayed.Results.Len() != 0 || len(e.fb.journal(fakeSent, notOutcomeRead)) != prior {
			t.Fatalf("%s: replay lost the attempt, read result rows or sent new work: %v, %v", test.name, replayed, replayErr)
		}
		if test.wantErr {
			if replayErr != nil || replayed.State.Type() != model.ExecutionResultTypePending {
				t.Fatalf("%s: unresolved replay: %v, %v", test.name, replayed.State, replayErr)
			}
		} else if fakeTypeOf(replayErr) != errors.TypeUnsupportedOperation || replayed.State.Type() != model.ExecutionResultTypeReadComplete ||
			replayed.State.ReadComplete() != receipt.State.ReadComplete() {
			t.Fatalf("%s: replay did not preserve completion while refusing result rows: %v, %v", test.name, replayed.State, replayErr)
		}
		pendingCleanup := test.target == crRegistry && test.reply == fakeDropped
		if err := recoverPool(); (err != nil) != (test.wantErr || pendingCleanup) {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		b := balance()
		if test.wantErr || pendingCleanup {
			if b[2] == 0 || len(ggRegistry(t, e).Registrations) != 1 {
				t.Fatalf("%s: unresolved output lost funding or registration: %v", test.name, b)
			}
		} else {
			if b[1] != 0 || b[2] != 0 || b[3] != 0 || b[0]+b[4] != e.capacity || len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatalf("%s: read not settled: %v", test.name, b)
			}
		}
		if !test.wantErr {
			again, err := s.CompleteRead(ctx, args)
			if err != nil || again.State.ReadComplete() != receipt.State.ReadComplete() {
				t.Fatalf("%s: repeat: %v, %v", test.name, again.State, err)
			}
			principal := call.Command.Principal()
			got, err := s.Lookup(ctx, catalog.LookupArgs{Principal: principal, Credential: e.access.credential(principal), Key: call.Command.Key(), OutcomeOnly: true})
			if err != nil || got.State.Type() != model.ExecutionResultTypeReadComplete || got.State.ReadComplete() != receipt.State.ReadComplete() {
				t.Fatalf("%s: lookup: %v, %v", test.name, got.State, err)
			}
			rows, err := s.Lookup(ctx, catalog.LookupArgs{Principal: principal, Credential: e.access.credential(principal), Key: call.Command.Key()})
			if fakeTypeOf(err) != errors.TypeUnsupportedOperation || rows.Results.Len() != 0 || rows.State.Type() != model.ExecutionResultTypeReadComplete {
				t.Fatalf("%s: stored rows must not bypass authorization: %v, %v", test.name, rows.State, err)
			}
			if test.target == "" {
				t.Logf("First durable read completed at snapshot %s; repeated completion and outcome lookup agreed, and lookup returned no stored rows.", got.State.ReadComplete().Snapshot)
			}
		}
		if test.target != "" && len(e.fb.journal(fakeSent, match)) != before+1 {
			t.Fatalf("%s: repeated physical send", test.name)
		}
		cold, err := restart()
		if blocked := test.wantErr || pendingCleanup; (err != nil) != blocked || (cold == nil) != blocked {
			t.Fatalf("%s: cold recovery: %v, %v", test.name, cold, err)
		}
		if cold != nil {
			principal := call.Command.Principal()
			got, err := cold.Lookup(ctx, catalog.LookupArgs{Credential: e.access.credential(principal), Key: call.Command.Key(), OutcomeOnly: true})
			if err != nil || got.State.Type() != model.ExecutionResultTypeReadComplete || got.State.ReadComplete() != receipt.State.ReadComplete() {
				t.Fatalf("%s: cold lookup: %v, %v", test.name, got.State, err)
			}
		}
		if len(e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return (r.Client == "restart" || r.Client == "cold-store") && r.Op == fakePut
		})) != 0 {
			t.Fatalf("%s: restart replayed a catalog write", test.name)
		}
	}
}
