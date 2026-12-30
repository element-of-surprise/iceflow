package catalog_test

// TEST-ONLY. c11's focused companion to 544's TestRCPAuthExpiry (runtime-tests-c/auth-red, SHA256SUMS 19839eb0), with
// its rcp helpers unchanged: what the failed Commit itself returns once its credential lapsed under the pointer lease.

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestRCPAuthExpiryResult requires a Commit whose credential lapses while its pointer lease acquisition is in flight to
// report the capability it used: the attempt was saved committing before the capability's lease was sent, so the
// outcome belongs to resolution (DESIGN.md 2246-2253; Astra's used-capability rule), which returns Indeterminate with a
// retryable IndeterminateCommit error while the lease is held. A permanent Unauthenticated error would tell the caller
// the transaction certainly failed while its capability can still be resolved either way. Only this hold is placement
// independent: a credential lapsing on an earlier pre-gate read may legally be rejected by an extra early check before
// the capability is used, and that unused capability may then commit with a fresh credential.
func TestRCPAuthExpiryResult(t *testing.T) {
	t.Parallel()

	e := newRCEnv(t, rcOptions{})
	access := newRCPAccess(e)
	p := rcpAttach(e, func(a *catalog.NewArgs) { a.Dependencies.Access = access })
	x := rcpWriter(t, e, p)
	pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
	if err != nil {
		t.Fatalf("TestRCPAuthExpiryResult: Prepare: %v", err)
	}
	lease := rcpLease(x)
	held := e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
		return r.Client == p.client && r.Op == fakeAcquire && r.Lease == lease
	}, Hold: true})
	cred := access.expiring(x.principal, e.fb.clock.Now().Add(2*time.Second))
	mark := len(e.fb.events())

	var got model.TransactionResult
	returned := make(chan struct{})
	g := context.Pool(t.Context()).Group()
	g.Go(t.Context(), func(context.Context) error {
		defer close(returned)
		got, err = p.s.Commit(t.Context(), catalog.CommitArgs{Proposal: pp, Command: x.cmd, Credential: cred})
		return nil
	})
	held.InFlight()
	e.fb.clock.Advance(3 * time.Second)
	held.Apply()
	held.Respond(fakeAnswered)
	<-returned
	if werr := g.Wait(t.Context()); werr != nil {
		t.Fatalf("TestRCPAuthExpiryResult: %v", werr)
	}

	if n := len(rcpSent(e, mark, fakePut, currentRel)); n != 0 {
		t.Errorf("TestRCPAuthExpiryResult: %d pointer writes with an expired credential", n)
	}
	if got.Type() != model.TransactionResultTypeIndeterminate {
		t.Errorf("TestRCPAuthExpiryResult: Commit = %v, want Indeterminate", got.Type())
	}
	if diff := rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable); diff != "" {
		t.Errorf("TestRCPAuthExpiryResult: Commit: %s", diff)
	}
}
