package catalog_test

// Runtime tests of the native catalog's control writes through the TEST-ONLY stateful dispatcher of
// controlfake_test.go, in the rcEnv of runtime_c_env_test.go. Unlike the TestCHFake self-checks, they drive real catalog
// methods, so the writes, their classes and their resends are the catalog's own.

import (
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
)

// chCatalogOps returns copies of the dispatcher's recorded writes to rel, in admission order.
func chCatalogOps(d *chDispatcher, rel string) []chOp {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []chOp
	for _, op := range d.ops {
		if op.Rel == rel {
			cp := *op
			cp.data = nil
			out = append(out, cp)
		}
	}
	slices.SortFunc(out, func(a, b chOp) int { return a.Seq - b.Seq })
	return out
}

// chCatalogPendingDebt is the summed envelope of every pending recorded write.
func chCatalogPendingDebt(d *chDispatcher) int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	var sum int64
	for _, op := range d.ops {
		if op.State == chPending {
			sum += op.Envelope
		}
	}
	return sum
}

// TestCHCatalogIdentify drives Identify of a new transaction whose identity or status create is dispatched and lost
// before the backend applies it. Identify resends the lost create once under a fresh operation ID with the identical
// bytes, condition and class after its read-back finds it absent; the dispatcher must admit that resend from the
// identity initialization's own budget, keep the lost create's debt and never send one operation twice. Only the
// permanent status record's resend is covered by the pending create it repeats; the identity's is charged in full.
// A later Reconcile of the identity initialization through a new client charges the lost create, which its resend
// proves present, and leaves no debt.
func TestCHCatalogIdentify(t *testing.T) {
	t.Parallel()

	const (
		identity = "identity.pb"
		status   = "status.pb"
	)
	tests := []struct {
		name string
		// dropped names the transaction record whose first create is lost unapplied; "" loses nothing.
		dropped string
		// wantPuts is the number of Puts of each transaction record.
		wantPuts map[string]int
		// credited expects the resend's own envelope to be zero: the lost create it repeats covers it.
		credited bool
	}{
		{name: "Success: a new identity and its initial status", wantPuts: map[string]int{identity: 1, status: 1}},
		{
			name: "Success: an identity create lost unapplied is resent once", dropped: identity,
			wantPuts: map[string]int{identity: 2, status: 1},
		},
		{
			name: "Success: a required status create lost unapplied is resent once from the identity's budget", dropped: status,
			wantPuts: map[string]int{identity: 1, status: 2}, credited: true,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		principal := newTestPrincipal()
		now := e.fb.clock.Now()
		cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(principal, cmd.Kind())
		if test.dropped != "" {
			// The env holds one transaction, so the first Put of any transaction's record of that name is its.
			prefix := e.fb.name("transactions") + "/"
			suffix := "/" + test.dropped
			e.fb.arm(fakeFault{
				Match: func(r fakeRequest) bool {
					return r.Op == fakePut && strings.HasPrefix(r.Name, prefix) && strings.HasSuffix(r.Name, suffix)
				},
				Reply: fakeDropped,
			})
		}

		id, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
			Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
		})
		if err != nil {
			t.Errorf("TestCHCatalogIdentify(%s): got err == %v, want err == nil", test.name, err)
			continue
		}
		if id.Existing || id.Attempt != 0 {
			t.Errorf("TestCHCatalogIdentify(%s): got existing %t and attempt %d, want a new identity without an attempt", test.name, id.Existing, id.Attempt)
		}
		rel := func(name string) string { return "transactions/" + string(id.Transaction) + "/" + name }
		for _, name := range []string{identity, status} {
			if got := len(e.fb.journal(fakeSent, e.fb.on(fakePut, rel(name)))); got != test.wantPuts[name] {
				t.Errorf("TestCHCatalogIdentify(%s): got %d Puts of %s, want %d", test.name, got, name, test.wantPuts[name])
			}
			if ops := chCatalogOps(e.control, rel(name)); len(ops) != test.wantPuts[name] {
				t.Errorf("TestCHCatalogIdentify(%s): the dispatcher recorded %d writes of %s, want one per Put, %d", test.name, len(ops), name, test.wantPuts[name])
			}
		}

		var gotIdentity storage.IdentityRecord
		var gotStatus storage.StatusRecord
		idObj, iok := e.fb.object(rel(identity))
		stObj, sok := e.fb.object(rel(status))
		if !iok || !sok {
			t.Errorf("TestCHCatalogIdentify(%s): identity stored %t and status stored %t, want both", test.name, iok, sok)
			continue
		}
		if err := proto.Unmarshal(idObj.Data, &gotIdentity); err != nil {
			t.Errorf("TestCHCatalogIdentify(%s): identity record: %v", test.name, err)
			continue
		}
		if err := proto.Unmarshal(stObj.Data, &gotStatus); err != nil {
			t.Errorf("TestCHCatalogIdentify(%s): status record: %v", test.name, err)
			continue
		}
		wantStatus := &storage.StatusRecord{
			FormatVersion: 1, TransactionId: string(id.Transaction), RequestDigest: gotIdentity.GetRequestDigest(),
			ExecutionMode: gotIdentity.GetExecutionMode(),
		}
		if gotIdentity.GetTransactionId() != string(id.Transaction) || !proto.Equal(&gotStatus, wantStatus) {
			t.Errorf("TestCHCatalogIdentify(%s): got identity of %q and status %v, want the identity of %s and its initial status %v",
				test.name, gotIdentity.GetTransactionId(), &gotStatus, id.Transaction, wantStatus)
		}

		if test.dropped != "" {
			ops := chCatalogOps(e.control, rel(test.dropped))
			if len(ops) == 0 {
				t.Errorf("TestCHCatalogIdentify(%s): no write of %s was recorded", test.name, test.dropped)
				continue
			}
			lost, resend := ops[0], ops[len(ops)-1]
			if lost.State != chPending || lost.Envelope != lost.Size || lost.Sends != 1 {
				t.Errorf("TestCHCatalogIdentify(%s): the lost create is %v with envelope %d of %d bytes after %d sends, want it pending with its whole size as debt after one send",
					test.name, lost.State, lost.Envelope, lost.Size, lost.Sends)
			}
			wantEnvelope := resend.Size
			if test.credited {
				wantEnvelope = 0
			}
			if resend.ID == lost.ID || resend.State != chApplied || resend.Envelope != wantEnvelope || resend.Sends != 1 {
				t.Errorf("TestCHCatalogIdentify(%s): the resend is %v with envelope %d of %d bytes after %d sends, want a new operation applied with envelope %d after one send",
					test.name, resend.State, resend.Envelope, resend.Size, resend.Sends, wantEnvelope)
			}
		}
		before := e.control.state()
		if sum := chCatalogPendingDebt(e.control); before.Debt != sum {
			t.Errorf("TestCHCatalogIdentify(%s): the dispatcher's debt is %d, want its pending writes' %d", test.name, before.Debt, sum)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogIdentify(%s): %s", test.name, msg)
		}

		c, err := e.control.Attach(catalog.ControlAttachArgs{
			Scope: e.control.policy.Scope, Incarnation: uuid.New().String(), RetainedControlBytes: e.control.policy.Capacity,
		})
		if err != nil {
			t.Fatalf("TestCHCatalogIdentify(%s): Attach: %v", test.name, err)
		}
		if err := c.Reconcile(t.Context(), catalog.ControlWork{Transaction: id.Transaction}); err != nil {
			t.Errorf("TestCHCatalogIdentify(%s): Reconcile: %v", test.name, err)
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCHCatalogIdentify(%s): Close: %v", test.name, err)
		}
		if after := e.control.state(); after.Debt != 0 || after.Settled-before.Settled != before.Debt {
			t.Errorf("TestCHCatalogIdentify(%s): Reconcile left debt %d and settled %d more bytes, want no debt and the %d bytes of debt settled",
				test.name, after.Debt, after.Settled-before.Settled, before.Debt)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogIdentify(%s): after Reconcile: %s", test.name, msg)
		}
		for _, line := range rcBodies(e) {
			t.Errorf("TestCHCatalogIdentify(%s): %s", test.name, line)
		}
	}
}
