package catalog_test

import (
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// storeIdentityDispatch supplies a dedicated fixture Blob client when the catalog requests its attachment.
type storeIdentityDispatch func(catalog.ControlAttachArgs) (catalog.ControlClient, error)

// Attach binds the whole limited client; no control method falls back to the fixture dispatcher.
func (d storeIdentityDispatch) Attach(args catalog.ControlAttachArgs) (catalog.ControlClient, error) {
	return d(args)
}

// TestIdentityStore drives Store.Identify without fixture-provided identity bytes, transaction IDs, funding or
// interposed reconciliation. A readback may confirm a record but cannot attribute an unacknowledged create.
func TestIdentityStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault       string
		reply             fakeReply
		terminal          fakeReply
		reserve           bool
		registry          fakeReply
		clear             fakeReply
		existing, wantErr bool
	}{
		{name: "Success: acknowledged identity and status"},
		{name: "Success: acknowledged lease-conditioned registry reservation", reserve: true},
		{name: "Success: lost clear acknowledgement confirmed by readback", reserve: true, clear: fakeLost},
		{name: "Error: dropped clear stays funded after terminal status", reserve: true, clear: fakeDropped},
		{name: "Success: lost registry acknowledgement confirmed by readback", reserve: true, registry: fakeLost},
		{name: "Error: absent registry replacement cannot yield a ticket", reserve: true, registry: fakeDropped},
		{name: "Success: terminal admission failure applied with lost reply", terminal: fakeLost},
		{name: "Error: dropped terminal admission failure keeps completion funded", terminal: fakeDropped},
		{name: "Success: lost identity acknowledgement read back as existing", fault: "identity.pb", reply: fakeLost, existing: true},
		{name: "Success: lost status acknowledgement read back", fault: "status.pb", reply: fakeLost},
		{name: "Error: absent identity cannot be retried from a funded cell", fault: "identity.pb", reply: fakeDropped, wantErr: true},
		{name: "Error: absent initial status cannot be retried from a funded cell", fault: "status.pb", reply: fakeDropped, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		e.bootstrap(e.open())
		const root = "pool.pb"
		cells := newFakeBlob(t, "provider", "p")
		policy := &dispatch.ScopeCells{FormatVersion: 1, Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix, Capacity: e.capacity}
		if !test.reserve {
			policy.PendingOperations = proto.Uint32(1)
			policy.PendingBytes = proto.Int64(e.capacity)
		}
		cells.seed(root, chMarshal(t, policy))
		p := catalog.ProbeScopePool(cells.client("p", 1), e.fb.client("recovery", 1), cells.location(root), e.scope, e.capacity)
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		var c catalog.ControlClient
		args := e.args(uuid.New().String())
		args.Dependencies.Control = storeIdentityDispatch(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
			// Reserve needs three IDs; ReleaseReservation takes a fresh gate and pointer lease.
			bound, err := catalog.ProbeBindDispatch(d, ctx, a, e.fb.client("identity-target", 5))
			if err != nil {
				return nil, err
			}
			c = bound
			return bound, nil
		})
		s, err := catalog.New(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		s.SetTestClock(e.fb.clock.Now, func(context.Context, time.Duration) error { t.Fatal("unexpected sleep"); return nil })
		principal := newTestPrincipal()
		now := e.fb.clock.Now()
		cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(principal, cmd.Kind())
		call := catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute)}
		match := func(name string) func(fakeRequest) bool {
			return func(r fakeRequest) bool {
				return r.Op == fakePut && r.Client == "identity-target" && strings.HasSuffix(r.Name, "/"+name)
			}
		}
		if test.fault != "" {
			e.fb.arm(fakeFault{Match: match(test.fault), Reply: test.reply})
		}
		id, err := s.Identify(ctx, call)
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeIndeterminateCommit || id.Transaction != "" || len(e.fb.journal(fakeSent, match(test.fault))) != 1 {
				t.Fatalf("%s: unresolved identify replayed or misclassified: %+v, %v", test.name, id, err)
			}
			if err := catalog.ProbeRecoverPool(p, ctx); err == nil {
				t.Fatalf("%s: absent pending effect settled", test.name)
			}
			continue
		}
		if err != nil || id.Existing != test.existing || id.Transaction == "" {
			t.Fatalf("%s: identify: %+v, %v", test.name, id, err)
		}
		for _, name := range []string{"identity.pb", "status.pb"} {
			rel := chTxRel(id.Transaction, name)
			if _, ok := e.fb.object(rel); !ok || len(e.fb.journal(fakeSent, e.fb.on(fakePut, rel))) != 1 {
				t.Fatalf("expected one physical create of %s", rel)
			}
		}
		repeat, err := s.Identify(ctx, call)
		if err != nil || !repeat.Existing || repeat.Transaction != id.Transaction ||
			len(e.fb.journal(fakeSent, match("identity.pb"))) != 1 || len(e.fb.journal(fakeSent, match("status.pb"))) != 1 {
			t.Fatalf("%s: repeated identity or physical replay: %+v, %v", test.name, repeat, err)
		}
		if err := c.Reconcile(ctx, catalog.ControlWork{Transaction: id.Transaction}); err != nil {
			t.Fatal(err)
		}
		balance, err := catalog.ProbeScopeBalance(ctx, p)
		identity, _ := e.fb.object(chTxRel(id.Transaction, "identity.pb"))
		status, _ := e.fb.object(chTxRel(id.Transaction, "status.pb"))
		size := int64(len(identity.Data) + len(status.Data))
		if err != nil || balance != [5]int64{size, 0, 0, 0, e.capacity - size} {
			t.Fatalf("recovered balance %v, %v", balance, err)
		}
		if test.fault == "" {
			const registry = "control/lifetimes.pb"
			prior, _ := e.fb.object(registry)
			if test.registry == fakeLost || test.registry == fakeDropped {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, registry), Reply: test.registry})
			}
			if test.terminal == fakeLost || test.terminal == fakeDropped {
				e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return match("status.pb")(r) && r.IfMatch != "" && r.IfMatch != status.ETag }, Reply: test.terminal})
			}
			ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: id, Command: cmd, Credential: call.Credential, Deadline: call.Deadline})
			if test.reserve {
				want := test.registry != fakeDropped
				if (err == nil) != want || (ticket.ID != "") != want {
					t.Fatalf("%s: ticket %v, err %v", test.name, ticket, err)
				}
				if want && (ticket.Attempt != 1 || ticket.Transaction != id.Transaction || ticket.Holder != args.Incarnation) {
					t.Fatalf("%s: wrong ticket %v", test.name, ticket)
				}
				p2 := catalog.ProbeScopePool(cells.client("restart-p", 1), e.fb.client("restart-t", 1), cells.location(root), e.scope, e.capacity)
				if err := catalog.ProbeRecoverPool(p2, ctx); (err == nil) != want {
					t.Fatalf("%s: recovery %v", test.name, err)
				}
				after, _ := e.fb.object(registry)
				var actual storage.LifetimesRecord
				if err := proto.Unmarshal(after.Data, &actual); err != nil {
					t.Fatal(err)
				}
				if (after.ETag != prior.ETag) != want || (actual.Reservation != nil) != want || actual.GetReservation().GetTicketId() != ticket.ID {
					t.Fatalf("%s: reservation %v", test.name, actual.Reservation)
				}
				reqs := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "identity-target" && e.fb.on(fakePut, registry)(r) })
				if len(reqs) != 1 || reqs[0].Request.IfMatch != prior.ETag || reqs[0].Request.Lease == (blob.LeaseID{}) ||
					len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "restart-t" && r.Op == fakePut })) != 0 {
					t.Fatalf("%s: unexpected registry writes: %v", test.name, reqs)
				}
				if want {
					if test.clear == fakeDropped || test.clear == fakeLost {
						e.fb.arm(fakeFault{Match: e.fb.on(fakePut, registry), Reply: test.clear})
					}
					releaseErr := s.ReleaseReservation(ctx, ticket)
					cleared := test.clear != fakeDropped
					if (releaseErr == nil) != cleared {
						t.Fatalf("%s: release %v", test.name, releaseErr)
					}
					if err := catalog.ProbeRecoverPool(p2, ctx); (err == nil) != cleared {
						t.Fatalf("%s: clear recovery: %v", test.name, err)
					}
					last, _ := e.fb.object(registry)
					if err := proto.Unmarshal(last.Data, &actual); err != nil {
						t.Fatal(err)
					}
					if (actual.Reservation == nil) != cleared {
						t.Fatalf("%s: final reservation %v", test.name, actual.Reservation)
					}
					finalStatus, _ := e.fb.object(chTxRel(id.Transaction, "status.pb"))
					var st storage.StatusRecord
					if err := proto.Unmarshal(finalStatus.Data, &st); err != nil || len(st.Attempts) != 1 || st.Attempts[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
						t.Fatalf("%s: terminal status %v, %v", test.name, &st, err)
					}
					used := int64(len(identity.Data) + len(finalStatus.Data) + len(last.Data) - len(prior.Data))
					b, err := catalog.ProbeScopeBalance(ctx, p2)
					if err != nil || b != [5]int64{used, 0, 0, 0, e.capacity - used} {
						t.Fatalf("%s: final balance %v, %v; want retained %d", test.name, b, err, used)
					}
					reqs = e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "identity-target" && e.fb.on(fakePut, registry)(r) })
					if len(reqs) != 2 || reqs[1].Request.IfMatch != after.ETag || reqs[1].Request.Lease == reqs[0].Request.Lease || reqs[1].Request.Lease == (blob.LeaseID{}) {
						t.Fatalf("%s: clear did not retain its own original condition: %v", test.name, reqs)
					}
				}
				continue
			}
			if err == nil || ticket.ID != "" {
				t.Fatalf("unsupported registry write returned a ticket: %v, %v", ticket, err)
			}
			applied, _ := e.fb.object(chTxRel(id.Transaction, "status.pb"))
			var record storage.StatusRecord
			if perr := proto.Unmarshal(applied.Data, &record); perr != nil {
				t.Fatal(perr)
			}
			replacements := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "identity-target" && r.Op == fakePut && !r.IfNoneMatch })
			if len(replacements) != 2 || replacements[0].Request.IfMatch != status.ETag || replacements[0].Request.Lease != (blob.LeaseID{}) ||
				replacements[1].Request.IfMatch == status.ETag || replacements[1].Request.Lease != (blob.LeaseID{}) {
				t.Fatalf("%s: Reserve dispatched unexpected writes: %v (Reserve: %v)", test.name, replacements, err)
			}
			b, err := catalog.ProbeScopeBalance(ctx, p)
			used := int64(len(identity.Data) + len(applied.Data))
			if test.terminal == fakeDropped {
				if err != nil || record.Revision != 1 || record.GetActiveAttempt() != 1 || b[0] != used || b[1]+b[2] != rcEnvelope || b[4] != e.capacity-used-rcEnvelope {
					t.Fatalf("%s: unresolved terminal effect lost its funding: %v, %v, %v", test.name, &record, b, err)
				}
				if err := catalog.ProbeRecoverPool(p, ctx); err == nil {
					t.Fatal("absent terminal status was confirmed")
				}
				if len(e.fb.journal(fakeSent, match("status.pb"))) != 3 {
					t.Fatal("recovery resent a status write")
				}
				continue
			}
			if record.GetRevision() != 2 || record.ActiveAttempt != nil || len(record.Attempts) != 1 || record.Attempts[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
				t.Fatalf("%s: failed Reserve did not terminate its attempt: %v", test.name, &record)
			}
			if err != nil || b != [5]int64{used, 0, 0, 0, e.capacity - used} {
				t.Fatalf("attempt retained the wrong terminal charge: %v, %v", b, err)
			}
		}
	}
}
