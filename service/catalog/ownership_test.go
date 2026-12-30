package catalog_test

// Ownership-publication rows over the ccCase of command_contracts_test.go. Each row publishes a same-generation owner
// reassignment of the case's tables through the actual Store's PublishOwnership, whose identity, reservation, exact
// pin, evidence, Prepare and Commit run against the fake Blob, control, access and publisher fixture. No row seeds an
// object the Store writes itself.

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// owNext is a new node-z process's ownership of a table owned by was, at was's next epoch.
func owNext(was model.Owner) model.Owner {
	return model.Owner{
		Node: "node-z", Incarnation: uuid.New().String(), ReplicaID: 7, Endpoint: "dns:///node-z.iceflow:443",
		Generation: was.Generation, Epoch: was.Epoch + 1,
	}
}

// owArgs is a valid reassignment, on the case's base, of each named table to a new process at its next epoch. It
// allows the case's principal to read and run reassignments.
func (c *ccCase) owArgs(names ...model.TableName) catalog.OwnershipArgs {
	c.t.Helper()
	c.e.access.policy.allow(c.principal, "read", "administer", model.KindReassignOwners)
	owners := map[model.TableID]model.Owner{}
	for _, name := range names {
		t, ok := c.base.Snapshot.GetTables().Get(name)
		if !ok {
			c.t.Fatalf("ccCase.owArgs: base has no table %v", name)
		}
		owners[t.GetID()] = owNext(t.GetOwner())
	}
	return catalog.OwnershipArgs{
		Principal: c.principal, Credential: c.e.access.credential(c.principal), Key: c.key(), Deadline: c.deadline(),
		Generation: c.base.Snapshot.GetGeneration(), Basis: c.base.Pointer.SnapshotID, BasisRecord: c.base.Pointer.Snapshot,
		Owners: immutable.NewMap(owners),
	}
}

// owCand is the base's state with each table of args owned by its next owner.
func (c *ccCase) owCand(args catalog.OwnershipArgs) catalog.CatalogState {
	k := c.cand()
	for name, t := range k.tables {
		if next, ok := args.Owners.Get(t.GetID()); ok {
			k.edit(c.t, name, func(t *model.Table) { t.Owner = next })
		}
	}
	return k.state()
}

// owGrantOps publishes the ops namespace's create grant to the other principal, so the previous base is not current.
func (c *ccCase) owGrantOps() {
	c.t.Helper()
	k := c.cand()
	k.grants = append(k.grants, model.NamespaceGrant{Namespace: "ops", Principal: c.other})
	c.publish(ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{
		Namespace: "ops", Principals: []*pb.Principal{testPBPrincipal(c.other)},
	}}}), cand: k})
}

// owCommand is the internal command PublishOwnership identifies args with when its identity requests deadline.
func (c *ccCase) owCommand(args catalog.OwnershipArgs, deadline time.Time) model.FrozenCommand {
	c.t.Helper()
	var ids []model.TableID
	for id := range args.Owners.All() {
		ids = append(ids, id)
	}
	v, err := model.NewReassignOwners(c.t.Context(), ids)
	if err != nil {
		c.t.Fatalf("ccCase.owCommand: %v", err)
	}
	var cmd model.Command
	cmd.SetReassignOwners(v)
	f, err := model.FreezeInternal(c.t.Context(), model.InternalArgs{Principal: c.principal, Key: args.Key, Deadline: deadline, Command: cmd})
	if err != nil {
		c.t.Fatalf("ccCase.owCommand: %v", err)
	}
	return f
}

// owIdentify identifies args's command through p, requested until deadline, as a caller that crashed before
// reserving it would.
func (c *ccCase) owIdentify(p rcProcess, args catalog.OwnershipArgs, deadline time.Time) catalog.Identity {
	c.t.Helper()
	id, err := p.s.Identify(c.t.Context(), catalog.IdentityArgs{
		Command: c.owCommand(args, deadline), Credential: c.e.access.credential(c.principal), Deadline: deadline,
	})
	if err != nil {
		c.t.Fatalf("ccCase.owIdentify: %v", err)
	}
	return id
}

// owReserve is a generic Reserve of args's identity through p, which must not allocate a second attempt. A ticket it
// wrongly returns is released.
func (c *ccCase) owReserve(p rcProcess, args catalog.OwnershipArgs) error {
	c.t.Helper()
	cmd := c.owCommand(args, args.Deadline)
	cred := c.e.access.credential(c.principal)
	id, err := p.s.Identify(c.t.Context(), catalog.IdentityArgs{Command: cmd, Credential: cred, Deadline: args.Deadline})
	if err != nil {
		return err
	}
	ticket, err := p.s.Reserve(c.t.Context(), catalog.ReserveArgs{Identity: id, Command: cmd, Credential: cred, Deadline: id.Deadline})
	if err != nil {
		return err
	}
	if err := p.s.ReleaseReservation(c.t.Context(), ticket); err != nil {
		c.t.Errorf("ccCase.owReserve: releasing wrongly reserved attempt %d: %v", ticket.Attempt, err)
	}
	return nil
}

// owLookup is a Lookup of args's key through p.
func (c *ccCase) owLookup(p rcProcess, args catalog.OwnershipArgs) (model.Receipt, error) {
	return p.s.Lookup(c.t.Context(), catalog.LookupArgs{
		Credential: c.e.access.credential(c.principal), Principal: c.principal, Key: args.Key, OutcomeOnly: true,
	})
}

// owAttempts is the attempts the status of transaction tx records.
func (c *ccCase) owAttempts(tx model.TransactionID) []*storage.AttemptStatus {
	c.t.Helper()
	st := &storage.StatusRecord{}
	ocDecode(c.t, c.e, "transactions/"+string(tx)+"/status.pb", st)
	return st.GetAttempts()
}

// owOutcome reports how r, returned with err, differs from attempt 1's complete publication with outcome want. An
// unset or pending execution state, or an unset outcome, is never an outcome.
func owOutcome(r model.Receipt, err error, want model.TransactionResultType) string {
	switch {
	case err != nil:
		return fmt.Sprintf("got err == %v, want attempt 1's %v", err, want)
	case r.Attempt != 1:
		return fmt.Sprintf("got attempt %d, want attempt 1's %v", r.Attempt, want)
	case r.State.Type() != model.ExecutionResultTypePublicationComplete:
		return fmt.Sprintf("got execution state %v, want attempt 1's %v", r.State.Type(), want)
	}
	o := r.State.PublicationComplete().Outcome
	if got := o.Type(); got != want || got == model.TransactionResultTypeNotSet {
		return fmt.Sprintf("got outcome %v, want %v", got, want)
	}
	return ""
}

// owPending reports how r, returned with err, differs from attempt 1's Pending receipt. An unset execution state or
// a completed one, even without an outcome, is not Pending.
func owPending(r model.Receipt, err error) string {
	switch {
	case err != nil:
		return fmt.Sprintf("got err == %v, want attempt 1 pending", err)
	case r.Attempt != 1:
		return fmt.Sprintf("got attempt %d, want attempt 1 pending", r.Attempt)
	case r.State.Type() != model.ExecutionResultTypePending:
		return fmt.Sprintf("got execution state %v, want attempt 1 pending", r.State.Type())
	}
	return ""
}

// owCommitted reports how r differs from the committed receipt of attempt 1 that published the catalog current
// through p.
func (c *ccCase) owCommitted(p rcProcess, r model.Receipt) string {
	c.t.Helper()
	v, err := p.s.Current(c.t.Context())
	if err != nil {
		return "Current: " + err.Error()
	}
	if msg := owOutcome(r, nil, model.TransactionResultTypeCommitted); msg != "" {
		return msg
	}
	if r.Principal != c.principal {
		return "the receipt is not the reassigning principal's"
	}
	o := r.State.PublicationComplete().Outcome
	switch got := o.Committed(); {
	case got.Snapshot != v.Pointer.SnapshotID || got.Sequence != v.Pointer.Sequence:
		return "the receipt's snapshot is not the current one"
	case v.Pointer.Transaction != r.Transaction || v.Pointer.Attempt != r.Attempt:
		return "the current snapshot was not published by the receipt's attempt"
	}
	return ""
}

// owEdit is owners with f applied to each owner.
func owEdit(owners immutable.Map[model.TableID, model.Owner], f func(*model.Owner)) immutable.Map[model.TableID, model.Owner] {
	m := owners.Copy()
	for id, o := range m {
		f(&o)
		m[id] = o
	}
	return immutable.NewMap(m)
}

func TestPublishOwnership(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		setup ccSetup
		// tables are the reassigned tables; sales.orders when empty.
		tables []model.TableName
		// edit changes the valid arguments.
		edit func(c *ccCase, a *catalog.OwnershipArgs)
		// before runs after edit and before the call.
		before   func(c *ccCase)
		canceled bool
		wantErr  bool
		// consumed is whether the failed call consumed the transaction's one attempt, which a repeated call then
		// finds Uncommitted. Otherwise the key has no attempt.
		consumed bool
	}{
		{name: "Success: reassigns one table and keeps the rest of the catalog"},
		{name: "Success: reassigns every listed table and keeps namespace grants", setup: ccGranted, tables: []model.TableName{ccOrders, ccItems}},
		{
			name:    "Error: the basis is no longer the current catalog",
			before:  func(c *ccCase) { c.owGrantOps() },
			wantErr: true, consumed: true,
		},
		{
			name:    "Error: the basis record reference is not the current snapshot's",
			edit:    func(c *ccCase, a *catalog.OwnershipArgs) { a.BasisRecord.Digest[0] ^= 1 },
			wantErr: true, consumed: true,
		},
		{
			name: "Error: the generation is not the basis's",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Generation = model.GenerationID(uuid.New())
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { o.Generation = a.Generation })
			},
			wantErr: true, consumed: true,
		},
		{
			name: "Error: a next owner skips an epoch",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { o.Epoch++ })
			},
			wantErr: true, consumed: true,
		},
		{
			name: "Error: a next owner is the table's current process",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { *o = c.owner(o.Epoch) })
			},
			wantErr: true, consumed: true,
		},
		{
			name: "Error: names a table the basis does not have",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				o := owNext(c.owner(1))
				a.Owners = immutable.NewMap(map[model.TableID]model.Owner{model.TableID(uuid.New()): o})
			},
			wantErr: true, consumed: true,
		},
		{
			name: "Error: the execute policy refuses the reassignment",
			before: func(c *ccCase) {
				c.e.access.policy.deny(c.principal, model.KindReassignOwners)
			},
			wantErr: true, consumed: true,
		},
		{
			name: "Error: the publisher policy refuses this process's admission",
			before: func(c *ccCase) {
				c.e.pubs.policy.deny(c.e.pubs.process(c.p.incarnation), rcStage(catalog.StageAdmission))
			},
			wantErr: true, consumed: true,
		},
		{
			name: "Error: a next owner is in another generation than the reassignment",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { o.Generation = model.GenerationID(uuid.New()) })
			},
			wantErr: true,
		},
		{
			name: "Error: a next owner has no endpoint",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { o.Endpoint = "" })
			},
			wantErr: true,
		},
		{
			name: "Error: a next owner's endpoint is not UTF-8",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { o.Endpoint = "dns:///node-z\xff:443" })
			},
			wantErr: true,
		},
		{
			name: "Error: a next owner's node is not UTF-8",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { o.Node = "node-\xff" })
			},
			wantErr: true,
		},
		{
			name: "Error: a next owner is at epoch zero, which follows no epoch",
			edit: func(c *ccCase, a *catalog.OwnershipArgs) {
				a.Owners = owEdit(a.Owners, func(o *model.Owner) { o.Epoch = 0 })
			},
			wantErr: true,
		},
		{
			name:    "Error: the principal is malformed",
			edit:    func(c *ccCase, a *catalog.OwnershipArgs) { a.Principal.SubjectID = "\xff" },
			wantErr: true,
		},
		{
			name:    "Error: a zero basis record digest is another basis, not a malformed argument",
			edit:    func(c *ccCase, a *catalog.OwnershipArgs) { a.BasisRecord.Digest = model.Digest{} },
			wantErr: true, consumed: true,
		},
		{
			name:    "Error: the credential proves another principal",
			edit:    func(c *ccCase, a *catalog.OwnershipArgs) { a.Credential = c.e.access.credential(c.other) },
			wantErr: true,
		},
		{
			name:     "Error: the caller's context is canceled",
			canceled: true,
			wantErr:  true,
		},
	}

	for _, test := range tests {
		c := newCCCase(t, test.setup)
		tables := test.tables
		if len(tables) == 0 {
			tables = []model.TableName{ccOrders}
		}
		args := c.owArgs(tables...)
		if test.edit != nil {
			test.edit(c, &args)
		}
		cand := c.owCand(args)
		if test.before != nil {
			test.before(c)
		}
		before, err := c.p.s.Current(t.Context())
		if err != nil {
			t.Fatalf("TestPublishOwnership(%s): Current: %v", test.name, err)
		}
		ctx := t.Context()
		if test.canceled {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		}
		got, err := c.p.s.PublishOwnership(ctx, args)
		t.Logf("TestPublishOwnership(%s): err = %v", test.name, err)
		if (err != nil) != test.wantErr {
			t.Errorf("TestPublishOwnership(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if !test.wantErr {
			if msg := c.owCommitted(c.p, got); msg != "" {
				t.Errorf("TestPublishOwnership(%s): %s", test.name, msg)
				continue
			}
			if msg := c.matches(cand); msg != "" {
				t.Errorf("TestPublishOwnership(%s): %s", test.name, msg)
			}
		} else {
			if got.Transaction != "" || got.Attempt != 0 {
				t.Errorf("TestPublishOwnership(%s): returned receipt %+v with its error", test.name, got)
			}
			if after, _ := c.p.s.Current(t.Context()); after.Pointer.SnapshotID != before.Pointer.SnapshotID {
				t.Errorf("TestPublishOwnership(%s): a failed reassignment moved the current catalog", test.name)
			}
		}
		if !test.wantErr || test.consumed {
			// A repeated call, from another process, finds the one attempt and never allocates or commits another.
			other := c.e.open()
			args.Credential = c.e.access.credential(c.principal)
			mark := len(c.e.fb.events())
			again, err := other.s.PublishOwnership(t.Context(), args)
			want := model.TransactionResultTypeCommitted
			if test.wantErr {
				want = model.TransactionResultTypeUncommitted
			}
			if msg := owOutcome(again, err, want); msg != "" {
				t.Errorf("TestPublishOwnership(%s): repeated call: %s", test.name, msg)
				continue
			}
			if !test.wantErr && again.Transaction != got.Transaction {
				t.Errorf("TestPublishOwnership(%s): repeated call's transaction is %s, want %s", test.name, again.Transaction, got.Transaction)
				continue
			}
			if n := len(rcpSent(c.e, mark, fakePut, currentRel)); n != 0 {
				t.Errorf("TestPublishOwnership(%s): the repeated call sent %d pointer writes", test.name, n)
			}
			// PublishOwnership's own Reserve, racing another call's allocation, branches on this AlreadyExists to look
			// the attempt up.
			if msg := rcCheckErr(c.owReserve(other, args), true, errors.TypeAlreadyExists, rcAnyPermanence); msg != "" {
				t.Errorf("TestPublishOwnership(%s): a generic Reserve of the identity: %s", test.name, msg)
			}
			if n := len(c.owAttempts(again.Transaction)); n != 1 {
				t.Errorf("TestPublishOwnership(%s): the status records %d attempts, want 1", test.name, n)
			}
			continue
		}
		// The call created no identity, so the cluster publisher's Lookup takes its NotFound branch and publishes.
		_, err = c.owLookup(c.p, args)
		if msg := rcCheckErr(err, true, errors.TypeNotFound, rcAnyPermanence); msg != "" {
			t.Errorf("TestPublishOwnership(%s): a Lookup of the key after a call that failed before its attempt: %s", test.name, msg)
		}
	}
}

// owNth matches the nth request of op for a name with suffix, counting from when it is armed, after any request
// after selects. A nil after counts every request.
func (c *ccCase) owNth(op fakeOp, suffix string, n int, after func(fakeRequest) bool) func(fakeRequest) bool {
	seen, started := 0, after == nil
	return func(r fakeRequest) bool {
		if !started {
			started = after(r)
			return false
		}
		if r.Op == op && strings.HasPrefix(r.Name, c.e.fb.base) && strings.HasSuffix(r.Name, suffix) {
			seen++
			return seen == n
		}
		return false
	}
}

func TestPublishOwnershipFaults(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// fault is armed before the first call.
		fault func(c *ccCase) fakeFault
		// deadline, when set, is how long after now the first call's deadline is, instead of the case's.
		deadline time.Duration
		// stall, when set, advances the clock by it while the fault's stalled request waits to be sent.
		stall   time.Duration
		wantErr bool
		// wantType, when set, is the first call's error type. errors.ToStatus sends TemporaryUnavailable as
		// codes.Unavailable, which a caller retries, but DeadlineExceeded as codes.DeadlineExceeded, which reports
		// that the caller's own deadline passed.
		wantType errors.Type
		// pending requires a second call before the advance to find the attempt still pending.
		pending bool
		// advance moves the clock after the first call, past every lease it may have kept.
		advance time.Duration
		// want is the outcome a second call, from another process, finds; a first call without an error returns it too.
		want model.TransactionResultType
		// cas is how many pointer writes both calls send.
		cas int
	}{
		{
			name:  "Success: a lost reply of the applied pointer write commits",
			fault: func(c *ccCase) fakeFault { return fakeFault{Match: c.e.fb.on(fakePut, currentRel), Reply: fakeLost} },
			want:  model.TransactionResultTypeCommitted, cas: 1,
		},
		{
			name: "Success: an applied pointer write answered 412 commits",
			fault: func(c *ccCase) fakeFault {
				return fakeFault{Match: c.e.fb.on(fakePut, currentRel), Reply: fakeRejected}
			},
			want: model.TransactionResultTypeCommitted, cas: 1,
		},
		{
			name:    "Error: a dropped pointer write stays pending while its reservation lives, then is Uncommitted and never sent again",
			fault:   func(c *ccCase) fakeFault { return fakeFault{Match: c.e.fb.on(fakePut, currentRel), Reply: fakeDropped} },
			wantErr: true, pending: true, advance: 2 * time.Minute,
			want: model.TransactionResultTypeUncommitted, cas: 1,
		},
		{
			name: "Error: an unsent release after the commit returns no receipt, and a later call finds the commit",
			fault: func(c *ccCase) fakeFault {
				// The release's registry write is the second after the pointer write; Commit's is the first.
				return fakeFault{Match: c.owNth(fakePut, "/"+chLifetimes, 2, c.e.fb.on(fakePut, currentRel)), Unsent: fakeNoConnection}
			},
			wantErr: true, want: model.TransactionResultTypeCommitted, cas: 1,
		},
		{
			name: "Error: a release the cleanup budget ends after the commit is retryable while the caller lives, and a later call finds the commit",
			fault: func(c *ccCase) fakeFault {
				// The release's registry write stays parked before its send until the detached cleanup's own budget,
				// and not the caller's live context, ends it. The budget is the real cleanupTimeout, which the test
				// clock does not shorten.
				return fakeFault{Match: c.owNth(fakePut, "/"+chLifetimes, 2, c.e.fb.on(fakePut, currentRel)), Stall: true}
			},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, want: model.TransactionResultTypeCommitted, cas: 1,
		},
		{
			name: "Success: a lost reply of the attempt's allocation is resolved as the one attempt",
			fault: func(c *ccCase) fakeFault {
				// The identity's initial status is the first status write and the allocation the second.
				return fakeFault{Match: c.owNth(fakePut, "/status.pb", 2, nil), Reply: fakeLost}
			},
			want: model.TransactionResultTypeCommitted, cas: 1,
		},
		{
			name: "Error: a dropped allocation leaves the one attempt to a later call",
			fault: func(c *ccCase) fakeFault {
				return fakeFault{Match: c.owNth(fakePut, "/status.pb", 2, nil), Reply: fakeDropped}
			},
			wantErr: true, advance: 2 * time.Minute,
			want: model.TransactionResultTypeCommitted, cas: 1,
		},
		{
			name: "Success: a lost reply of the identity's create is resumed",
			fault: func(c *ccCase) fakeFault {
				return fakeFault{Match: c.owNth(fakePut, "/identity.pb", 1, nil), Reply: fakeLost}
			},
			want: model.TransactionResultTypeCommitted, cas: 1,
		},
		{
			name: "Success: an admitted deadline that passes between Identify and Reserve has its one admission failed",
			fault: func(c *ccCase) fakeFault {
				// Reserve's read of the identity is the second; the call's first finds none.
				return fakeFault{Match: c.owNth(fakeGet, "/identity.pb", 2, nil), Stall: true}
			},
			deadline: 2 * time.Minute, stall: 3 * time.Minute,
			want: model.TransactionResultTypeUncommitted,
		},
		{
			name: "Error: an admitted deadline Reserve finds within the server time uncertainty is not retired until it certainly passed",
			fault: func(c *ccCase) fakeFault {
				return fakeFault{Match: c.owNth(fakeGet, "/identity.pb", 2, nil), Stall: true}
			},
			deadline: 2 * time.Minute, stall: 2 * time.Minute, wantErr: true, advance: time.Minute,
			want: model.TransactionResultTypeUncommitted,
		},
	}

	for _, test := range tests {
		c := newCCCase(t, ccTables)
		args := c.owArgs(ccOrders)
		if test.deadline != 0 {
			args.Deadline = c.e.fb.clock.Now().Add(test.deadline)
		}
		cand := c.owCand(args)
		before := c.base
		held := c.e.fb.arm(test.fault(c))
		mark := len(c.e.fb.events())
		var got model.Receipt
		call := chGo(t.Context(), func() error {
			var err error
			got, err = c.p.s.PublishOwnership(t.Context(), args)
			return err
		})
		if test.stall != 0 {
			held.Stalled()
			c.e.fb.clock.Advance(test.stall)
			held.Send()
		}
		err := call.wait(t)
		t.Logf("TestPublishOwnershipFaults(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, rcAnyPermanence); msg != "" {
			t.Errorf("TestPublishOwnershipFaults(%s): first call: %s", test.name, msg)
			continue
		}
		if test.wantErr && (got.Transaction != "" || got.Attempt != 0) {
			t.Errorf("TestPublishOwnershipFaults(%s): returned receipt %+v with its error", test.name, got)
			continue
		}
		if !test.wantErr {
			if msg := owOutcome(got, err, test.want); msg != "" {
				t.Errorf("TestPublishOwnershipFaults(%s): first call: %s", test.name, msg)
				continue
			}
		}
		other := c.e.open()
		if test.pending {
			args.Credential = c.e.access.credential(c.principal)
			if msg := owPending(other.s.PublishOwnership(t.Context(), args)); msg != "" {
				t.Errorf("TestPublishOwnershipFaults(%s): call during the reservation: %s", test.name, msg)
			}
		}
		c.e.fb.clock.Advance(test.advance)
		args.Credential = c.e.access.credential(c.principal)
		again, err := other.s.PublishOwnership(t.Context(), args)
		if msg := owOutcome(again, err, test.want); msg != "" {
			t.Errorf("TestPublishOwnershipFaults(%s): second call: %s", test.name, msg)
			continue
		}
		if n := len(rcpSent(c.e, mark, fakePut, currentRel)); n != test.cas {
			t.Errorf("TestPublishOwnershipFaults(%s): sent %d pointer writes, want %d", test.name, n, test.cas)
		}
		if n := len(c.owAttempts(again.Transaction)); n != 1 {
			t.Errorf("TestPublishOwnershipFaults(%s): the status records %d attempts, want 1", test.name, n)
		}
		if test.want == model.TransactionResultTypeCommitted {
			if msg := c.owCommitted(c.p, again); msg != "" {
				t.Errorf("TestPublishOwnershipFaults(%s): %s", test.name, msg)
			} else if msg := c.matches(cand); msg != "" {
				t.Errorf("TestPublishOwnershipFaults(%s): %s", test.name, msg)
			}
			continue
		}
		if v, err := c.p.s.Current(t.Context()); err != nil || v.Pointer.SnapshotID != before.Pointer.SnapshotID {
			t.Errorf("TestPublishOwnershipFaults(%s): an uncommitted reassignment moved the current catalog (%v)", test.name, err)
		}
	}
}

func TestPublishOwnershipConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// hold is the suffix of the first call's write held in flight.
		hold string
		// stall parks the write before its send instead. The duplicate, with an earlier deadline, then creates the
		// identity and publishes; the first call's create then finds that identity, of another request.
		stall bool
		// cancel cancels the first call while its write is held, instead of answering the write.
		cancel bool
		// dup is the duplicate's outcome; when NotSet, the duplicate must find the attempt Pending.
		dup model.TransactionResultType
		// want is the outcome a later call from another process finds; a first call without an error returns it too.
		want model.TransactionResultType
	}{
		{
			name: "Success: a duplicate during the attempt's evidence finds it pending and never fences it",
			hold: "/attempts/1/validation.pb", want: model.TransactionResultTypeCommitted,
		},
		{
			name: "Success: a duplicate during the pointer write finds it pending and never fences it",
			hold: "/" + currentRel, want: model.TransactionResultTypeCommitted,
		},
		{
			name: "Error: a caller canceled during its attempt resolves it Uncommitted and releases the lane",
			hold: "/attempts/1/validation.pb", cancel: true, want: model.TransactionResultTypeUncommitted,
		},
		{
			name: "Error: a first call that loses the identity's create to another deadline fails, and a later call finds the winner",
			hold: "/identity.pb", stall: true, dup: model.TransactionResultTypeCommitted, want: model.TransactionResultTypeCommitted,
		},
	}

	for _, test := range tests {
		c := newCCCase(t, ccTables)
		args := c.owArgs(ccOrders)
		held := c.e.fb.arm(fakeFault{Match: c.owNth(fakePut, test.hold, 1, nil), Hold: !test.stall, Stall: test.stall})
		ctx, cancel := context.WithCancel(t.Context())
		var got model.Receipt
		call := chGo(ctx, func() error {
			var err error
			got, err = c.p.s.PublishOwnership(ctx, args)
			return err
		})
		if test.stall {
			held.Stalled()
		} else {
			held.InFlight()
		}

		other := c.e.open()
		dup := args
		dup.Credential = c.e.access.credential(c.principal)
		dup.Deadline = args.Deadline.Add(-time.Minute)
		// The identity's creator's deadline; a call that finds the identity keeps it.
		requested := args.Deadline
		if test.stall {
			requested = dup.Deadline
		}
		first, err := other.s.PublishOwnership(t.Context(), dup)
		msg := owPending(first, err)
		if test.dup != model.TransactionResultTypeNotSet {
			msg = owOutcome(first, err, test.dup)
		}
		if msg != "" {
			t.Errorf("TestPublishOwnershipConcurrent(%s): duplicate: %s", test.name, msg)
		}
		// A generic Reserve, with the deadline the identity requests so that Identify admits it, fails on the
		// publication lane the attempt holds, or on its allocated attempt; the outcome checks below show that it never
		// fenced the attempt.
		reserve := args
		reserve.Deadline = requested
		if err := c.owReserve(other, reserve); err == nil {
			t.Errorf("TestPublishOwnershipConcurrent(%s): a generic Reserve during the attempt succeeded", test.name)
		}
		switch {
		case test.cancel:
			cancel()
			if err := call.wait(t); err == nil {
				t.Errorf("TestPublishOwnershipConcurrent(%s): the canceled call returned no error", test.name)
			}
			held.Respond(fakeDropped)
		case test.stall:
			held.Send()
			err := call.wait(t)
			t.Logf("TestPublishOwnershipConcurrent(%s): first call: err = %v", test.name, err)
			if err == nil || got.Transaction != "" || got.Attempt != 0 {
				t.Errorf("TestPublishOwnershipConcurrent(%s): first call = (%+v, %v), want an error and no receipt", test.name, got, err)
			}
		default:
			held.Apply()
			held.Respond(fakeAnswered)
			err := call.wait(t)
			if msg := owOutcome(got, err, test.want); msg != "" {
				t.Errorf("TestPublishOwnershipConcurrent(%s): first call: %s", test.name, msg)
			}
		}
		cancel()
		// The first call's own arguments, repeated, find the identity's one attempt whichever call created it.
		args.Credential = c.e.access.credential(c.principal)
		mark := len(c.e.fb.events())
		again, err := other.s.PublishOwnership(t.Context(), args)
		if msg := owOutcome(again, err, test.want); msg != "" {
			t.Errorf("TestPublishOwnershipConcurrent(%s): later call: %s", test.name, msg)
			continue
		}
		if n := len(rcpSent(c.e, mark, fakePut, currentRel)); n != 0 {
			t.Errorf("TestPublishOwnershipConcurrent(%s): the later call sent %d pointer writes", test.name, n)
		}
		if n := len(c.owAttempts(again.Transaction)); n != 1 {
			t.Errorf("TestPublishOwnershipConcurrent(%s): the status records %d attempts, want 1", test.name, n)
		}
		identity := &storage.IdentityRecord{}
		ocDecode(t, c.e, "transactions/"+string(again.Transaction)+"/identity.pb", identity)
		if d := identity.GetRequestedDeadline().AsTime(); !d.Equal(requested) {
			t.Errorf("TestPublishOwnershipConcurrent(%s): the identity requests %v, want its creator's %v", test.name, d, requested)
		}
		if test.want != model.TransactionResultTypeCommitted {
			// The released lane admits the next publication at once.
			c.owGrantOps()
		}
	}
}

// TestPublishOwnershipClose begins closing the process while a PublishOwnership it admitted is running. Close refuses
// every fresh operation at once, but the admitted call still reserves, prepares, commits and looks up its one attempt
// as one operation, so it returns the committed receipt that its durable status and the current catalog record.
func TestPublishOwnershipClose(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// op and hold are the operation and name suffix of the call's first request held in flight while the process
		// closes.
		op   fakeOp
		hold string
		// close begins closing the process while the request is held; otherwise it stays open.
		close bool
	}{
		{name: "Success: an open process answers a fresh call during the attempt", op: fakePut, hold: "/attempts/1/validation.pb"},
		{
			name: "Success: a close during the stored identity's read still identifies and commits", op: fakeGet, hold: "/identity.pb",
			close: true,
		},
		{name: "Success: a close during the identity's create still reserves and commits", op: fakePut, hold: "/identity.pb", close: true},
		{
			name: "Success: a close during the attempt's evidence still prepares and commits", op: fakePut, hold: "/attempts/1/validation.pb",
			close: true,
		},
		{name: "Success: a close during the pointer write still looks the commit up", op: fakePut, hold: "/" + currentRel, close: true},
	}

	for _, test := range tests {
		c := newCCCase(t, ccTables)
		args := c.owArgs(ccOrders)
		cand := c.owCand(args)
		held := c.e.fb.arm(fakeFault{Match: c.owNth(test.op, test.hold, 1, nil), Hold: true})
		mark := len(c.e.fb.events())
		var got model.Receipt
		call := chGo(t.Context(), func() error {
			var err error
			got, err = c.p.s.PublishOwnership(t.Context(), args)
			return err
		})
		held.InFlight()
		if test.close {
			// The call is running, so a Close whose context is already canceled returns at once, having refused every
			// later operation.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := c.p.s.Close(ctx); err == nil {
				t.Errorf("TestPublishOwnershipClose(%s): a canceled Close returned no error while the call ran", test.name)
			}
		}
		// The cluster publisher publishes on a Lookup's NotFound, which an identity not yet created would answer, and
		// returns any other Lookup error, as it does every PublishOwnership error. A closed process therefore refuses
		// a fresh Lookup with retryable TemporaryUnavailable, not NotFound, and need only fail a fresh PublishOwnership.
		fresh := args
		fresh.Credential = c.e.access.credential(c.principal)
		lookup, lerr := c.owLookup(c.p, args)
		again, perr := c.p.s.PublishOwnership(t.Context(), fresh)
		for _, f := range []struct {
			name string
			r    model.Receipt
			err  error
			// wantType and perm are the refusal's classification, unconstrained where the publisher only returns the error.
			wantType errors.Type
			perm     rcPermanence
		}{
			{"Lookup", lookup, lerr, errors.TypeTemporaryUnavailable, rcRetryable},
			{"PublishOwnership", again, perr, errors.TypeUnknown, rcAnyPermanence},
		} {
			msg := owPending(f.r, f.err)
			if test.close {
				msg = rcCheckErr(f.err, true, f.wantType, f.perm)
			}
			if msg != "" {
				t.Errorf("TestPublishOwnershipClose(%s): a fresh %s: %s", test.name, f.name, msg)
			}
		}
		held.Apply()
		held.Respond(fakeAnswered)
		err := call.wait(t)
		other := c.e.open()
		if msg := c.owCommitted(other, got); err != nil || msg != "" {
			t.Errorf("TestPublishOwnershipClose(%s): the running call = (%v): %s", test.name, err, msg)
			continue
		}
		if test.close {
			// The call's end let Close finish: a live Close now closes the control client.
			if err := c.p.s.Close(t.Context()); err != nil {
				t.Errorf("TestPublishOwnershipClose(%s): Close after the call: %v", test.name, err)
			}
		}
		r, err := c.owLookup(other, args)
		if msg := owOutcome(r, err, model.TransactionResultTypeCommitted); msg != "" || r.Transaction != got.Transaction {
			t.Errorf("TestPublishOwnershipClose(%s): a later Lookup of transaction %s: %s", test.name, r.Transaction, msg)
			continue
		}
		if msg := c.matches(cand); msg != "" {
			t.Errorf("TestPublishOwnershipClose(%s): %s", test.name, msg)
		}
		if n := len(rcpSent(c.e, mark, fakePut, currentRel)); n != 1 {
			t.Errorf("TestPublishOwnershipClose(%s): sent %d pointer writes, want 1", test.name, n)
		}
		if n := len(c.owAttempts(got.Transaction)); n != 1 {
			t.Errorf("TestPublishOwnershipClose(%s): the status records %d attempts, want 1", test.name, n)
		}
	}
}

func TestPublishOwnershipIdentity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// requested is how long after now the identity left without an attempt requests.
		requested time.Duration
		// advance moves the clock before the call.
		advance time.Duration
		// missing removes the identity's status before the call.
		missing bool
		// published commits the transaction, requested until requested, instead of leaving it without an attempt; the
		// new-growth share of the scope's pending control operations is then full, so the call can add no new growth.
		published bool
		// deadline is how long after now the call's own deadline is.
		deadline time.Duration
		want     model.TransactionResultType
	}{
		{
			name:      "Success: an identity without an attempt is resumed with its stored deadline, not the call's",
			requested: 5 * time.Minute, deadline: 8 * time.Minute, want: model.TransactionResultTypeCommitted,
		},
		{
			name:      "Success: an identity whose deadline passed without an attempt has its one admission failed",
			requested: 2 * time.Minute, advance: 3 * time.Minute, deadline: 9 * time.Minute, want: model.TransactionResultTypeUncommitted,
		},
		{
			name:      "Success: an identity whose deadline passed without an attempt or status has its one admission failed",
			requested: 2 * time.Minute, advance: 3 * time.Minute, missing: true, deadline: 9 * time.Minute,
			want: model.TransactionResultTypeUncommitted,
		},
		{
			name:      "Success: a committed transaction repeated after its deadline passed returns its receipt without new growth",
			requested: 2 * time.Minute, advance: 3 * time.Minute, published: true, deadline: 9 * time.Minute,
			want: model.TransactionResultTypeCommitted,
		},
	}

	for _, test := range tests {
		c := newCCCase(t, ccTables)
		args := c.owArgs(ccOrders)
		before := c.base
		requested := c.e.fb.clock.Now().Add(test.requested).UTC().Truncate(time.Second)
		var id catalog.Identity
		var first model.Receipt
		if test.published {
			args.Deadline = requested
			var err error
			first, err = c.p.s.PublishOwnership(t.Context(), args)
			if msg := owOutcome(first, err, test.want); msg != "" {
				t.Errorf("TestPublishOwnershipIdentity(%s): the first call: %s", test.name, msg)
				continue
			}
			id.Transaction = first.Transaction
		} else {
			id = c.owIdentify(c.p, args, requested)
		}
		status := "transactions/" + string(id.Transaction) + "/status.pb"
		if test.missing {
			c.e.fb.remove(status)
		}
		other := c.e.open()
		if test.published {
			if msg := chCatalogExhaust(t, c.e, chCatalogClient(t, c.e.control), false, true, 0); msg != "" {
				t.Fatalf("TestPublishOwnershipIdentity(%s): exhausting the scope: %s", test.name, msg)
			}
		}
		c.e.fb.clock.Advance(test.advance)
		args.Deadline = c.e.fb.clock.Now().Add(test.deadline)
		args.Credential = c.e.access.credential(c.principal)
		mark := len(c.e.fb.events())
		got, err := other.s.PublishOwnership(t.Context(), args)
		if msg := owOutcome(got, err, test.want); msg != "" {
			t.Errorf("TestPublishOwnershipIdentity(%s): PublishOwnership: %s", test.name, msg)
			continue
		}
		if got.Transaction != id.Transaction {
			t.Errorf("TestPublishOwnershipIdentity(%s): PublishOwnership's transaction is %s, want %s", test.name, got.Transaction, id.Transaction)
			continue
		}
		identity := &storage.IdentityRecord{}
		ocDecode(t, c.e, "transactions/"+string(id.Transaction)+"/identity.pb", identity)
		if d := identity.GetRequestedDeadline().AsTime(); !d.Equal(requested) {
			t.Errorf("TestPublishOwnershipIdentity(%s): the identity requests %v, want its original %v", test.name, d, requested)
		}
		attempts := c.owAttempts(id.Transaction)
		if len(attempts) != 1 {
			t.Errorf("TestPublishOwnershipIdentity(%s): the status records %d attempts, want 1", test.name, len(attempts))
			continue
		}
		if test.published {
			// The current catalog is still the first call's commit, which the repeat's receipt must be; the status
			// the commit left is only read.
			if n := len(rcpSent(c.e, mark, fakePut, currentRel)) + len(rcpSent(c.e, mark, fakePut, status)); n != 0 {
				t.Errorf("TestPublishOwnershipIdentity(%s): the repeat sent %d pointer or status writes", test.name, n)
			}
			o, f := got.State.PublicationComplete().Outcome, first.State.PublicationComplete().Outcome
			if o.Committed() != f.Committed() {
				t.Errorf("TestPublishOwnershipIdentity(%s): the repeat's committed outcome is not the first call's", test.name)
			}
		}
		if test.want == model.TransactionResultTypeCommitted {
			if msg := c.owCommitted(c.p, got); msg != "" {
				t.Errorf("TestPublishOwnershipIdentity(%s): %s", test.name, msg)
			}
			continue
		}
		if o := attempts[0].GetOutcome(); o != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
			t.Errorf("TestPublishOwnershipIdentity(%s): the attempt's outcome is %v, want ADMISSION_FAILED", test.name, o)
		}
		if v, err := c.p.s.Current(t.Context()); err != nil || v.Pointer.SnapshotID != before.Pointer.SnapshotID {
			t.Errorf("TestPublishOwnershipIdentity(%s): a retired reassignment moved the current catalog (%v)", test.name, err)
		}
		args.Credential = c.e.access.credential(c.principal)
		again, err := c.p.s.PublishOwnership(t.Context(), args)
		if msg := owOutcome(again, err, test.want); msg != "" {
			t.Errorf("TestPublishOwnershipIdentity(%s): repeated call: %s", test.name, msg)
		}
	}
}

// TestPinExact checks exact writer expectations, separately from ordinary Pin's current-base behavior.
func TestPinExact(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// stale publishes another catalog after the exact base is read.
		stale bool
		// edit changes the exact base.
		edit    func(v *catalog.View)
		kind    catalog.PinKind
		wantErr bool
		invalid bool
	}{
		{name: "Success: pins a writer on its exact current base", kind: catalog.PinWriter},
		{
			name: "Error: refuses a base that is no longer current, where Pin admits the writer", stale: true, kind: catalog.PinWriter,
			wantErr: true,
		},
		{
			name: "Error: refuses a base whose record reference is another's, where Pin admits the writer", kind: catalog.PinWriter,
			edit:    func(v *catalog.View) { v.Pointer.Snapshot.Digest[0] ^= 1 },
			wantErr: true,
		},
		{name: "Error: nil snapshot", kind: catalog.PinWriter, wantErr: true, invalid: true, edit: func(v *catalog.View) { v.Pointer.SnapshotID = model.SnapshotID{} }},
		{name: "Error: inconsistent snapshot", kind: catalog.PinWriter, wantErr: true, invalid: true, edit: func(v *catalog.View) { v.Pointer.SnapshotID[0] ^= 1 }},
		{name: "Error: missing location", kind: catalog.PinWriter, wantErr: true, invalid: true, edit: func(v *catalog.View) { v.Pointer.Snapshot.Location = "" }},
		{name: "Error: different location", kind: catalog.PinWriter, wantErr: true, edit: func(v *catalog.View) { v.Pointer.Snapshot.Location += ".other" }},
		{name: "Error: missing generation", kind: catalog.PinWriter, wantErr: true, invalid: true, edit: func(v *catalog.View) { v.Snapshot = v.Snapshot.SetGeneration(model.GenerationID{}) }},
		{name: "Error: different generation", kind: catalog.PinWriter, wantErr: true, edit: func(v *catalog.View) {
			g := v.Snapshot.GetGeneration()
			g[0] ^= 1
			v.Snapshot = v.Snapshot.SetGeneration(g)
		}},
		{name: "Error: refuses an otherwise valid cursor, which Pin admits", kind: catalog.PinCursor, wantErr: true, invalid: true},
	}

	for _, test := range tests {
		c := newCCCase(t, ccTables)
		base := c.base
		if test.stale {
			c.owGrantOps()
		}
		if test.edit != nil {
			test.edit(&base)
		}
		k := c.cand().edit(t, ccOrders, func(t *model.Table) { t.Owner = owNext(t.Owner) })
		x := &pcTx{t: t, e: c.e, p: c.p, principal: c.principal, cmd: c.reassign(c.id(ccOrders)), plan: c.plan(nil, k.state())}
		c.e.access.policy.allow(c.principal, "read", "administer", x.cmd.Kind())
		now := c.e.fb.clock.Now()
		x.identify(now)
		cred := c.e.access.credential(c.principal)
		ticket, err := c.p.s.Reserve(t.Context(), catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("TestPinExact(%s): Reserve: %v", test.name, err)
		}
		args := catalog.PinArgs{Kind: test.kind, Deadline: now.Add(3 * time.Minute), Credential: cred}
		if test.kind == catalog.PinWriter {
			args.Identity, args.Command, args.Plan, args.Reservation = &x.id, x.cmd, &x.plan, &ticket
		} else {
			// An otherwise valid cursor of the current snapshot, which Pin admits, so only pinExact's writer-only guard
			// refuses it.
			args.Principal = c.principal
		}
		pinned, err := c.p.s.PinWriterAt(t.Context(), args, base)
		wantType := errors.TypePreconditionFailed
		if test.invalid {
			wantType = errors.TypeInvalidArgument
		}
		if msg := rcCheckErr(err, test.wantErr, wantType, rcPermanent); msg != "" {
			t.Errorf("TestPinExact(%s): %s", test.name, msg)
		}
		intent := "transactions/" + string(x.id.Transaction) + "/attempts/1/intent.pb"
		_, wrote := c.e.fb.object(intent)
		switch {
		case err == nil && (pinned.View.Pointer.SnapshotID != base.Pointer.SnapshotID || !wrote):
			t.Errorf("TestPinExact(%s): pinned snapshot %s (intent written: %v), want the exact base %s", test.name, pinned.View.Pointer.SnapshotID, wrote, base.Pointer.SnapshotID)
		case err != nil && wrote:
			t.Errorf("TestPinExact(%s): a refused exact pin wrote its intent", test.name)
		case err != nil && test.kind == catalog.PinWriter:
			// Pin is unchanged: it admits the same writer on whatever catalog is current.
			if pinned, err = c.p.s.Pin(t.Context(), args); err != nil || pinned.View.Pointer.SnapshotID != c.base.Pointer.SnapshotID {
				t.Errorf("TestPinExact(%s): Pin after the refusal = (%s, %v), want the current snapshot %s", test.name, pinned.View.Pointer.SnapshotID, err, c.base.Pointer.SnapshotID)
			}
		case err != nil:
			pinned, err = c.p.s.Pin(t.Context(), args)
			if err != nil || pinned.View.Pointer.SnapshotID != base.Pointer.SnapshotID {
				t.Errorf("TestPinExact(%s): Pin of the refused cursor = (%s, %v), want the current snapshot %s", test.name, pinned.View.Pointer.SnapshotID, err, base.Pointer.SnapshotID)
				break
			}
			if err := c.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: pinned.Registration}); err != nil {
				t.Errorf("TestPinExact(%s): Release of the cursor: %v", test.name, err)
			}
		}
		if err := c.p.s.ReleaseReservation(t.Context(), ticket); err != nil {
			t.Errorf("TestPinExact(%s): ReleaseReservation: %v", test.name, err)
		}
	}
}
