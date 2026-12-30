package cluster

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/isset"
	"google.golang.org/protobuf/proto"
)

// psStep is one publisher step of a schedule, after arrange changes the run's world.
type psStep struct {
	arrange func(*psRun)
	want    stepResult
	wantErr bool
	// writes are the current pointer's writes since the run's basis after the step.
	writes int
	// pending is set when the machine must still hold the run's proposal pending after the step.
	pending bool
}

// TestPublicationStore is the publisher/catalog integration gate. Each schedule composes the private publisher, the
// real raftClient and stateMachine through lockedHost, and the real catalog.Store over the strict fixture of
// publication_store_fixture_test.go; the publisher moves both tables of a recovered generation from its draining
// node-a to node-b at the next epoch. The schedules lose an applied Raft reply, lose the catalog's reply after its
// publication, repeat calls, gather concurrent publishers at the Store's PublishOwnership, recover the catalog past the
// generation, and close the Store around its publication. The gate then reads the durable outcome back: the
// publication's one attempt from the Store and the raw transaction records, the published snapshot and current
// pointer, and the machine the adapter holds. No Blob write loses its acknowledgement: the lost catalog reply is at
// the Store's API, after its publication.
func TestPublicationStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		lose  func(*raft.Command) bool
		fault psFault
		// concurrent publishers step together before steps, gathered by psRace at the Store's PublishOwnership.
		concurrent int
		steps      []psStep
		// counts are the publisher's Lookup, PublishOwnership and At calls, unchecked in a concurrent schedule.
		counts [3]int
		// recovered is a schedule whose catalog was recovered past the generation, leaving the proposal pending.
		recovered bool
	}{
		{
			name:   "Success: a reassignment is published once and activated",
			steps:  []psStep{{want: stepActivated, writes: 1}},
			counts: [3]int{1, 1, 2},
		},
		{
			name: "Success: the lost reply of an applied proposal leaves it pending unpublished, and the next step publishes and activates it",
			lose: psProposes,
			steps: []psStep{
				{want: stepUnknown, wantErr: true, pending: true},
				{want: stepActivated, writes: 1},
			},
			counts: [3]int{1, 1, 2},
		},
		{
			name: "Success: the lost reply of an applied activation is followed by no change",
			lose: psActivates,
			steps: []psStep{
				{want: stepUnknown, wantErr: true, writes: 1},
				{want: stepUnchanged, writes: 1},
			},
			counts: [3]int{1, 1, 3},
		},
		{
			name:  "Success: the catalog's lost reply after its publication is resolved by Lookup and activated",
			fault: psLoseReply,
			steps: []psStep{
				{want: stepUnknown, wantErr: true, writes: 1, pending: true},
				{want: stepActivated, writes: 1},
			},
			counts: [3]int{2, 1, 2},
		},
		{
			name:  "Success: only the control principal can reconcile after the catalog reply is lost",
			fault: psLoseReply,
			steps: []psStep{
				{want: stepUnknown, wantErr: true, writes: 1, pending: true},
				{arrange: func(r *psRun) { r.cred = r.e.access.mint(r.e.operator) }, want: stepUnknown, wantErr: true, writes: 1, pending: true},
				{arrange: func(r *psRun) { r.cred = r.e.access.mint(controller) }, want: stepActivated, writes: 1},
			},
			counts: [3]int{3, 1, 2},
		},
		{
			name: "Success: a repeated publication returns its committed attempt and a repeated step changes nothing",
			steps: []psStep{
				{want: stepActivated, writes: 1},
				{arrange: (*psRun).replay, want: stepUnchanged, writes: 1},
			},
			counts: [3]int{1, 1, 3},
		},
		{
			name:       "Success: concurrent publishers gathered at one publication make one attempt and activate it, and a later step changes nothing",
			concurrent: 4,
			steps:      []psStep{{want: stepUnchanged, writes: 1}},
		},
		{
			name:  "Error: a publication whose catalog was recovered past the generation is refused before Lookup",
			fault: psLoseReply,
			steps: []psStep{
				{want: stepUnknown, wantErr: true, writes: 1, pending: true},
				{arrange: (*psRun).recoverAfter, want: stepUnknown, wantErr: true, writes: 2, pending: true},
			},
			counts:    [3]int{1, 1, 1},
			recovered: true,
		},
		{
			name:  "Success: a Store closed before the publication is reopened, and the next step publishes and activates",
			fault: psCloseBefore,
			steps: []psStep{
				{want: stepUnknown, wantErr: true, pending: true},
				{arrange: (*psRun).reopen, want: stepActivated, writes: 1},
			},
			counts: [3]int{2, 2, 2},
		},
		{
			name:  "Success: a Store closed after its publication is reopened, and the next step finds and activates it",
			fault: psCloseAfter,
			steps: []psStep{
				{want: stepUnknown, wantErr: true, writes: 1, pending: true},
				{arrange: (*psRun).reopen, want: stepActivated, writes: 1},
			},
			counts: [3]int{2, 1, 2},
		},
	}

	for _, test := range tests {
		r := newPSRun(t)
		r.host.loseNext(test.lose)
		r.catalog.arm(test.fault)

		if test.concurrent > 0 && !psRace(t, test.name, r, test.concurrent) {
			continue
		}
		failed := false
		for i, s := range test.steps {
			if s.arrange != nil {
				s.arrange(r)
			}
			got, err := r.step(r.publisher())
			switch {
			case err == nil && s.wantErr:
				t.Errorf("TestPublicationStore(%s): step %d: got err == nil, want err != nil", test.name, i)
			case err != nil && !s.wantErr:
				t.Errorf("TestPublicationStore(%s): step %d: got err == %v, want err == nil", test.name, i, err)
			case got != s.want:
				t.Errorf("TestPublicationStore(%s): step %d: got result %d, want %d", test.name, i, got, s.want)
			case r.e.backend.puts("catalog/current.pb")-r.puts != s.writes:
				t.Errorf("TestPublicationStore(%s): step %d: the current pointer was written %d times, want %d", test.name, i,
					r.e.backend.puts("catalog/current.pb")-r.puts, s.writes)
			case s.pending && r.host.state() != r.pending():
				t.Errorf("TestPublicationStore(%s): step %d: got machine %s, want the proposal pending", test.name, i, r.host.state())
			default:
				continue
			}
			failed = true
			break
		}
		if failed {
			continue
		}

		if got := r.catalog.counts(); test.concurrent == 0 && got != test.counts {
			t.Errorf("TestPublicationStore(%s): got %v Lookup, PublishOwnership and At calls, want %v", test.name, got, test.counts)
		}
		if got := r.catalog.faulted(); got != test.fault {
			t.Errorf("TestPublicationStore(%s): the catalog fault reached %d, want %d", test.name, got, test.fault)
		}
		if lost := r.host.losses(); (test.lose != nil) != (lost == 1) || lost > 1 {
			t.Errorf("TestPublicationStore(%s): lost %d applied Raft replies", test.name, lost)
		}
		psPublished(t, test.name, r, test.recovered)
		if refusals, broken := r.e.log.refusals(), r.e.log.broken(); len(refusals) != 0 || len(broken) != 0 {
			t.Errorf("TestPublicationStore(%s): the fixture refused %q and recorded violations %q", test.name, refusals, broken)
		}
	}
}

// psRace steps n publishers of r together, each with its own raft client, with their PublishOwnership calls gathered
// at a psGate. The gate forwards none to the Store until all n arrived, so no publication can be made before then:
// each publisher reads the same basis, proposes the same proposal or finds it pending, finds no attempt by Lookup
// and asks the Store to publish, and all n must arrive with that one proposal's key. All are then forwarded to the
// Store, which makes its one attempt: at least one is answered with the committed attempt and activates it, the
// others activate it or find it pending, and the current pointer is written once, all before any later step. The
// witness is of that order at the Store's API, not of simultaneous execution inside the Store or of Blob sends. It
// reports whether the schedule held.
func psRace(t *testing.T, name string, r *psRun, n int) bool {
	t.Helper()
	gate := newPSGate(n)
	r.catalog.hold(gate)
	defer r.catalog.hold(nil)
	publishers := make([]*publisher, n)
	for i := range publishers {
		publishers[i] = r.publisher()
	}
	results := make([]stepResult, n)
	errs := make([]error, n)
	g := context.Pool(t.Context()).Group()
	for i, p := range publishers {
		g.Go(t.Context(), func(context.Context) error {
			results[i], errs[i] = r.step(p)
			return nil
		})
	}
	if err := g.Wait(t.Context()); err != nil {
		t.Fatalf("TestPublicationStore(%s): %v", name, err)
	}
	held, activated := true, 0
	for i, got := range results {
		switch {
		case errs[i] == nil && got == stepActivated:
			activated++
		case errs[i] == nil && got == stepPending:
		default:
			t.Errorf("TestPublicationStore(%s): publisher %d: got %d, %v, want an activation or the publication pending", name, i, got, errs[i])
			held = false
		}
	}
	keys, first, forwarded, committed := gate.witness()
	switch puts := r.e.backend.puts("catalog/current.pb") - r.puts; {
	case len(keys) != n || first != n || forwarded != n:
		t.Errorf("TestPublicationStore(%s): %d publishers asked to publish, %d before the first was forwarded to the Store, and %d were forwarded; want all %d before any",
			name, len(keys), first, forwarded, n)
	case slices.ContainsFunc(keys, func(k string) bool { return k != keys[0] }):
		t.Errorf("TestPublicationStore(%s): the publishers asked to publish keys %q, want one proposal's", name, keys)
	case committed == 0 || activated == 0:
		t.Errorf("TestPublicationStore(%s): the Store answered %d publishers with its committed attempt and %d activated it, want at least one",
			name, committed, activated)
	case puts != 1:
		t.Errorf("TestPublicationStore(%s): the publishers wrote the current pointer %d times, want once", name, puts)
	default:
		return held
	}
	return false
}

// psPublished checks the durable outcome of r's publication, the last the publisher asked of the catalog: a Lookup
// of its key answers the one committed attempt, whose snapshot read by ID is the basis's direct child and whose
// tables decode to the basis's with only each owner replaced by the planned one; the raw status holds that one
// terminal attempt; the current pointer was written once by it, or by it and then a recovery whose snapshot is its
// child; and the machine activated it, or with recovered still holds it pending.
func psPublished(t *testing.T, name string, r *psRun, recovered bool) {
	t.Helper()
	ctx := t.Context()
	r.catalog.mu.Lock()
	s, args := r.catalog.store, r.catalog.last
	r.catalog.mu.Unlock()

	receipt, err := s.Lookup(ctx, catalog.LookupArgs{Credential: r.cred, Principal: controller, Key: args.Key, OutcomeOnly: true})
	if err != nil || !psCommitted(receipt) || receipt.Principal != controller {
		t.Errorf("TestPublicationStore(%s): Lookup: got attempt %d of %v, state %v, %v, want the controller's committed attempt 1", name,
			receipt.Attempt, receipt.Principal, receipt.State.Type(), err)
		return
	}
	outcome := receipt.State.PublicationComplete().Outcome
	committed := outcome.Committed()
	own, err := s.At(ctx, committed.Snapshot)
	if err != nil {
		t.Errorf("TestPublicationStore(%s): At(%s): %v", name, committed.Snapshot, err)
		return
	}
	basis := r.basis.Snapshot
	switch {
	case own.GetID() != committed.Snapshot || own.GetSequence() != committed.Sequence:
		t.Errorf("TestPublicationStore(%s): At(%s) is snapshot %s at %d, want sequence %d", name, committed.Snapshot, own.GetID(),
			own.GetSequence(), committed.Sequence)
	case own.GetParentID() != basis.GetID() || own.GetSequence() != basis.GetSequence()+1:
		t.Errorf("TestPublicationStore(%s): snapshot %s is the child of %s at %d, want the basis %s's direct child", name, own.GetID(),
			own.GetParentID(), own.GetSequence(), basis.GetID())
	case own.GetGeneration() != r.generation || own.GetGenerationProof() != basis.GetGenerationProof():
		t.Errorf("TestPublicationStore(%s): snapshot %s is of generation %s, want the basis's %s and generation record", name, own.GetID(),
			own.GetGeneration(), r.generation)
	case own.GetTransaction() != receipt.Transaction || own.GetAttempt() != soleAttempt:
		t.Errorf("TestPublicationStore(%s): snapshot %s is attempt %d of %s, want attempt 1 of %s", name, own.GetID(), own.GetAttempt(),
			own.GetTransaction(), receipt.Transaction)
	}
	tables := map[model.TableName]model.ImTable{}
	for tname, tb := range basis.GetTables().All() {
		next, ok := r.next.Get(tb.GetID())
		if !ok || next == tb.GetOwner() {
			t.Fatalf("TestPublicationStore(%s): the run moves table %s to %v from %v", name, tname, next, tb.GetOwner())
		}
		tables[tname] = tb.SetOwner(next)
	}
	if !psSameRecord(t, own, own.SetTables(immutable.NewMap(tables))) {
		t.Errorf("TestPublicationStore(%s): snapshot %s's tables %v are not the basis's with only the owners replaced by %v", name, own.GetID(),
			own.GetTables(), r.next)
	}

	tx := "transactions/" + string(receipt.Transaction) + "/"
	identity := &storage.IdentityRecord{}
	r.e.decode(tx+"identity.pb", identity)
	if identity.GetIdempotencyKey() != args.Key || !proto.Equal(identity.GetPrincipal(), psPB(controller)) {
		t.Errorf("TestPublicationStore(%s): identity is %v's key %q, want the controller's %q", name, identity.GetPrincipal(),
			identity.GetIdempotencyKey(), args.Key)
	}
	status := &storage.StatusRecord{}
	r.e.decode(tx+"status.pb", status)
	attempts := status.GetAttempts()
	if len(attempts) != 1 || attempts[0].GetAttemptId() != uint64(soleAttempt) ||
		attempts[0].GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED || status.ActiveAttempt != nil {
		t.Errorf("TestPublicationStore(%s): status is %v, want one committed attempt and none active", name, status)
	}

	puts, pointer := r.e.backend.puts("catalog/current.pb")-r.puts, r.e.pointer()
	switch {
	case !recovered && puts != 1:
		t.Errorf("TestPublicationStore(%s): the current pointer was written %d times, want once", name, puts)
	case !recovered && (pointer.GetSnapshotId() != own.GetID().String() || pointer.GetTransactionId() != string(receipt.Transaction) ||
		pointer.GetAttemptId() != uint64(soleAttempt) || pointer.GetSequence() != own.GetSequence()):
		t.Errorf("TestPublicationStore(%s): the current pointer is %v, want snapshot %s", name, pointer, own.GetID())
	case recovered && puts != 2:
		t.Errorf("TestPublicationStore(%s): the current pointer was written %d times, want the publication and the recovery", name, puts)
	case recovered:
		v := r.e.current(s)
		if v.Snapshot.GetParentID() != own.GetID() || v.Snapshot.GetGeneration() == r.generation ||
			pointer.GetSnapshotId() != v.Snapshot.GetID().String() {
			t.Errorf("TestPublicationStore(%s): the current snapshot %s of generation %s is the child of %s, want a successor generation's child of %s",
				name, v.Snapshot.GetID(), v.Snapshot.GetGeneration(), v.Snapshot.GetParentID(), own.GetID())
		}
	}

	want := r.activated(own)
	if recovered {
		want = r.pending()
	}
	if got := r.host.state(); got != want {
		t.Errorf("TestPublicationStore(%s): got machine %s, want %s", name, got, want)
	}
}

// psSameRecord reports whether a and b encode to equal snapshot records, compared decoded rather than as bytes.
func psSameRecord(t *testing.T, a, b model.ImCatalogSnapshot) bool {
	t.Helper()
	record := func(s model.ImCatalogSnapshot) *storage.SnapshotRecord {
		data, _, err := catalog.EncodeSnapshot(t.Context(), s)
		if err != nil {
			t.Errorf("psSameRecord: EncodeSnapshot(%s): %v", s.GetID(), err)
			return nil
		}
		r := &storage.SnapshotRecord{}
		if err := proto.Unmarshal(data, r); err != nil {
			t.Errorf("psSameRecord: decoding snapshot %s: %v", s.GetID(), err)
			return nil
		}
		return r
	}
	ra, rb := record(a), record(b)
	return ra != nil && rb != nil && proto.Equal(ra, rb)
}

// TestPublicationStoreFixture shows the fixture's providers decide: the gate's bootstrap and create succeed, and each
// input outside its declared subset is refused where the Store asks the provider, with nothing published.
func TestPublicationStoreFixture(t *testing.T) {
	t.Parallel()

	stranger := psPrincipal()
	var none isset.Uint64
	genesis, created := none.Set(0), none.Set(1)
	tests := []struct {
		name     string
		run      func(*psEnv) error
		wantErr  bool
		refusals []string
		// seq is the stored current pointer's sequence afterward, unset if there is none.
		seq isset.Uint64
	}{
		{
			name: "Success: a genesis bootstrap and a create publish",
			run: func(e *psEnv) error {
				return psCreate(e, e.creator, e.access.mint(e.creator), true, false)
			},
			seq: created,
		},
		{
			name: "Error: a genesis signed by an untrusted key",
			run: func(e *psEnv) error {
				_, err := e.tryBootstrap(e.open(), newPSSigner(t))
				return err
			},
			wantErr: true, refusals: []string{"trust: untrusted algorithm or key"}, seq: none,
		},
		{
			name: "Error: a credential the access provider never issued",
			run: func(e *psEnv) error {
				return psCreate(e, e.creator, psForged(), true, false)
			},
			wantErr: true, refusals: []string{"access: authenticate"}, seq: genesis,
		},
		{
			name: "Error: a principal that may read but not execute",
			run: func(e *psEnv) error {
				e.access.grant(stranger, "read")
				return psCreate(e, stranger, e.access.mint(stranger), true, false)
			},
			wantErr: true, refusals: []string{"access: execute"}, seq: genesis,
		},
		{
			name: "Error: a Store of an incarnation the dispatcher never enrolled",
			run: func(e *psEnv) error {
				_, err := e.tryOpen(psIncarnation(), psCapacity)
				return err
			},
			wantErr: true, refusals: []string{"control: attach incarnation not enrolled"}, seq: none,
		},
		{
			name: "Error: a second Store of an attached incarnation",
			run: func(e *psEnv) error {
				incarnation := psIncarnation()
				e.dispatcher.enroll(incarnation)
				if _, err := e.tryOpen(incarnation, psCapacity); err != nil {
					return err
				}
				_, err := e.tryOpen(incarnation, psCapacity)
				return err
			},
			wantErr: true, refusals: []string{"control: attach incarnation reused"}, seq: none,
		},
		{
			name: "Error: a Store whose retained-control ceiling is not the scope's",
			run: func(e *psEnv) error {
				incarnation := psIncarnation()
				e.dispatcher.enroll(incarnation)
				_, err := e.tryOpen(incarnation, psCapacity-1)
				return err
			},
			wantErr: true, refusals: []string{"control: attach capacity"}, seq: none,
		},
		{
			name: "Error: a publication by an incarnation without a publisher grant",
			run: func(e *psEnv) error {
				s := e.open()
				if _, err := e.tryBootstrap(s, e.signer); err != nil {
					return err
				}
				incarnation := psIncarnation()
				e.dispatcher.enroll(incarnation)
				other, err := e.tryOpen(incarnation, psCapacity)
				if err != nil {
					return err
				}
				return e.tryCreate(other, e.creator, e.access.mint(e.creator), true, false)
			},
			wantErr: true, refusals: []string{"publisher: incarnation not granted"}, seq: genesis,
		},
		{
			name: "Error: a table whose metadata file was never stored",
			run: func(e *psEnv) error {
				return psCreate(e, e.creator, e.access.mint(e.creator), false, false)
			},
			wantErr: true, refusals: []string{"closure: unavailable"}, seq: genesis,
		},
		{
			name: "Error: a table whose metadata digest misstates its bytes",
			run: func(e *psEnv) error {
				return psCreate(e, e.creator, e.access.mint(e.creator), true, true)
			},
			wantErr: true, refusals: []string{"closure: corrupt"}, seq: genesis,
		},
	}

	for _, test := range tests {
		e := newPSEnv(t)
		err := test.run(e)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestPublicationStoreFixture(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestPublicationStoreFixture(%s): got err == %v, want err == nil", test.name, err)
			continue
		}
		if got := e.log.refusals(); !slices.Equal(got, test.refusals) {
			t.Errorf("TestPublicationStoreFixture(%s): got refusals %q, want %q (error %v)", test.name, got, test.refusals, err)
		}
		if broken := e.log.broken(); len(broken) != 0 {
			t.Errorf("TestPublicationStoreFixture(%s): got violations %q", test.name, broken)
		}
		if got := e.seq(); got != test.seq {
			t.Errorf("TestPublicationStoreFixture(%s): got current sequence %d (set %t), want %d (set %t)",
				test.name, got.V(), got.IsSet(), test.seq.V(), test.seq.IsSet())
		}
	}
}

// psCreate bootstraps a Store and has p create the tables with cred, as tryCreate does with metadata and flip: without
// metadata a table's metadata file is not stored, and flip misstates the orders table's metadata digest.
func psCreate(e *psEnv, p model.Principal, cred auth.Credential, metadata, flip bool) error {
	s := e.open()
	if _, err := e.tryBootstrap(s, e.signer); err != nil {
		return err
	}
	return e.tryCreate(s, p, cred, metadata, flip)
}

// psForged is a well-formed bearer credential the access provider never minted.
func psForged() auth.Credential {
	return auth.Credential{Scheme: "Bearer", Token: "ps-" + uuid.New().String()}
}

// psIncarnation is a fresh canonical process incarnation.
func psIncarnation() string { return uuid.New().String() }

// psFundingStep is one write of a funding schedule after its setup, and whether the write fails.
type psFundingStep struct {
	write   func(*psFunding, context.Context) error
	wantErr bool
}

// psLedger is the dispatcher's accounting after a funding schedule: the remaining completion budgets of the
// schedule's work and of the unrelated work, the reserve of every enrolled work, and the debt, settled growth and
// pending count of its writes.
type psLedger struct {
	work, other, reserved, debt, settled int64
	pending                              int
}

// TestPublicationStoreFunding shows the fixture dispatcher's work funding survives a losing beginning. Two catalog
// processes identify one transaction as catalog.Store.Identify does: each admits an identity create that begins the
// work with its status record's size, and the winner's create applies first. The loser's create is then sent in each
// schedule's order around the status creates, and the backend's definite refusal settles it. This is a dispatcher
// unit schedule that stages those phases explicitly; it is not a live Store race.
func TestPublicationStoreFunding(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	const status = int64(len(psStatusRecord))
	settled := 2*int64(len(psIdentityRecord)) + status
	tests := []struct {
		name  string
		steps []psFundingStep
		want  psLedger
	}{
		{
			name:  "Success: the loser's refused beginning leaves the funding of the winner's later backed status create",
			steps: []psFundingStep{{write: (*psFunding).loserIdentity, wantErr: true}, {write: (*psFunding).winnerStatus}},
			want:  psLedger{other: status, reserved: status, settled: settled},
		},
		{
			name:  "Success: the loser's beginning refused after the winner's backed status create withdraws none of its spent funding",
			steps: []psFundingStep{{write: (*psFunding).winnerStatus}, {write: (*psFunding).loserIdentity, wantErr: true}},
			want:  psLedger{other: status, reserved: status, settled: settled},
		},
		{
			name: "Success: the winner's backed status create refused after the loser's status create is refunded to the work",
			steps: []psFundingStep{
				{write: (*psFunding).loserIdentity, wantErr: true}, {write: (*psFunding).loserStatus},
				{write: (*psFunding).winnerStatus, wantErr: true},
			},
			want: psLedger{work: status, other: status, reserved: 2 * status, settled: settled},
		},
	}

	for _, test := range tests {
		f := newPSFunding(t)
		for i, step := range test.steps {
			err := step.write(f, ctx)
			switch {
			case err == nil && step.wantErr:
				t.Errorf("TestPublicationStoreFunding(%s): step %d: got err == nil, want err != nil", test.name, i)
			case err != nil && !step.wantErr:
				t.Errorf("TestPublicationStoreFunding(%s): step %d: got err == %v, want err == nil", test.name, i, err)
			}
		}
		// A wanted error is the backend's definite refusal, which settle handles: the fixture logs every refusal these
		// fresh, well-formed writes can meet before they are sent, and the ledger holds no write in flight.
		if got := f.e.log.refusals(); len(got) != 0 {
			t.Errorf("TestPublicationStoreFunding(%s): got refusals %q, want none", test.name, got)
		}
		if broken := f.e.log.broken(); len(broken) != 0 {
			t.Errorf("TestPublicationStoreFunding(%s): got violations %q", test.name, broken)
		}
		if got := f.ledger(); got != test.want {
			t.Errorf("TestPublicationStoreFunding(%s): got ledger %+v, want %+v", test.name, got, test.want)
		}
	}
}

const (
	// psIdentityRecord and psStatusRecord are the fixed identity and initial status records this deterministic
	// dispatcher schedule writes for both processes of its transaction. They are not the catalog Store's
	// serialization, whose identity records differ per call; the backend refuses an IfNoneMatch create of an
	// existing record whatever its bytes.
	psIdentityRecord = "the identity record of a funding schedule's transaction"
	psStatusRecord   = "its initial status record"
)

// psFunding is a TestPublicationStoreFunding schedule's world after its setup: an unrelated transaction began its
// work, and the loser and winner, two attached catalog processes, each admitted an identity create of the schedule's
// transaction that begins its work with the size of psStatusRecord. The winner's create applied; the loser's is held.
type psFunding struct {
	e             *psEnv
	loser, winner *psClient
	work, other   catalog.ControlWork
	lost          psStaged
}

// newPSFunding returns the world of a funding schedule after its setup.
func newPSFunding(t *testing.T) *psFunding {
	t.Helper()
	ctx := t.Context()
	f := &psFunding{
		e:     newPSEnv(t),
		work:  catalog.ControlWork{Transaction: model.TransactionID(uuid.New().String())},
		other: catalog.ControlWork{Transaction: model.TransactionID(uuid.New().String())},
	}
	f.loser, f.winner = f.attach(t), f.attach(t)
	identity := func(work catalog.ControlWork) catalog.ControlWrite {
		begin := &catalog.ControlCompletionBudget{RetainedBytes: int64(len(psStatusRecord))}
		return psRecordCreate(catalog.ControlWrite{Work: work, Use: catalog.ControlNewGrowth, Begin: begin}, "identity.pb", psIdentityRecord)
	}
	if _, err := f.loser.Write(ctx, identity(f.other)); err != nil {
		t.Fatalf("newPSFunding: beginning the unrelated work: %v", err)
	}
	lost, done, _, err := f.loser.stage(ctx, identity(f.work))
	if done {
		t.Fatalf("newPSFunding: admitting the loser's identity create: %v", err)
	}
	won, done, _, err := f.winner.stage(ctx, identity(f.work))
	if done {
		t.Fatalf("newPSFunding: admitting the winner's identity create: %v", err)
	}
	if _, err := f.e.dispatcher.send(ctx, won); err != nil {
		t.Fatalf("newPSFunding: sending the winner's identity create: %v", err)
	}
	f.lost = lost
	return f
}

// attach returns the client of a fresh enrolled catalog process after its first observation of retained bytes.
func (f *psFunding) attach(t *testing.T) *psClient {
	t.Helper()
	incarnation := psIncarnation()
	f.e.dispatcher.enroll(incarnation)
	c, err := f.e.dispatcher.Attach(catalog.ControlAttachArgs{Scope: psScope, Incarnation: incarnation, RetainedControlBytes: psCapacity})
	if err != nil {
		t.Fatalf("psFunding.attach: %v", err)
	}
	if err := c.Refresh(t.Context()); err != nil {
		t.Fatalf("psFunding.attach: refreshing: %v", err)
	}
	return c.(*psClient)
}

// loserIdentity sends the loser's held identity create, which the backend refuses because the winner's applied.
func (f *psFunding) loserIdentity(ctx context.Context) error {
	_, err := f.e.dispatcher.send(ctx, f.lost)
	return err
}

// winnerStatus writes the winner's status create, a required write its work's completion budget backs.
func (f *psFunding) winnerStatus(ctx context.Context) error {
	w := psRecordCreate(catalog.ControlWrite{Work: f.work, Use: catalog.ControlRequired}, "status.pb", psStatusRecord)
	_, err := f.winner.Write(ctx, w)
	return err
}

// loserStatus writes the loser's status create as new growth that begins the work with no budget, as a process whose
// identity create found the transaction's identity does.
func (f *psFunding) loserStatus(ctx context.Context) error {
	class := catalog.ControlWrite{Work: f.work, Use: catalog.ControlNewGrowth, Begin: &catalog.ControlCompletionBudget{}}
	_, err := f.loser.Write(ctx, psRecordCreate(class, "status.pb", psStatusRecord))
	return err
}

// ledger returns the dispatcher's accounting of the schedule's work and the unrelated work.
func (f *psFunding) ledger() psLedger {
	d := f.e.dispatcher
	d.mu.Lock()
	defer d.mu.Unlock()
	return psLedger{
		work: d.works[f.work], other: d.works[f.other], reserved: d.reserved, debt: d.debt, settled: d.settled, pending: d.pending,
	}
}

// psRecordCreate returns class under a fresh ID as a create of record, the named record of its work's transaction.
// class sets only the write's work, use and beginning.
func psRecordCreate(class catalog.ControlWrite, name, record string) catalog.ControlWrite {
	data := []byte(record)
	class.ID = uuid.New()
	class.Put = blob.PutArgs{
		Location: psLocation("transactions/" + string(class.Work.Transaction) + "/" + name), Body: psBody{r: bytes.NewReader(data)},
		Size: int64(len(data)), SHA256: model.Digest(sha256.Sum256(data)), IfNoneMatch: true,
	}
	return class
}

// psBody is a control write's body over bytes.
type psBody struct {
	r *bytes.Reader
}

// ReadContext reads the body's next bytes into p, or fails once ctx is done.
func (b psBody) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return b.r.Read(p)
}
