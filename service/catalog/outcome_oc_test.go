package catalog_test

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ocWriter is one DrainMember attempt admitted through the public Identify, Reserve and Pin. The stages Prepare and
// Commit own are not under test here, so their durable records are planted as the exact bytes those stages persist: a
// proposal whose candidate snapshot is the base's child, and the status that names its capability. Nothing planted is
// trusted by the resolver without verifying it.
type ocWriter struct {
	t         *testing.T
	e         *rcEnv
	p         rcProcess
	principal model.Principal
	cmd       model.FrozenCommand
	tx        model.TransactionID
	n         model.AttemptID
	// ticket is the publication ticket Reserve issued a writer; it is zero for a reader.
	ticket model.PublicationTicket
	// status and intent are the records Pin saved.
	status *storage.StatusRecord
	intent *storage.IntentRecord
	// admitted is the counted control bytes the backend retained once Pin returned, when the model's bound held.
	admitted int64
	// lease is the capability's publication lease, which only the committer may ever acquire.
	lease      string
	generation string
	genRecord  *storage.Ref
	// result, snapshot and proposal are seeded; pointer is the candidate's current pointer, seeded by publish.
	result, snapshot, pointer, proposal genesisObject
	digest                              string
}

// ocAdmit admits a writer attempt and seeds the result, candidate snapshot and proposal that Prepare would write.
func ocAdmit(t *testing.T) *ocWriter {
	t.Helper()
	e := newRCEnv(t, rcOptions{})
	p := e.open()
	e.bootstrap(p)
	principal := newTestPrincipal()
	now := e.fb.clock.Now()
	cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(principal, "read")
	e.access.policy.allow(principal, cmd.Kind())
	id, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ocAdmit: Identify: %v", err)
	}
	ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: id, Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ocAdmit: Reserve: %v", err)
	}
	pinned, err := p.s.Pin(t.Context(), catalog.PinArgs{
		Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Credential: e.access.credential(principal),
		Identity: &id, Command: cmd, Plan: &catalog.ExecutionPlan{}, Reservation: &ticket,
	})
	if err != nil {
		t.Fatalf("ocAdmit: Pin: %v", err)
	}
	w := &ocWriter{
		t: t, e: e, p: p, principal: principal, cmd: cmd, tx: id.Transaction, n: pinned.Registration.Attempt, ticket: ticket,
		admitted: chActual(e.fb),
	}
	w.load()

	attempt := w.attemptDir()
	w.lease = uuid.New().String()
	w.result = e.genesis.encode(t, attempt+"result.pb", &storage.ResultPayload{
		FormatVersion: 1, TransactionId: string(w.tx), AttemptId: uint64(w.n), RequestDigest: w.intent.GetRequestDigest(),
	}, false)
	base := w.intent.GetBase()
	id1 := uuid.New().String()
	body := &storage.SnapshotBody{
		SnapshotId: id1, ParentSnapshotId: base.GetSnapshotId(), ParentSnapshotLocation: base.GetLocation(),
		ParentSnapshotSha256: base.GetSha256(), Sequence: base.GetSequence() + 1, CommittedAt: timestamppb.New(now.Truncate(time.Second)),
		TransactionId: string(w.tx), AttemptId: uint64(w.n), RequestDigest: w.intent.GetRequestDigest(),
		ClusterGeneration: w.generation, GenerationRecord: w.genRecord,
	}
	preimage := &storage.ProposalPreimage{
		FormatVersion: 1, Snapshot: body,
		Pointer: &storage.PointerBody{
			SnapshotId: id1, SnapshotLocation: genesisLocation(e.genesis.Scope, "catalog/snapshots/"+id1+".pb"),
			Sequence: body.GetSequence(), TransactionId: string(w.tx), AttemptId: uint64(w.n),
			RequestDigest: w.intent.GetRequestDigest(), GenerationRecord: w.genRecord,
		},
		Result:             w.result.ref(),
		Validation:         &storage.Ref{Location: genesisLocation(e.genesis.Scope, attempt+"validation.pb"), Sha256: sha([]byte("oc validation"))},
		PublicationLeaseId: w.lease,
	}
	w.digest = fixtureHash(t, "catalog_proposal", preimage)
	w.snapshot = e.genesis.encode(t, "catalog/snapshots/"+id1+".pb", &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: body, ProposalDigest: w.digest,
		}},
	}, false)
	w.pointer = e.genesis.encode(t, "catalog/current.pb", &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: preimage.GetPointer(), SnapshotSha256: w.snapshot.Sha256, ProposalDigest: w.digest,
		}},
	}, true)
	w.proposal = e.genesis.encode(t, attempt+"proposal.pb", &storage.ProposalRecord{
		FormatVersion: 1, TransactionId: string(w.tx), AttemptId: uint64(w.n), RequestDigest: w.intent.GetRequestDigest(),
		BaseEtag: w.intent.GetBaseEtag(), Intent: w.status.GetAttempts()[0].GetExecution().GetIntent(),
		Inventory:      &storage.Ref{Location: genesisLocation(e.genesis.Scope, attempt+"objects.pb"), Sha256: sha([]byte("oc inventory"))},
		RegistrationId: w.intent.GetRegistrationId(), ReservationTicketId: w.intent.GetReservationTicketId(),
		Preimage: preimage, ProposalDigest: w.digest, SnapshotSha256: w.snapshot.Sha256, PointerBytes: w.pointer.Raw,
	}, false)
	for _, o := range []genesisObject{w.result, w.snapshot, w.proposal} {
		e.fb.seed(o.Rel, o.Raw)
	}
	return w
}

// load reads the status and intent Pin saved and the generation of the base snapshot.
func (w *ocWriter) load() {
	t := w.t
	w.status = &storage.StatusRecord{}
	ocDecode(t, w.e, rtTxRel(w.tx, "status.pb"), w.status)
	a := ocAttempt(w.status, w.n)
	if a == nil || a.GetExecution() == nil {
		t.Fatalf("ocWriter: attempt %d of %s has no execution state after Pin", w.n, w.tx)
	}
	w.intent = &storage.IntentRecord{}
	ocDecode(t, w.e, w.attemptDir()+"intent.pb", w.intent)
	base := &storage.SnapshotRecord{}
	ocDecode(t, w.e, "catalog/snapshots/"+w.intent.GetBase().GetSnapshotId()+".pb", base)
	genesis := base.GetGenesis()
	if genesis == nil {
		t.Fatalf("ocWriter: base snapshot %s is not the genesis snapshot", w.intent.GetBase().GetSnapshotId())
	}
	w.generation, w.genRecord = genesis.GetClusterGeneration(), genesis.GetGenerationRecord()
}

func (w *ocWriter) attemptDir() string {
	return fmt.Sprintf("transactions/%s/attempts/%d/", w.tx, w.n)
}

func ocDecode(t *testing.T, e *rcEnv, rel string, m proto.Message) {
	t.Helper()
	o, ok := e.fb.object(rel)
	if !ok {
		t.Fatalf("ocDecode: %s is missing", rel)
	}
	if err := proto.Unmarshal(o.Data, m); err != nil {
		t.Fatalf("ocDecode(%s): %v", rel, err)
	}
}

func ocAttempt(st *storage.StatusRecord, n model.AttemptID) *storage.AttemptStatus {
	for _, a := range st.GetAttempts() {
		if a.GetAttemptId() == uint64(n) {
			return a
		}
	}
	return nil
}

// plant seeds the transaction's status as edit leaves a copy of the one Pin saved.
func (w *ocWriter) plant(edit func(st *storage.StatusRecord, a *storage.AttemptStatus)) {
	st := proto.Clone(w.status).(*storage.StatusRecord)
	st.Revision++
	edit(st, ocAttempt(st, w.n))
	o := w.e.genesis.encode(w.t, rtTxRel(w.tx, "status.pb"), st, true)
	w.e.fb.seed(o.Rel, o.Raw)
}

func (w *ocWriter) capability() *storage.PublicationCapability {
	return &storage.PublicationCapability{Proposal: w.proposal.ref(), ProposalDigest: w.digest, PublicationLeaseId: w.lease}
}

// prepared plants the PREPARED attempt Prepare saves with its capability.
func (w *ocWriter) prepared() {
	w.plant(func(_ *storage.StatusRecord, a *storage.AttemptStatus) {
		a.Phase, a.MayPublish, a.Capability = storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, true, w.capability()
	})
}

func (w *ocWriter) snapshotRef() *storage.SnapshotRef {
	return &storage.SnapshotRef{
		SnapshotId: w.snapshotID(), Location: w.snapshot.Location, Sha256: w.snapshot.Sha256, Sequence: w.intent.GetBase().GetSequence() + 1,
	}
}

func (w *ocWriter) snapshotID() string {
	return w.snapshot.Msg.(*storage.SnapshotRecord).GetPublished().GetBody().GetSnapshotId()
}

// committed plants the COMMITTED attempt Commit saves once the pointer write that returned etag is acknowledged, with
// a result that expires at expires and the acknowledgement edit leaves.
func (w *ocWriter) committed(etag blob.ETag, expires time.Time, edit func(*storage.CommitAck)) {
	at := timestamppb.New(w.e.fb.clock.Now())
	ack := &storage.CommitAck{
		PublicationLeaseId: w.lease, PointerEtag: string(etag), PointerSha256: w.pointer.Sha256, Snapshot: w.snapshotRef(),
		SentAt: at, ReceivedAt: at, ServerTime: at,
	}
	if edit != nil {
		edit(ack)
	}
	w.plant(func(st *storage.StatusRecord, a *storage.AttemptStatus) {
		st.ActiveAttempt = nil
		a.Phase, a.Outcome, a.MayPublish = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED, false
		a.Capability, a.CommitAck = w.capability(), ack
		a.Result = &storage.AttemptResult{Result: w.result.ref(), ExpiresAt: timestamppb.New(expires)}
	})
}

// publish installs the candidate's pointer, as a pointer write whose reply was lost leaves it.
func (w *ocWriter) publish() blob.ETag {
	return w.e.fb.seed(w.pointer.Rel, w.pointer.Raw)
}

// other installs a published child of parent by another transaction and returns its ID.
func (w *ocWriter) other(parent *storage.SnapshotRef) string {
	id := uuid.New().String()
	tx, request, proposal := sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String()))
	snapshot := w.e.genesis.encode(w.t, "catalog/snapshots/"+id+".pb", &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: &storage.SnapshotBody{
				SnapshotId: id, ParentSnapshotId: parent.GetSnapshotId(), ParentSnapshotLocation: parent.GetLocation(),
				ParentSnapshotSha256: parent.GetSha256(), Sequence: parent.GetSequence() + 1,
				CommittedAt: timestamppb.New(w.e.fb.clock.Now().Truncate(time.Second)), TransactionId: tx, AttemptId: 1,
				RequestDigest: request, ClusterGeneration: w.generation, GenerationRecord: w.genRecord,
			},
			ProposalDigest: proposal,
		}},
	}, false)
	pointer := w.e.genesis.encode(w.t, "catalog/current.pb", &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: &storage.PointerBody{
				SnapshotId: id, SnapshotLocation: snapshot.Location, Sequence: parent.GetSequence() + 1, TransactionId: tx,
				AttemptId: 1, RequestDigest: request, GenerationRecord: w.genRecord,
			},
			SnapshotSha256: snapshot.Sha256, ProposalDigest: proposal,
		}},
	}, true)
	w.e.fb.seed(snapshot.Rel, snapshot.Raw)
	w.e.fb.seed(pointer.Rel, pointer.Raw)
	return id
}

// lapse moves true time past the reservation's expiry, the section's pairing and every lease the admission held.
func (w *ocWriter) lapse() {
	life := &storage.LifetimesRecord{}
	ocDecode(w.t, w.e, "control/lifetimes.pb", life)
	res := life.GetReservation()
	if res.GetTransactionId() != string(w.tx) || res.GetAttemptId() != uint64(w.n) {
		w.t.Fatalf("ocWriter.lapse: the reservation does not name attempt %d of %s", w.n, w.tx)
	}
	w.e.fb.clock.Advance(res.GetExpiresAt().AsTime().Sub(w.e.fb.clock.Now()) + 2*time.Minute)
}

// hold has the committer, which another process stands for, hold the current pointer under the capability's lease.
func (w *ocWriter) hold() {
	c := w.e.fb.client("oc-committer", 1)
	args := blob.LeaseArgs{Location: w.e.fb.location("catalog/current.pb"), ID: blob.LeaseID(uuid.MustParse(w.lease)), Duration: time.Minute}
	if _, err := c.AcquireLease(w.t.Context(), args); err != nil {
		w.t.Fatalf("ocWriter.hold: %v", err)
	}
}

func (w *ocWriter) committedResult() model.TransactionResult {
	var out model.TransactionResult
	out.SetCommitted(model.Committed{
		Snapshot: modelID(w.t, model.ParseSnapshotID, w.snapshotID()), Sequence: w.intent.GetBase().GetSequence() + 1,
		Result: ocRef(w.t, w.result),
	})
	return out
}

func (w *ocWriter) indeterminate() model.TransactionResult {
	var out model.TransactionResult
	out.SetIndeterminate(model.Indeterminate{Evidence: ocRef(w.t, w.proposal)})
	return out
}

// ocRef is o's persisted reference; persisted references carry no size.
func ocRef(t *testing.T, o genesisObject) model.ObjectRef {
	t.Helper()
	ref := model.ObjectRef{Location: o.Location}
	if b, err := hex.DecodeString(o.Sha256); err != nil || copy(ref.Digest[:], b) != len(ref.Digest) {
		t.Fatalf("ocRef(%s): digest %q: %v", o.Rel, o.Sha256, err)
	}
	return ref
}

// ocJournal is the requests catalog processes sent after a mark.
type ocJournal []fakeRequest

func ocSince(e *rcEnv, mark int) ocJournal {
	var out ocJournal
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind == fakeSent && strings.HasPrefix(ev.Request.Client, "catalog-") {
			out = append(out, ev.Request)
		}
	}
	return out
}

func (j ocJournal) count(op fakeOp, match func(fakeRequest) bool) int {
	n := 0
	for _, r := range j {
		if r.Op == op && (match == nil || match(r)) {
			n++
		}
	}
	return n
}

// ocAudit reports a reuse of the capability's publication lease, a body left unread or unclosed, and retained control
// bytes the model does not account for. The bytes planted since Pin were never written through the dispatcher, so they
// are set aside: what catalog wrote itself must stay within the model's bound.
func ocAudit(w *ocWriter, j ocJournal, planted int64) []string {
	var out []string
	lease := blob.LeaseID(uuid.MustParse(w.lease))
	if n := j.count(fakeAcquire, func(r fakeRequest) bool { return r.Lease == lease }); n != 0 {
		out = append(out, fmt.Sprintf("acquired the persisted publication lease %d times", n))
	}
	out = append(out, rcBodies(w.e)...)
	if actual, bound := chActual(w.e.fb)-planted, w.e.control.bound(); actual > bound {
		out = append(out, fmt.Sprintf("catalog's writes leave %d counted control bytes but the model accounts for at most %d", actual, bound))
	}
	return out
}

func TestOutcomeResolve(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		plant func(w *ocWriter)
		// tx, when set, replaces the writer's transaction ID.
		tx   func(w *ocWriter) model.TransactionID
		want func(w *ocWriter) model.TransactionResult
		// fenced allows the fresh section's leases and its status and registry writes.
		fenced   bool
		check    func(w *ocWriter) string
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Success: an acknowledged commit is verified from its retained proof",
			plant: func(w *ocWriter) {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
			},
			want: (*ocWriter).committedResult,
		},
		{
			name: "Success: a lost pointer reply under a live reservation is the visible commit",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
			},
			want: (*ocWriter).committedResult,
		},
		{
			name: "Success: a lost pointer reply stays committed once a successor publishes on top",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
				w.other(w.snapshotRef())
			},
			want: (*ocWriter).committedResult,
		},
		{
			name: "Success: a visible commit wins over a fence the committer's lease still blocks",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
				w.lapse()
				w.hold()
			},
			want: (*ocWriter).committedResult,
		},
		{
			name:  "Error: a live reservation without a visible commit stays indeterminate",
			plant: (*ocWriter).prepared,
			want:  (*ocWriter).indeterminate,
			check: func(w *ocWriter) string {
				if a := ocAttempt(ocStatus(w), w.n); a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
					return fmt.Sprintf("the live attempt moved to %v", a.GetPhase())
				}
				return ""
			},
			wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable,
		},
		{
			name: "Error: a lapsed reservation whose fence the committer's lease blocks stays indeterminate",
			plant: func(w *ocWriter) {
				w.prepared()
				w.lapse()
				w.hold()
			},
			want:    (*ocWriter).indeterminate,
			fenced:  true,
			check:   ocUnwritten,
			wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable,
		},
		{
			name: "Success: a lapsed reservation is fenced under a fresh lease as definitively uncommitted",
			plant: func(w *ocWriter) {
				w.prepared()
				w.lapse()
			},
			want: func(*ocWriter) model.TransactionResult {
				var out model.TransactionResult
				out.SetUncommitted(model.Uncommitted{Reason: pb.ErrorKind(errors.TypeTemporaryUnavailable)})
				return out
			},
			fenced: true,
			check:  ocFencedAs(storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED),
		},
		{
			name: "Success: a lapsed reservation fenced behind a competing publication is conflicted",
			plant: func(w *ocWriter) {
				w.prepared()
				w.other(w.intent.GetBase())
				w.lapse()
			},
			want: func(w *ocWriter) model.TransactionResult {
				var out model.TransactionResult
				out.SetConflicted(model.Conflicted{Current: ocCurrentID(w)})
				return out
			},
			fenced: true,
			check:  ocFencedAs(storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED),
		},
		{
			name: "Error: a capability naming another proposal digest is corrupt",
			plant: func(w *ocWriter) {
				w.plant(func(_ *storage.StatusRecord, a *storage.AttemptStatus) {
					a.Phase, a.MayPublish, a.Capability = storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, true, w.capability()
					a.Capability.ProposalDigest = sha([]byte("another proposal"))
				})
				w.publish()
			},
			want:    (*ocWriter).indeterminate,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a missing proposal is corrupt",
			plant: func(w *ocWriter) {
				w.prepared()
				w.e.fb.remove(w.proposal.Rel)
			},
			want:    (*ocWriter).indeterminate,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a missing intent is corrupt",
			plant: func(w *ocWriter) {
				w.prepared()
				w.e.fb.remove(w.attemptDir() + "intent.pb")
			},
			want:    (*ocWriter).indeterminate,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: an acknowledged commit whose snapshot is missing is corrupt",
			plant: func(w *ocWriter) {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				w.e.fb.remove(w.snapshot.Rel)
			},
			want:    (*ocWriter).indeterminate,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: an acknowledgement of other pointer bytes is corrupt",
			plant: func(w *ocWriter) {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), func(ack *storage.CommitAck) {
					ack.PointerSha256 = sha([]byte("another pointer"))
				})
			},
			want:    (*ocWriter).indeterminate,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: an unknown transaction is not found",
			tx:      func(*ocWriter) model.TransactionID { return model.TransactionID(sha([]byte(uuid.New().String()))) },
			want:    func(*ocWriter) model.TransactionResult { return model.TransactionResult{} },
			wantErr: true, wantType: errors.TypeNotFound, perm: rcRetryable,
		},
		{
			name:    "Error: a transaction ID that is not a canonical SHA-256 is invalid",
			tx:      func(w *ocWriter) model.TransactionID { return model.TransactionID(strings.ToUpper(string(w.tx))) },
			want:    func(*ocWriter) model.TransactionResult { return model.TransactionResult{} },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:    "Error: a durable read is not a publication",
			tx:      func(w *ocWriter) model.TransactionID { return w.read().tx },
			want:    func(*ocWriter) model.TransactionResult { return model.TransactionResult{} },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		if test.plant != nil {
			test.plant(w)
		}
		tx := w.tx
		if test.tx != nil {
			tx = test.tx(w)
		}
		mark, planted := len(w.e.fb.events()), chActual(w.e.fb)-w.admitted

		got, err := w.p.s.ResolveTransaction(t.Context(), tx)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestOutcomeResolve(%s): %s", test.name, msg)
			continue
		}
		if want := test.want(w); got != want {
			t.Errorf("TestOutcomeResolve(%s): got %+v, want %+v", test.name, got, want)
		}
		j := ocSince(w.e, mark)
		if !test.fenced {
			if n, m := j.count(fakePut, nil), j.count(fakeAcquire, nil); n != 0 || m != 0 {
				t.Errorf("TestOutcomeResolve(%s): sent %d puts and %d acquisitions, want none", test.name, n, m)
			}
		}
		if test.check != nil {
			if msg := test.check(w); msg != "" {
				t.Errorf("TestOutcomeResolve(%s): %s", test.name, msg)
			}
		}
		for _, msg := range ocAudit(w, j, planted) {
			t.Errorf("TestOutcomeResolve(%s): %s", test.name, msg)
		}
		if test.wantErr || !test.fenced {
			continue
		}
		// A settled outcome is verified again from its retained proof alone.
		mark = len(w.e.fb.events())
		again, err := w.p.s.ResolveTransaction(t.Context(), tx)
		if err != nil || again != got {
			t.Errorf("TestOutcomeResolve(%s): resolving again: got %+v, %v, want %+v", test.name, again, err, got)
		}
		if j := ocSince(w.e, mark); j.count(fakePut, nil) != 0 || j.count(fakeAcquire, nil) != 0 {
			t.Errorf("TestOutcomeResolve(%s): resolving a settled outcome again sent writes or acquisitions", test.name)
		}
	}
}

func ocStatus(w *ocWriter) *storage.StatusRecord {
	st := &storage.StatusRecord{}
	ocDecode(w.t, w.e, rtTxRel(w.tx, "status.pb"), st)
	return st
}

func ocRegistry(w *ocWriter) *storage.LifetimesRecord {
	r := &storage.LifetimesRecord{}
	ocDecode(w.t, w.e, "control/lifetimes.pb", r)
	return r
}

func ocCurrentID(w *ocWriter) model.SnapshotID {
	c := &storage.CurrentRecord{}
	ocDecode(w.t, w.e, "catalog/current.pb", c)
	return modelID(w.t, model.ParseSnapshotID, c.GetPublished().GetBody().GetSnapshotId())
}

// ocUnwritten reports a status or registry change made by a fence that never held its leases.
func ocUnwritten(w *ocWriter) string {
	a := ocAttempt(ocStatus(w), w.n)
	if a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
		return fmt.Sprintf("a blocked fence moved the attempt to %v", a.GetPhase())
	}
	for _, g := range ocRegistry(w).GetRegistrations() {
		if g.GetAttempt().GetTransactionId() == string(w.tx) && g.GetState() == storage.RegistrationState_REGISTRATION_STATE_LIVE {
			return ""
		}
	}
	return "a blocked fence closed the attempt's registration"
}

// ocFencedAs checks that the attempt's terminal status is outcome, fenced under a fresh lease that is not the
// capability's, and that its registration was closed only after.
func ocFencedAs(outcome storage.AttemptOutcome) func(w *ocWriter) string {
	return func(w *ocWriter) string {
		a := ocAttempt(ocStatus(w), w.n)
		switch {
		case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL || a.GetOutcome() != outcome:
			return fmt.Sprintf("the attempt is %v %v, want terminal %v", a.GetPhase(), a.GetOutcome(), outcome)
		case a.GetFenceEvidence().GetLeaseId() == "" || a.GetFenceEvidence().GetLeaseId() == w.lease:
			return fmt.Sprintf("the fence lease is %q, want a fresh lease other than the capability's", a.GetFenceEvidence().GetLeaseId())
		}
		for _, g := range ocRegistry(w).GetRegistrations() {
			if g.GetAttempt().GetTransactionId() == string(w.tx) {
				return fmt.Sprintf("the settled attempt's registration is still %v", g.GetState())
			}
		}
		return ""
	}
}

// TestOutcomeResolveRecheck checks that a publication landing while the fence waits for its pointer lease wins over
// the fence the committer's lease then blocks: the ancestry is searched again before the attempt is left unresolved.
func TestOutcomeResolveRecheck(t *testing.T) {
	t.Parallel()
	w := ocAdmit(t)
	w.prepared()
	w.lapse()
	h := w.e.fb.arm(fakeFault{Match: w.e.fb.on(fakeAcquire, "catalog/current.pb"), Stall: true})
	mark, planted := len(w.e.fb.events()), chActual(w.e.fb)-w.admitted

	var got model.TransactionResult
	call := chGo(t.Context(), func() error {
		var err error
		got, err = w.p.s.ResolveTransaction(t.Context(), w.tx)
		return err
	})
	h.Stalled()
	// The resolver is parked, so the bytes this changes are planted.
	before := chActual(w.e.fb)
	w.publish()
	w.hold()
	planted += chActual(w.e.fb) - before
	h.Send()
	if err := call.wait(t); err != nil {
		t.Fatalf("TestOutcomeResolveRecheck: %v", err)
	}

	if want := w.committedResult(); got != want {
		t.Errorf("TestOutcomeResolveRecheck: got %+v, want %+v", got, want)
	}
	j := ocSince(w.e, mark)
	if n := j.count(fakePut, nil); n != 0 {
		t.Errorf("TestOutcomeResolveRecheck: a fence without its pointer lease sent %d puts", n)
	}
	if msg := ocUnwritten(w); msg != "" {
		t.Errorf("TestOutcomeResolveRecheck: %s", msg)
	}
	for _, msg := range ocAudit(w, j, planted) {
		t.Errorf("TestOutcomeResolveRecheck: %s", msg)
	}
}
