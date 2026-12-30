package catalog_test

// TEST-ONLY, FIXTURE-PLANTED rows for ResolveTransaction and Lookup. The attempt is admitted through the actual
// Identify, Reserve and Pin by 539's ocAdmit (outcome_oc_test.go), whose helpers then plant the PREPARED status,
// proposal, candidate snapshot and current pointer that Prepare and Commit would persist. Planted proof is not what
// the actual Prepare and Commit write, so these rows qualify only the resolver over such records; once Commit is
// pinned they must be re-pointed at schedules it drives itself. They are not C acceptance.

import (
	"bytes"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rcoClaim installs as current a child of w's base that names w's transaction as attempt n under the proposal digest
// digest, as a writer that published without w's capability would leave it.
func rcoClaim(w *ocWriter, n model.AttemptID, digest string) {
	parent := w.intent.GetBase()
	id := uuid.New().String()
	snapshot := w.e.genesis.encode(w.t, "catalog/snapshots/"+id+".pb", &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: &storage.SnapshotBody{
				SnapshotId: id, ParentSnapshotId: parent.GetSnapshotId(), ParentSnapshotLocation: parent.GetLocation(),
				ParentSnapshotSha256: parent.GetSha256(), Sequence: parent.GetSequence() + 1,
				CommittedAt: timestamppb.New(w.e.fb.clock.Now().Truncate(time.Second)), TransactionId: string(w.tx),
				AttemptId: uint64(n), RequestDigest: w.intent.GetRequestDigest(), ClusterGeneration: w.generation,
				GenerationRecord: w.genRecord,
			},
			ProposalDigest: digest,
		}},
	}, false)
	pointer := w.e.genesis.encode(w.t, "catalog/current.pb", &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: &storage.PointerBody{
				SnapshotId: id, SnapshotLocation: snapshot.Location, Sequence: parent.GetSequence() + 1,
				TransactionId: string(w.tx), AttemptId: uint64(n), RequestDigest: w.intent.GetRequestDigest(),
				GenerationRecord: w.genRecord,
			},
			SnapshotSha256: snapshot.Sha256, ProposalDigest: digest,
		}},
	}, true)
	w.e.fb.seed(snapshot.Rel, snapshot.Raw)
	w.e.fb.seed(pointer.Rel, pointer.Raw)
}

// rcoCurrentID is the snapshot the stored current pointer names, genesis or published.
func rcoCurrentID(w *ocWriter) model.SnapshotID {
	c := &storage.CurrentRecord{}
	ocDecode(w.t, w.e, "catalog/current.pb", c)
	if g := c.GetGenesis(); g != nil {
		return modelID(w.t, model.ParseSnapshotID, g.GetSnapshotId())
	}
	return modelID(w.t, model.ParseSnapshotID, c.GetPublished().GetBody().GetSnapshotId())
}

// TestRCOutcomePlanted resolves and looks up a planted publication from restarted processes. A publication the
// authenticated current ancestry proves, as its head or under a successor, is Committed while its reservation is live
// and its status is not terminal, without a lease or a write. A prepared attempt no ancestry publishes stays unknown
// while its reservation lives, even when another commit passed it over, and is fenced as definitively uncommitted or
// conflicted only once the reservation lapses. A failed ungated read of that ancestry leaves a live attempt unknown,
// never negative, and cannot keep a fence from finding the publication under its own fresh pointer lease. An ancestry
// that names the transaction without the attempt's capability is corrupt, is never fenced, and yields no receipt.
func TestRCOutcomePlanted(t *testing.T) {
	t.Parallel()

	committed := (*ocWriter).committedResult
	indeterminate := (*ocWriter).indeterminate
	none := func(*ocWriter) model.TransactionResult { return rcoIndeterminate(model.ObjectRef{}) }
	complete := func(w *ocWriter) model.ExecutionResult { return rcoPublished(w.committedResult()) }
	pending := func(*ocWriter) model.ExecutionResult { return rcoPending() }
	// A fence that finds no publication records the lost reservation as the reason the attempt never committed.
	uncommitted := func(*ocWriter) model.TransactionResult { return rcoUncommitted(errors.TypeTemporaryUnavailable) }
	conflicted := func(w *ocWriter) model.TransactionResult {
		var out model.TransactionResult
		out.SetConflicted(model.Conflicted{Current: rcoCurrentID(w)})
		return out
	}
	const (
		nonterminal   = storage.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED
		committedAs   = storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED
		uncommittedAs = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED
		conflictedAs  = storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED
	)

	tests := []struct {
		name  string
		plant func(w *ocWriter)
		// fault fails the first ungated read of the current pointer the restarted process sends.
		fault fakeUnsent
		// want, wantErr, wantType and perm are the first resolution's; then, when set, is a later resolution's
		// successful result, else it repeats the first.
		want     func(w *ocWriter) model.TransactionResult
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
		then     func(w *ocWriter) model.TransactionResult
		// fence allows the first resolution fresh-lease acquisitions and the status and registry writes of a fence.
		fence bool
		// outcome is the attempt's stored outcome after the first resolution; nonterminal requires the status and
		// registry bytes unchanged by every call.
		outcome storage.AttemptOutcome
		// lookup is the receipt state an administrator's lookup returns in both modes; unset, both modes fail with
		// lookupType and no receipt. replay adds the permanent UnsupportedOperation a combined lookup returns with
		// the receipt when an unexpired committed payload's rows cannot be replayed.
		lookup     func(w *ocWriter) model.ExecutionResult
		replay     bool
		lookupType errors.Type
	}{
		{
			name: "Success: a lost pointer reply under a live reservation is committed before its status is terminal",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
			},
			want: committed, lookup: complete, replay: true,
		},
		{
			name: "Success: a lost pointer reply under a live reservation is committed once a successor builds on it",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
				w.other(w.snapshotRef())
			},
			want: committed, lookup: complete, replay: true,
		},
		{
			name: "Error: a prepared attempt whose pointer write never landed stays indeterminate while its reservation lives",
			plant: func(w *ocWriter) {
				w.prepared()
			},
			want: indeterminate, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable,
			lookup: pending,
		},
		{
			name: "Error: a prepared attempt passed over by another commit is not concluded while its reservation lives",
			plant: func(w *ocWriter) {
				w.prepared()
				w.other(w.intent.GetBase())
			},
			want: indeterminate, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable,
			lookup: pending,
		},
		{
			name: "Success: a lapsed prepared attempt whose pointer write never landed is fenced as definitively uncommitted",
			plant: func(w *ocWriter) {
				w.prepared()
				w.lapse()
			},
			fence: true, outcome: uncommittedAs,
			want: uncommitted, lookup: func(w *ocWriter) model.ExecutionResult { return rcoPublished(uncommitted(w)) },
		},
		{
			name: "Success: a lapsed prepared attempt passed over by another commit is fenced as conflicted",
			plant: func(w *ocWriter) {
				w.prepared()
				w.other(w.intent.GetBase())
				w.lapse()
			},
			fence: true, outcome: conflictedAs,
			want: conflicted, lookup: func(w *ocWriter) model.ExecutionResult { return rcoPublished(conflicted(w)) },
		},
		{
			name: "Error: a live reservation whose ungated pointer read fails stays unknown until a read succeeds",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
			},
			fault: fakeNoConnection,
			want:  indeterminate, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable,
			then: committed, lookup: complete, replay: true,
		},
		{
			name: "Error: a live reservation whose ungated pointer read is refused is never concluded",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
			},
			fault: fakeNoToken,
			want:  indeterminate, wantErr: true, perm: rcAnyPermanence,
			then: committed, lookup: complete, replay: true,
		},
		{
			name: "Success: a lapsed reservation whose ungated pointer read fails is fenced as committed",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
				w.lapse()
			},
			fault: fakeNoConnection, fence: true, outcome: committedAs,
			want: committed, lookup: complete, replay: true,
		},
		{
			name: "Error: a pointer publishing a live writer that has no capability is corrupt",
			plant: func(w *ocWriter) {
				w.publish()
			},
			want: none, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
			lookupType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: a pointer publishing a lapsed writer that has no capability is corrupt and never fenced",
			plant: func(w *ocWriter) {
				w.publish()
				w.lapse()
			},
			want: none, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
			lookupType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: a pointer naming the transaction under a later attempt is corrupt and never fenced",
			plant: func(w *ocWriter) {
				w.prepared()
				rcoClaim(w, w.n+1, w.digest)
				w.lapse()
			},
			want: indeterminate, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
			lookupType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: a pointer naming the attempt under another proposal digest is corrupt and never fenced",
			plant: func(w *ocWriter) {
				w.prepared()
				rcoClaim(w, w.n, sha([]byte(uuid.New().String())))
				w.lapse()
			},
			want: indeterminate, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
			lookupType: errors.TypeCorruptMetadata,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		w := ocAdmit(t)
		e := w.e
		test.plant(w)
		start, planted := len(e.fb.events()), chActual(e.fb)-w.admitted
		statusRel := rtTxRel(w.tx, rcoStatus)
		before := [][]byte{rcoData(e, statusRel), rcoData(e, rcoLifetimes)}
		unchanged := func(when string) {
			if test.outcome != nonterminal {
				return
			}
			for i, rel := range []string{statusRel, rcoLifetimes} {
				if !bytes.Equal(before[i], rcoData(e, rel)) {
					t.Errorf("TestRCOutcomePlanted(%s): %s changed %s", test.name, when, rel)
				}
			}
		}

		p := e.open()
		if test.fault != fakeSends {
			current := e.fb.name("catalog/current.pb")
			e.fb.arm(fakeFault{Unsent: test.fault, Match: func(r fakeRequest) bool {
				return r.Client == p.client && r.Op == fakeGet && r.Name == current
			}})
		}
		io := rcoIO{}
		if test.fence {
			io = rcoIO{acquires: true, puts: []string{statusRel, rcoLifetimes}}
		}
		mark := len(e.fb.events())
		got, err := p.s.ResolveTransaction(ctx, w.tx)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCOutcomePlanted(%s): ResolveTransaction: %s", test.name, msg)
			continue
		}
		if want := test.want(w); got != want {
			t.Errorf("TestRCOutcomePlanted(%s): ResolveTransaction: got %+v, want %+v", test.name, got, want)
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), io) {
			t.Errorf("TestRCOutcomePlanted(%s): ResolveTransaction %s", test.name, msg)
		}
		unchanged("ResolveTransaction")
		a := ocAttempt(ocStatus(w), w.n)
		switch terminal := a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL; {
		case test.outcome == nonterminal && terminal:
			t.Errorf("TestRCOutcomePlanted(%s): attempt %d became terminal %v", test.name, w.n, a.GetOutcome())
		case test.outcome != nonterminal && (!terminal || a.GetOutcome() != test.outcome):
			t.Errorf("TestRCOutcomePlanted(%s): attempt %d is %v/%v, want terminal %v", test.name, w.n, a.GetPhase(), a.GetOutcome(), test.outcome)
		case test.outcome == committedAs && (a.GetCommitAck() != nil || a.GetFenceEvidence().GetLeaseId() == "" || a.GetResult().GetExpiresAt() == nil):
			t.Errorf("TestRCOutcomePlanted(%s): a fenced commit stored ack %v, fence evidence %v and result %v", test.name,
				a.GetCommitAck(), a.GetFenceEvidence(), a.GetResult())
		case test.outcome != nonterminal && test.outcome != committedAs && (a.GetCommitAck() != nil || a.GetFenceEvidence().GetLeaseId() == "" || a.GetResult() != nil):
			t.Errorf("TestRCOutcomePlanted(%s): a fenced %v stored ack %v, fence evidence %v and result %v", test.name,
				test.outcome, a.GetCommitAck(), a.GetFenceEvidence(), a.GetResult())
		}

		// Another restarted process, with no fault left, concludes the same or what the failed read hid, and only reads.
		q := e.open()
		want, wantErr, wantType, perm := test.want(w), test.wantErr, test.wantType, test.perm
		if test.then != nil {
			want, wantErr, wantType, perm = test.then(w), false, errors.TypeUnknown, rcAnyPermanence
		}
		mark = len(e.fb.events())
		again, err := q.s.ResolveTransaction(ctx, w.tx)
		if msg := rcCheckErr(err, wantErr, wantType, perm); msg != "" {
			t.Errorf("TestRCOutcomePlanted(%s): restarted ResolveTransaction: %s", test.name, msg)
		}
		if again != want {
			t.Errorf("TestRCOutcomePlanted(%s): restarted ResolveTransaction: got %+v, want %+v", test.name, again, want)
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), rcoIO{}) {
			t.Errorf("TestRCOutcomePlanted(%s): restarted ResolveTransaction %s", test.name, msg)
		}
		unchanged("restarted ResolveTransaction")

		admin := newTestPrincipal()
		e.access.policy.allow(admin, "administer")
		var wantReceipt model.Receipt
		if test.lookup != nil {
			wantReceipt = model.Receipt{Transaction: w.tx, Attempt: w.n, Principal: w.principal, State: test.lookup(w)}
		}
		for _, only := range []bool{true, false} {
			wantErr, wantType := test.lookup == nil, test.lookupType
			if !only && test.replay {
				wantErr, wantType = true, errors.TypeUnsupportedOperation
			}
			calls, mark := len(e.access.calls()), len(e.fb.events())
			r, err := q.s.Lookup(ctx, catalog.LookupArgs{
				Credential: e.access.credential(admin), Principal: w.principal, Key: w.cmd.Key(), OutcomeOnly: only,
			})
			if msg := rcCheckErr(err, wantErr, wantType, rcPermanent); msg != "" {
				t.Errorf("TestRCOutcomePlanted(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
			}
			if msg := rcoReceiptDiff(r, wantReceipt); msg != "" {
				t.Errorf("TestRCOutcomePlanted(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
			}
			for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), rcoIO{}) {
				t.Errorf("TestRCOutcomePlanted(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
			}
			current := rcoCurrentID(w)
			for _, msg := range rcoLookupAudit(e.access.calls()[calls:], admin, w.principal, current, false) {
				t.Errorf("TestRCOutcomePlanted(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
			}
		}
		unchanged("Lookup")
		for _, msg := range ocAudit(w, ocSince(e, start), planted) {
			t.Errorf("TestRCOutcomePlanted(%s): %s", test.name, msg)
		}
	}
}
