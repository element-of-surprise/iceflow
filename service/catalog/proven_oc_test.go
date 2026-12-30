package catalog_test

import (
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// ocRewrite seeds the transaction's current status as edit leaves a copy of attempt w.n in it.
func ocRewrite(w *ocWriter, edit func(a *storage.AttemptStatus)) {
	st := ocStatus(w)
	st.Revision++
	edit(ocAttempt(st, w.n))
	o := w.e.genesis.encode(w.t, rtTxRel(w.tx, "status.pb"), st, true)
	w.e.fb.seed(o.Rel, o.Raw)
}

// ocFenceUncommitted has ResolveTransaction fence w's lapsed prepared attempt, which never published, so its status
// records the fence evidence a real fence wrote.
func ocFenceUncommitted(w *ocWriter) *ocWriter {
	w.prepared()
	w.lapse()
	if _, err := w.p.s.ResolveTransaction(w.t.Context(), w.tx); err != nil {
		w.t.Fatalf("ocFenceUncommitted: ResolveTransaction: %v", err)
	}
	if a := ocAttempt(ocStatus(w), w.n); a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED {
		w.t.Fatalf("ocFenceUncommitted: the fenced attempt is %v, want DEFINITIVELY_UNCOMMITTED", a.GetOutcome())
	}
	return w
}

// TestOutcomeProven checks proven, the terminal-evidence verifier every caller runs before closing what a terminal
// attempt settles. It accepts exactly the terminal attempts whose retained evidence verifies, in either execution mode.
// A verified failure's stored reason, of any classification, is that attempt's outcome and not a proof failure.
// Missing or mismatched evidence is permanent corrupt metadata, and an unavailable read passes through as retryable so
// the caller keeps its protection. It never writes or leases.
func TestOutcomeProven(t *testing.T) {
	t.Parallel()
	storedCorrupt := &pb.ErrorDetail{
		Category: pb.ErrorCategory(errors.CatStorage), Kind: pb.ErrorKind(errors.TypeCorruptMetadata), Permanent: true,
	}
	storedUnavailable := &pb.ErrorDetail{
		Category: pb.ErrorCategory(errors.CatResource), Kind: pb.ErrorKind(errors.TypeTemporaryUnavailable),
	}
	// Strict status decoding already rejects a category outside the taxonomy, which ocReason checks again.
	notAServiceError := &pb.ErrorDetail{Category: 99, Kind: pb.ErrorKind(errors.TypeInvalidArgument), Permanent: true}

	tests := []struct {
		name string
		// setup plants or produces the terminal attempt and returns the writer whose attempt is verified.
		setup    func(w *ocWriter) *ocWriter
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Success: an acknowledged commit",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				return w
			},
		},
		{
			name:  "Success: a fenced uncommitted publication",
			setup: ocFenceUncommitted,
		},
		{
			name: "Success: a publication's failed admission with a well-formed reason",
			setup: func(w *ocWriter) *ocWriter {
				w.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, storedUnavailable)
				return w
			},
		},
		{
			name: "Success: a read completed at its pinned base",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.completed(r.intent.GetBase(), w.e.fb.clock.Now().Add(time.Hour))
				return r
			},
		},
		{
			name: "Success: a stopped read whose stored reason is corrupt metadata is a verified failure",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, storedCorrupt)
				return r
			},
		},
		{
			name: "Success: a read's failed admission whose stored reason is retryable is a verified failure",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, storedUnavailable)
				return r
			},
		},
		{
			name: "Error: a nonterminal attempt is not the verifier's to settle",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				return w
			},
			wantErr:  true,
			wantType: errors.TypeInternal,
		},
		{
			name: "Error: an acknowledged commit whose intent is missing",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				w.e.fb.remove(w.attemptDir() + "intent.pb")
				return w
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: an acknowledged commit whose proposal is not its capability's",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				ocRewrite(w, func(a *storage.AttemptStatus) { a.Capability.ProposalDigest = sha([]byte(uuid.New().String())) })
				return w
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: an acknowledgement of other pointer bytes",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), func(ack *storage.CommitAck) {
					ack.PointerSha256 = sha([]byte(uuid.New().String()))
				})
				return w
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: fence evidence of another pointer under the base's ETag",
			setup: func(w *ocWriter) *ocWriter {
				ocFenceUncommitted(w)
				w.other(w.intent.GetBase())
				o, _ := w.e.fb.object("catalog/current.pb")
				ocRewrite(w, func(a *storage.AttemptStatus) {
					fe := a.FenceEvidence
					fe.PointerBytes, fe.PointerSha256 = o.Data, sha(o.Data)
					fe.Ancestry = []*storage.SnapshotRef{ocCurrentRef(w), w.intent.GetBase()}
				})
				return w
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: a failed admission whose stored reason is outside the service taxonomy",
			setup: func(w *ocWriter) *ocWriter {
				w.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, notAServiceError)
				return w
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: a stopped read whose stored reason is outside the service taxonomy",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, notAServiceError)
				return r
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: a read completed at an ancestor of its base",
			setup: func(w *ocWriter) *ocWriter {
				w.other(w.intent.GetBase())
				r := w.readAt()
				r.completed(w.intent.GetBase(), w.e.fb.clock.Now().Add(time.Hour))
				return r
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: a read stopped under another incarnation of its registration",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, storedCorrupt)
				ocRewrite(r, func(a *storage.AttemptStatus) { a.ReadStop.Incarnation = uuid.New().String() })
				return r
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
		{
			name: "Error: a stopped read whose intent cannot be read stays retryable",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, storedCorrupt)
				w.e.fb.arm(fakeFault{Match: w.e.fb.on(fakeGet, r.attemptDir()+"intent.pb"), Unsent: fakeNoConnection})
				return r
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rcRetryable,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		x := test.setup(w)
		mark, planted := len(w.e.fb.events()), chActual(w.e.fb)-x.admitted

		err := w.p.s.OCProven(t.Context(), x.tx, x.n)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestOutcomeProven(%s): %s", test.name, msg)
		}
		j := ocSince(w.e, mark)
		if n, m := j.count(fakePut, nil), j.count(fakeAcquire, nil); n != 0 || m != 0 {
			t.Errorf("TestOutcomeProven(%s): sent %d puts and %d acquisitions, want none", test.name, n, m)
		}
		for _, msg := range ocAudit(w, j, planted) {
			t.Errorf("TestOutcomeProven(%s): %s", test.name, msg)
		}
	}
}
