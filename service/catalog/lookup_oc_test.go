package catalog_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// read admits a durable read by another principal through w's process, and seeds the result CompleteRead would write.
func (w *ocWriter) read() *ocWriter {
	t, e := w.t, w.e
	planted := chActual(e.fb) - w.admitted
	principal := newTestPrincipal()
	e.access.policy.allow(principal, "read", model.KindExecute)
	now := e.fb.clock.Now()
	cmd := rtQuery(t, principal, now.Add(9*time.Minute))
	id, err := w.p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ocWriter.read: Identify: %v", err)
	}
	pinned, err := w.p.s.Pin(t.Context(), catalog.PinArgs{
		Kind: catalog.PinDurableRead, Deadline: id.Deadline, Credential: e.access.credential(principal),
		Identity: &id, Command: cmd, Plan: &catalog.ExecutionPlan{},
	})
	if err != nil {
		t.Fatalf("ocWriter.read: Pin: %v", err)
	}
	r := &ocWriter{
		t: t, e: e, p: w.p, principal: principal, cmd: cmd, tx: id.Transaction, n: pinned.Registration.Attempt,
		admitted: chActual(e.fb) - planted,
	}
	r.load()
	r.result = e.genesis.encode(t, r.attemptDir()+"result.pb", &storage.ResultPayload{
		FormatVersion: 1, TransactionId: string(r.tx), AttemptId: uint64(r.n), RequestDigest: r.intent.GetRequestDigest(),
	}, false)
	e.fb.seed(r.result.Rel, r.result.Raw)
	return r
}

// completed plants the READ_COMPLETE attempt CompleteRead saves, rooted at root, with a result that expires at expires.
func (r *ocWriter) completed(root *storage.SnapshotRef, expires time.Time) {
	revision := ocRegistry(r).GetRevision()
	r.plant(func(st *storage.StatusRecord, a *storage.AttemptStatus) {
		st.ActiveAttempt = nil
		a.Phase, a.Outcome = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE
		a.ReadCompletion = &storage.ReadCompletion{
			RegistrationId: r.intent.GetRegistrationId(), Incarnation: r.intent.GetRegistrationIncarnation(), RootSnapshot: root,
			RegistryRevision: revision, CompletedAt: timestamppb.New(r.e.fb.clock.Now()),
		}
		a.Result = &storage.AttemptResult{Result: r.result.ref(), ExpiresAt: timestamppb.New(expires)}
	})
}

func ocReceipt(s *ocWriter, state model.ExecutionResult) model.Receipt {
	return model.Receipt{Transaction: s.tx, Attempt: s.n, Principal: s.principal, State: state}
}

func ocPublished(s *ocWriter, outcome model.TransactionResult) model.Receipt {
	var state model.ExecutionResult
	state.SetPublicationComplete(model.PublicationComplete{Outcome: outcome})
	return ocReceipt(s, state)
}

func ocPending(s *ocWriter) model.Receipt {
	var state model.ExecutionResult
	state.SetPending(model.Pending{})
	return ocReceipt(s, state)
}

func ocReadComplete(s *ocWriter) model.Receipt {
	var state model.ExecutionResult
	state.SetReadComplete(model.ReadComplete{
		Snapshot: modelID(s.t, model.ParseSnapshotID, s.intent.GetBase().GetSnapshotId()), Result: ocRef(s.t, s.result),
	})
	return ocReceipt(s, state)
}

// ocDiff describes how got differs from want; a receipt never carries rows or read tables here.
func ocDiff(got, want model.Receipt) string {
	switch {
	case got.Results.Len() != 0 || got.ReadTables.Len() != 0:
		return fmt.Sprintf("got %d result batches and %d read tables, want none", got.Results.Len(), got.ReadTables.Len())
	case got.Transaction != want.Transaction || got.Attempt != want.Attempt || got.Principal != want.Principal ||
		got.State != want.State || got.Expired != want.Expired:
		return fmt.Sprintf("got receipt %+v, want %+v", got, want)
	}
	return ""
}

func TestLookup(t *testing.T) {
	t.Parallel()
	// administer is the principal that looks up another's key in a row that sets it.
	type administer struct {
		allow, unavailable bool
	}
	tests := []struct {
		name string
		// setup returns the attempt looked up, by w's principal unless the row administers.
		setup       func(w *ocWriter) *ocWriter
		outcomeOnly bool
		administer  *administer
		// forget looks up with a credential the access layer no longer knows.
		forget bool
		key    func(s *ocWriter) string
		// want is nil when the error returns no receipt.
		want func(s *ocWriter) model.Receipt
		// quiet requires no puts and no lease acquisitions.
		quiet    bool
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Success: outcome only returns an acknowledged commit's verified outcome",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				return w
			},
			outcomeOnly: true,
			want:        func(s *ocWriter) model.Receipt { return ocPublished(s, s.committedResult()) },
			quiet:       true,
		},
		{
			name: "Error: asking for rows returns the verified commit with an unsupported row replay",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				return w
			},
			want:    func(s *ocWriter) model.Receipt { return ocPublished(s, s.committedResult()) },
			quiet:   true,
			wantErr: true, wantType: errors.TypeUnsupportedOperation, perm: rcPermanent,
		},
		{
			name: "Success: outcome only stays available after the execution deadline",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				w.e.fb.clock.Advance(10 * time.Minute)
				return w
			},
			outcomeOnly: true,
			want:        func(s *ocWriter) model.Receipt { return ocPublished(s, s.committedResult()) },
			quiet:       true,
		},
		{
			name: "Success: a result that has certainly expired returns the expired verified receipt",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Minute), nil)
				w.e.fb.clock.Advance(3 * time.Minute)
				return w
			},
			want: func(s *ocWriter) model.Receipt {
				r := ocPublished(s, s.committedResult())
				r.Expired = true
				return r
			},
			quiet: true,
		},
		{
			name: "Error: a result whose expiry is inside the server time interval is not expired",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now(), nil)
				return w
			},
			want:    func(s *ocWriter) model.Receipt { return ocPublished(s, s.committedResult()) },
			quiet:   true,
			wantErr: true, wantType: errors.TypeUnsupportedOperation, perm: rcPermanent,
		},
		{
			name: "Success: outcome only returns a commit visible before its status is terminal",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.publish()
				return w
			},
			outcomeOnly: true,
			want:        func(s *ocWriter) model.Receipt { return ocPublished(s, s.committedResult()) },
			quiet:       true,
		},
		{
			name: "Error: asking for rows of a visible commit under a successor returns it with an unsupported row replay",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.publish()
				w.other(w.snapshotRef())
				return w
			},
			want:    func(s *ocWriter) model.Receipt { return ocPublished(s, s.committedResult()) },
			quiet:   true,
			wantErr: true, wantType: errors.TypeUnsupportedOperation, perm: rcPermanent,
		},
		{
			name: "Success: a live reservation without a visible commit is pending",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				return w
			},
			want:  ocPending,
			quiet: true,
		},
		{
			name: "Success: a lapsed reservation is fenced as definitively uncommitted",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.lapse()
				return w
			},
			want: func(s *ocWriter) model.Receipt {
				var out model.TransactionResult
				out.SetUncommitted(model.Uncommitted{Reason: pb.ErrorKind(errors.TypeTemporaryUnavailable)})
				return ocPublished(s, out)
			},
		},
		{
			name: "Success: a lapsed reservation behind a competing publication is conflicted",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.other(w.intent.GetBase())
				w.lapse()
				return w
			},
			want: func(s *ocWriter) model.Receipt {
				var out model.TransactionResult
				out.SetConflicted(model.Conflicted{Current: ocCurrentID(s)})
				return ocPublished(s, out)
			},
		},
		{
			name: "Success: outcome only returns a durable read's verified completion",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.completed(r.intent.GetBase(), w.e.fb.clock.Now().Add(time.Hour))
				return r
			},
			outcomeOnly: true,
			want:        ocReadComplete,
			quiet:       true,
		},
		{
			name: "Error: asking for a durable read's rows returns its completion with an unsupported row replay",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.completed(r.intent.GetBase(), w.e.fb.clock.Now().Add(time.Hour))
				return r
			},
			want:    ocReadComplete,
			quiet:   true,
			wantErr: true, wantType: errors.TypeUnsupportedOperation, perm: rcPermanent,
		},
		{
			name:  "Success: a durable read that is not terminal is pending",
			setup: (*ocWriter).read,
			want:  ocPending,
			quiet: true,
		},
		{
			name: "Success: an administrator looks up another principal's verified outcome",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				return w
			},
			outcomeOnly: true,
			administer:  &administer{allow: true},
			want:        func(s *ocWriter) model.Receipt { return ocPublished(s, s.committedResult()) },
			quiet:       true,
		},
		{
			name: "Error: a principal that may not administer another learns nothing of its outcome",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				return w
			},
			outcomeOnly: true,
			administer:  &administer{},
			quiet:       true,
			wantErr:     true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			name: "Error: an unavailable administer policy stays retryable",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				return w
			},
			outcomeOnly: true,
			administer:  &administer{allow: true, unavailable: true},
			quiet:       true,
			wantErr:     true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name: "Error: a credential that proves no principal reads no transaction",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				return w
			},
			outcomeOnly: true,
			forget:      true,
			quiet:       true,
			wantErr:     true, wantType: errors.TypeUnauthenticated, perm: rcPermanent,
		},
		{
			name:    "Error: an unknown key is not found",
			setup:   func(w *ocWriter) *ocWriter { return w },
			key:     func(*ocWriter) string { return "oc-unknown" },
			quiet:   true,
			wantErr: true, wantType: errors.TypeNotFound, perm: rcRetryable,
		},
		{
			name: "Error: a capability naming another proposal digest returns no receipt in either mode",
			setup: func(w *ocWriter) *ocWriter {
				w.plant(func(_ *storage.StatusRecord, a *storage.AttemptStatus) {
					a.Phase, a.MayPublish, a.Capability = storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, true, w.capability()
					a.Capability.ProposalDigest = sha([]byte("another proposal"))
				})
				w.publish()
				return w
			},
			quiet:   true,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: an acknowledged commit whose proposal is missing returns no outcome",
			setup: func(w *ocWriter) *ocWriter {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
				w.e.fb.remove(w.proposal.Rel)
				return w
			},
			outcomeOnly: true,
			quiet:       true,
			wantErr:     true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a read completion rooted at a missing snapshot returns no completion",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				root := *r.intent.GetBase()
				root.SnapshotId = "00000000-0000-4000-8000-0000000000c0"
				root.Location = strings.Replace(root.GetLocation(), r.intent.GetBase().GetSnapshotId(), root.SnapshotId, 1)
				root.Sequence = 0
				r.completed(&root, w.e.fb.clock.Now().Add(time.Hour))
				return r
			},
			outcomeOnly: true,
			quiet:       true,
			wantErr:     true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		s := test.setup(w)
		args := catalog.LookupArgs{
			Credential: w.e.access.credential(s.principal), Key: s.cmd.Key(), OutcomeOnly: test.outcomeOnly,
		}
		if test.key != nil {
			args.Key = test.key(s)
		}
		var admin model.Principal
		if test.administer != nil {
			admin = newTestPrincipal()
			if test.administer.allow {
				w.e.access.policy.allow(admin, "administer")
			}
			if test.administer.unavailable {
				w.e.access.policy.unavailable(1)
			}
			args.Credential, args.Principal = w.e.access.credential(admin), s.principal
		}
		if test.forget {
			w.e.access.forget(args.Credential)
		}
		mark, calls, planted := len(w.e.fb.events()), len(w.e.access.calls()), chActual(w.e.fb)-s.admitted

		got, err := w.p.s.Lookup(t.Context(), args)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestLookup(%s): %s", test.name, msg)
			continue
		}
		var want model.Receipt
		if test.want != nil {
			want = test.want(s)
		}
		if msg := ocDiff(got, want); msg != "" {
			t.Errorf("TestLookup(%s): %s", test.name, msg)
		}

		j := ocSince(w.e, mark)
		authenticated, administered := 0, 0
		for _, c := range w.e.access.calls()[calls:] {
			switch c.Op {
			case "authenticate":
				authenticated++
			case "administer":
				administered++
				if c.Principal != admin || c.Target != s.principal {
					t.Errorf("TestLookup(%s): administer check of %v over %v, want %v over %v", test.name, c.Principal, c.Target, admin, s.principal)
				}
			default:
				t.Errorf("TestLookup(%s): made a %q access check", test.name, c.Op)
			}
		}
		if authenticated != 1 {
			t.Errorf("TestLookup(%s): authenticated %d times, want once", test.name, authenticated)
		}
		wantAdmin := 0
		if test.administer != nil {
			wantAdmin = 1
		}
		if administered != wantAdmin {
			t.Errorf("TestLookup(%s): made %d administer checks, want %d", test.name, administered, wantAdmin)
		}
		if n := j.count(fakeGet, func(r fakeRequest) bool { return strings.HasSuffix(r.Name, "/result.pb") }); n != 0 {
			t.Errorf("TestLookup(%s): read a stored result %d times", test.name, n)
		}
		if test.forget {
			if n := j.count(fakeGet, func(r fakeRequest) bool { return strings.HasPrefix(r.Name, w.e.fb.base+"transactions/") }); n != 0 {
				t.Errorf("TestLookup(%s): an unauthenticated lookup read %d transaction records", test.name, n)
			}
		}
		if test.quiet {
			if n, m := j.count(fakePut, nil), j.count(fakeAcquire, nil); n != 0 || m != 0 {
				t.Errorf("TestLookup(%s): sent %d puts and %d acquisitions, want none", test.name, n, m)
			}
		}
		for _, msg := range ocAudit(w, j, planted) {
			t.Errorf("TestLookup(%s): %s", test.name, msg)
		}
	}
}
