package cluster

import (
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/lni/dragonboat/v3"
	sm "github.com/lni/dragonboat/v3/statemachine"
)

// catalogFailure is the error a [fakeActivations] answer fails a catalog check with.
var catalogFailure = errors.New("the catalog's activation check failed")

// TestNewActivator constructs [activator]s of valid and invalid [activatorArgs] and checks that construction neither
// checks the catalog nor calls the host.
func TestNewActivator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		expected catalog.ActivationArgs
		// generation is the generation the raft client routes.
		generation model.GenerationID
		noCatalog  bool
		nilCatalog bool
		noRaft     bool
		editRaft   func(*raftClient)
		wantErr    bool
	}{
		{name: "Success: an expected activation, a catalog and a client of its generation", expected: expecting(s0), generation: generation1},
		{
			name:       "Success: an all-zero proof digest is a digest, not absence",
			expected:   edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Proof.Digest = model.Digest{} }),
			generation: generation1,
		},
		{
			name:       "Error: the nil generation",
			expected:   edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Generation = model.GenerationID{} }),
			generation: generation1,
			wantErr:    true,
		},
		{
			name:       "Error: the nil activation snapshot",
			expected:   edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Snapshot = model.SnapshotID{} }),
			generation: generation1,
			wantErr:    true,
		},
		{
			name:       "Error: a generation record without a location",
			expected:   edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Proof.Location = "" }),
			generation: generation1,
			wantErr:    true,
		},
		{name: "Error: no catalog", expected: expecting(s0), generation: generation1, noCatalog: true, wantErr: true},
		{name: "Error: typed nil catalog", expected: expecting(s0), generation: generation1, nilCatalog: true, wantErr: true},
		{name: "Error: no raft client", expected: expecting(s0), generation: generation1, noRaft: true, wantErr: true},
		{name: "Error: client has generation but shard zero", expected: expecting(s0), generation: generation1,
			editRaft: func(r *raftClient) { r.shard = 0 }, wantErr: true},
		{name: "Error: a raft client of another generation", expected: expecting(s0), generation: generation2, wantErr: true},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: newAdapter(t)}
		r, err := newRaftClient(t.Context(), h, hostShard, test.generation)
		if err != nil {
			t.Fatalf("TestNewActivator(%s): newRaftClient: %v", test.name, err)
		}
		f := &fakeActivations{}
		args := activatorArgs{Expected: test.expected, Catalog: f, Raft: r}
		if test.noCatalog {
			args.Catalog = nil
		} else if test.nilCatalog {
			args.Catalog = (*catalog.Store)(nil)
		}
		if test.noRaft {
			args.Raft = nil
		}
		if test.editRaft != nil {
			test.editRaft(args.Raft)
		}
		a, err := newActivator(t.Context(), args)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNewActivator(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case (a == nil) != test.wantErr:
			t.Errorf("TestNewActivator(%s): got activator %+v with err %v", test.name, a, err)
		}
		if len(f.asked) != 0 || h.sessions != 0 || h.proposals != 0 || h.reads != 0 {
			t.Errorf("TestNewActivator(%s): made %d checks and called the host %d, %d and %d times, want never", test.name, len(f.asked),
				h.sessions, h.proposals, h.reads)
		}
	}
}

// TestActivation steps an [activator] over a [fakeActivations] catalog and the real [raftClient] and [stateMachine]
// through [fakeHost], whose adapter holds a stage of generation 1. It checks whether the step errs, its checks, shard
// reads and proposals, the arguments of every check, and the complete state the adapter ends with, which an error never
// rolls back. Cancellation at either catalog observation discards a successful answer but not a catalog error.
func TestActivation(t *testing.T) {
	t.Parallel()

	moved := snap(catalogAt(5, after))
	tests := []struct {
		name string
		// at is the stage the host's adapter holds.
		at       func(*testing.T) *machine
		expected catalog.ActivationArgs
		// answers are the catalog's answers to the step's checks in order, followed by the later step's when retry is
		// set.
		answers []activationAnswer
		// call is how the test calls the step, and cancelAt, when positive, the check once whose answer the caller
		// cancels.
		call     call
		cancelAt int
		// cancelProposal ends the context with the acknowledgement of an actually applied proposal.
		cancelProposal bool
		// serve is the host's read answer, the adapter's Lookup when nil, and respond its proposal answer, the
		// adapter's Update when nil.
		serve   func(*testing.T) (any, error)
		respond func(*stateMachine, []byte) (sm.Result, error)
		// raced is a command another caller's proposal applies to the adapter just after the step's read is served.
		raced func(*testing.T) []byte
		// checks, reads and proposals are how many catalog checks, shard reads and proposals the step makes.
		checks, reads, proposals int
		// want is the stage the adapter holds after the step.
		want func(*testing.T) *machine
		// retry is set when a later step, with the host's default answers, must succeed with two more checks, one
		// more read and no proposal, leaving the adapter at want.
		retry   bool
		wantErr bool
		cause   error
	}{
		{
			name:     "Success: an inactive shard activates from the catalog's activation of a recovered generation",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0, s0),
			checks:   2, reads: 1, proposals: 1,
			want: active,
		},
		{
			name:     "Success: an inactive shard activates from an empty genesis",
			at:       inactive,
			expected: expecting(genesis),
			answers:  answersOf(genesis, genesis),
			checks:   2, reads: 1, proposals: 1,
			want: activeFrom(genesis),
		},
		{
			name:     "Success: an expected generation record's size is not part of its identity",
			at:       inactive,
			expected: edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Proof.Size = 20 }),
			answers:  answersOf(s0, s0),
			checks:   2, reads: 1, proposals: 1,
			want: active,
		},
		{
			name:     "Success: a shard active from exactly the activation is not proposed to, and the catalog is checked twice",
			at:       active,
			expected: expecting(s0),
			answers:  answersOf(s0, s0),
			checks:   2, reads: 1,
			want: active,
		},
		{
			name:     "Success: a shard active from exactly the activation keeps its pending proposal and revision high-water mark",
			at:       retrying,
			expected: expecting(s0),
			answers:  answersOf(s0, s0),
			checks:   2, reads: 1,
			want: retrying,
		},
		{
			name:     "Success: the same activation applied by another caller after the read applies again as a no-op",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0, s0),
			raced:    encode(activating(s0)),
			checks:   2, reads: 1, proposals: 1,
			want: active,
		},
		{
			name:     "Error: the lost reply of an applied proposal fails the step, and a later step proposes nothing",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0, s0, s0),
			respond:  appliedWith(dragonboat.ErrTimeout),
			checks:   1, reads: 1, proposals: 1,
			want:    active,
			retry:   true,
			wantErr: true,
		},
		{
			name:     "Error: the catalog's failure ends the step before any shard request",
			at:       inactive,
			expected: expecting(s0),
			answers:  []activationAnswer{{err: catalogFailure}},
			checks:   1,
			want:     inactive,
			wantErr:  true,
		},
		{
			name:     "Error: the catalog's activation by another snapshot is refused before any shard request",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(d1),
			checks:   1,
			want:     inactive,
			wantErr:  true,
		},
		{
			name:     "Error: the catalog's activation under another generation record is refused before any shard request",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(snap(edit(catalogAt(5, before), func(s *model.CatalogSnapshot) { s.GenerationProof = proof2 }))),
			checks:   1,
			want:     inactive,
			wantErr:  true,
		},
		{
			name:     "Error: the catalog's activation in another generation is refused before any shard request",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(snap(edit(catalogAt(5, owned{}), func(s *model.CatalogSnapshot) { s.Generation = generation2 }))),
			checks:   1,
			want:     inactive,
			wantErr:  true,
		},
		{
			name:     "Error: an all-zero expected digest is compared, not taken as absent",
			at:       inactive,
			expected: edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Proof.Digest = model.Digest{} }),
			answers:  answersOf(s0),
			checks:   1,
			want:     inactive,
			wantErr:  true,
		},
		{
			name:     "Error: the catalog's activation with a malformed owner is refused before any shard request",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(snap(catalogAt(5, set(before, table(4), edit(grant(memberA, 0), func(o *model.Owner) { o.ReplicaID = 0 }))))),
			checks:   1,
			want:     inactive,
			wantErr:  true,
		},
		{
			name:     "Error: a failed shard read proposes nothing",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0),
			serve:    served(nil, dragonboat.ErrClusterNotReady),
			checks:   1, reads: 1,
			want:    inactive,
			wantErr: true,
		},
		{
			name:     "Error: a shard active from a later snapshot is refused and not rolled back",
			at:       activeFrom(d1),
			expected: expecting(s0),
			answers:  answersOf(s0),
			checks:   1, reads: 1,
			want:    activeFrom(d1),
			wantErr: true,
		},
		{
			name:     "Error: a shard whose proposal activated is refused and not rolled back",
			at:       activated,
			expected: expecting(s0),
			answers:  answersOf(s0),
			checks:   1, reads: 1,
			want:    activated,
			wantErr: true,
		},
		{
			name:     "Error: a shard active from the activation with other owners is refused",
			at:       active,
			expected: expecting(s0),
			answers:  answersOf(moved),
			checks:   1, reads: 1,
			want:    active,
			wantErr: true,
		},
		{
			name:     "Error: another activation applied by another caller after the read refuses the proposal",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0),
			raced:    encode(activating(d1)),
			checks:   1, reads: 1, proposals: 1,
			want:    activeFrom(d1),
			wantErr: true,
		},
		{
			name:     "Error: a context canceled as the read answers proposes nothing",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0),
			call:     canceling,
			checks:   1, reads: 1,
			want:    inactive,
			wantErr: true,
		},
		{
			name:     "Error: the second check's failure after the activation applied leaves the shard active",
			at:       inactive,
			expected: expecting(s0),
			answers:  append(answersOf(s0), activationAnswer{err: catalogFailure}),
			checks:   2, reads: 1, proposals: 1,
			want:    active,
			wantErr: true,
		},
		{
			name: "Error: canceled exact active read starts no second catalog check", at: active, expected: expecting(s0),
			answers: answersOf(s0), call: canceling, checks: 1, reads: 1, want: active, wantErr: true, cause: context.Canceled,
		},
		{
			name: "Error: canceled read of changed owners is not a permanent conflict", at: active, expected: expecting(s0),
			answers: answersOf(moved), call: canceling, checks: 1, reads: 1, want: active, wantErr: true, cause: context.Canceled,
		},
		{
			name: "Error: canceled acknowledgement leaves activation for a fresh step", at: inactive, expected: expecting(s0),
			answers: answersOf(s0, s0, s0), cancelProposal: true, checks: 1, reads: 1, proposals: 1,
			want: active, retry: true, wantErr: true, cause: context.Canceled,
		},
		{
			name:     "Error: the second check's failure of an already active shard",
			at:       active,
			expected: expecting(s0),
			answers:  append(answersOf(s0), activationAnswer{err: catalogFailure}),
			checks:   2, reads: 1,
			want:    active,
			wantErr: true,
		},
		{
			name:     "Error: a second check whose activation has other owners leaves the shard active",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0, moved),
			checks:   2, reads: 1, proposals: 1,
			want:    active,
			wantErr: true,
		},
		{
			name:     "Error: canceled first observation does not classify another snapshot as an activation conflict",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(d1),
			cancelAt: 1, checks: 1, want: inactive, wantErr: true, cause: context.Canceled,
		},
		{
			name:     "Error: cancellation does not mask the catalog's actual failure",
			at:       inactive,
			expected: expecting(s0),
			answers:  []activationAnswer{{err: catalogFailure}},
			cancelAt: 1, checks: 1, want: inactive, wantErr: true, cause: catalogFailure,
		},
		{
			name:     "Error: a context canceled once the second check answers fails the step and leaves the shard active",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0, s0),
			cancelAt: 2,
			checks:   2, reads: 1, proposals: 1,
			want:    active,
			wantErr: true,
		},
		{
			name:     "Error: canceled second observation discards changed owners without undoing the proposal",
			at:       inactive,
			expected: expecting(s0),
			answers:  answersOf(s0, moved),
			cancelAt: 2, checks: 2, reads: 1, proposals: 1, want: active, wantErr: true, cause: context.Canceled,
		},
		{
			name: "Error: a call without a deadline makes no request", at: inactive, expected: expecting(s0), call: undated,
			want: inactive, wantErr: true,
		},
		{name: "Error: a canceled call makes no request", at: inactive, expected: expecting(s0), call: canceled, want: inactive, wantErr: true},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: adapterOf(t, test.at(t)), respond: test.respond}
		if test.serve != nil {
			h.serve = func() (any, error) { return test.serve(t) }
		}
		if test.raced != nil {
			cmd := test.raced(t)
			h.during = func() {
				if cmd == nil {
					return
				}
				if _, err := h.adapter.Update(cmd); err != nil {
					t.Fatalf("TestActivation(%s): the raced command: %v", test.name, err)
				}
				cmd = nil
			}
		}
		ctx, cancel := contextOf(t, test.call)
		h.prepare(test.call, cancel)
		if test.cancelProposal {
			h.respond = func(s *stateMachine, cmd []byte) (sm.Result, error) {
				r, err := s.Update(cmd)
				cancel()
				return r, err
			}
		}
		f := &fakeActivations{answers: test.answers, cancelAt: test.cancelAt, cancel: cancel}
		a := activatorOf(t, test.expected, f, clientOf(t, h))

		err := a.step(ctx)
		cancel()
		if (err != nil) != test.wantErr {
			t.Errorf("TestActivation(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if test.cause != nil && !errors.Is(err, test.cause) {
			t.Errorf("TestActivation(%s): got %v, want cause %v", test.name, err, test.cause)
		}
		if len(f.asked) != test.checks || h.reads != test.reads || h.proposals != test.proposals || h.misrouted {
			t.Errorf("TestActivation(%s): made %d checks, %d reads and %d proposals (misrouted %t), want %d, %d and %d", test.name,
				len(f.asked), h.reads, h.proposals, h.misrouted, test.checks, test.reads, test.proposals)
		}
		want := stateOf(test.want(t))
		if got := stateOf(h.adapter.machine); got != want {
			t.Errorf("TestActivation(%s): the adapter holds %s, want %s", test.name, got, want)
		}

		if test.retry {
			h.respond, h.during = nil, nil
			ctx, cancel := contextOf(t, dated)
			h.prepare(dated, cancel)
			f.cancelAt = 0
			err := a.step(ctx)
			cancel()
			if err != nil || len(f.asked) != test.checks+2 || h.reads != test.reads+1 || h.proposals != test.proposals {
				t.Errorf("TestActivation(%s): the later step: got err %v after %d checks, %d reads and %d proposals in all, "+
					"want none after %d, %d and %d", test.name, err, len(f.asked), h.reads, h.proposals, test.checks+2, test.reads+1,
					test.proposals)
			}
			if got := stateOf(h.adapter.machine); got != want {
				t.Errorf("TestActivation(%s): after the later step the adapter holds %s, want %s", test.name, got, want)
			}
		}
		for i, args := range f.asked {
			if args != test.expected {
				t.Errorf("TestActivation(%s): check %d asked for %+v, want %+v", test.name, i+1, args, test.expected)
			}
		}
	}
}

// expecting returns the activation that s, the snapshot that activated its generation, is expected to be: s's
// generation, the reference to its generation record and s's ID.
func expecting(s model.ImCatalogSnapshot) catalog.ActivationArgs {
	return catalog.ActivationArgs{Generation: s.GetGeneration(), Proof: s.GetGenerationProof(), Snapshot: s.GetID()}
}

// activatorOf returns an [activator] of expected over c and r.
func activatorOf(t *testing.T, expected catalog.ActivationArgs, c activationCatalog, r *raftClient) *activator {
	a, err := newActivator(t.Context(), activatorArgs{Expected: expected, Catalog: c, Raft: r})
	if err != nil {
		t.Fatalf("newActivator: %v", err)
	}
	return a
}

// activationAnswer is one answer of a [fakeActivations]: the activation snapshot it returns, or its error.
type activationAnswer struct {
	snapshot model.ImCatalogSnapshot
	err      error
}

// answersOf returns answers that return snapshots in turn.
func answersOf(snapshots ...model.ImCatalogSnapshot) []activationAnswer {
	answers := make([]activationAnswer, 0, len(snapshots))
	for _, s := range snapshots {
		answers = append(answers, activationAnswer{snapshot: s})
	}
	return answers
}

// fakeActivations is an [activationCatalog] whose nth [fakeActivations.CheckActivation] records its args and returns
// its nth answer whatever its context; a call past its last answer fails. Once the call numbered cancelAt answers, it
// calls cancel, as a caller canceling just as that answer arrives. It holds no catalog state, reads no catalog and
// verifies nothing, so it stands for the catalog's answers, not for [catalog.Store.CheckActivation]'s checks. It is not
// safe for concurrent use.
type fakeActivations struct {
	answers  []activationAnswer
	asked    []catalog.ActivationArgs
	cancelAt int
	cancel   context.CancelFunc
}

// CheckActivation implements [activationCatalog].
func (f *fakeActivations) CheckActivation(_ context.Context, args catalog.ActivationArgs) (model.ImCatalogSnapshot, error) {
	f.asked = append(f.asked, args)
	n := len(f.asked)
	if n == f.cancelAt {
		f.cancel()
	}
	if n > len(f.answers) {
		return model.ImCatalogSnapshot{}, errors.New("fakeActivations: no answer is left")
	}
	return f.answers[n-1].snapshot, f.answers[n-1].err
}
