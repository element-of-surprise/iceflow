package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/client"
	sm "github.com/lni/dragonboat/v3/statemachine"
)

var (
	controller = model.Principal{Provider: "entra", TenantID: "33333333-3333-4333-8333-333333333333", SubjectID: "44444444-4444-4444-8444-444444444444"}
	stranger   = edit(controller, func(p *model.Principal) { p.SubjectID = "55555555-5555-4555-8555-555555555555" })
	proof2     = edit(proof1, func(r *model.ObjectRef) { r.Location = "az://account/container/generations/2.pb" })
	// later is a same-generation child of d1 that keeps its owners, a commit after which d1 is no longer current.
	later = snap(catalogAt(7, before))
	// stepAt is the first step's publication deadline; each later step of a schedule asks for a later one.
	stepAt = time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)

	conflicted    = outcome(func(r *model.TransactionResult) { r.SetConflicted(model.Conflicted{Current: snapshotID(9)}) })
	indeterminate = outcome(func(r *model.TransactionResult) { r.SetIndeterminate(model.Indeterminate{}) })
)

// pubStep is one step of a publisher schedule: arrange sets up its faults, and args edits its arguments.
type pubStep struct {
	arrange func(*fakeCatalog, *fakeHost)
	args    func(*stepArgs)
	want    stepResult
	wantErr bool
	// state is the ownership state the step leaves.
	state func(*testing.T) *machine
}

// TestStep exercises single-shot publication schedules, including a shard whose state disagrees with its route.
func TestStep(t *testing.T) {
	t.Parallel()

	lost := errors.E(t.Context(), errors.CatStorage, errors.TypeTemporaryUnavailable, errors.New("the reply was lost"))
	tests := []struct {
		name       string
		at         func(*testing.T) *machine
		generation model.GenerationID
		call       call
		steps      []pubStep
		// proposals and publishes count every SyncPropose and PublishOwnership call of the schedule.
		proposals, publishes int
	}{
		{
			name:      "Success: plans, publishes and activates",
			at:        active,
			steps:     []pubStep{{want: stepActivated, state: activated}},
			proposals: 2, publishes: 1,
		},
		{
			name:  "Success: nothing to change",
			at:    activated,
			steps: []pubStep{{arrange: committed(pub), want: stepUnchanged, state: activated}},
		},
		{
			name:      "Success: an identity without an attempt is published",
			at:        pending,
			steps:     []pubStep{{arrange: looking(found(attempted(0, nil))), want: stepActivated, state: activated}},
			proposals: 1, publishes: 1,
		},
		{
			name: "Error: an unallocated identity belonging to another principal cannot start publication",
			at:   pending,
			steps: []pubStep{{arrange: looking(found(func(key string) model.Receipt {
				r := attempted(0, nil)(key)
				r.Principal = stranger
				return r
			})), wantErr: true, state: pending}},
		},
		{
			name: "Error: an unallocated identity with a terminal outcome cannot start publication",
			at:   pending, steps: []pubStep{{arrange: looking(found(attempted(0, &uncommitted))), wantErr: true, state: pending}},
		},
		{
			name: "Error: publication returns a different transaction than the identity looked up",
			at:   pending,
			steps: []pubStep{{arrange: looking(found(func(key string) model.Receipt {
				return attempted(0, nil)(key + "/other")
			})), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name: "Success: the next step publishes a proposal applied with an error",
			at:   active,
			steps: []pubStep{
				{arrange: responding(appliedWith(dragonboat.ErrTimeout)), wantErr: true, state: pending},
				{want: stepActivated, state: activated},
			},
			proposals: 2, publishes: 1,
		},
		{
			name: "Success: a lost publication reply is looked up and activates from that publication after later data",
			at:   active,
			steps: []pubStep{
				{arrange: answeredBy(committing(nil, lost)), wantErr: true, state: pending},
				{arrange: committed(d2), want: stepActivated, state: activated},
			},
			proposals: 2, publishes: 1,
		},
		{
			name: "Success: the next step activates after a failed activation proposal",
			at:   pending,
			steps: []pubStep{
				{arrange: responding(failing(dragonboat.ErrTimeout)), wantErr: true, state: pending},
				{want: stepActivated, state: activated},
			},
			proposals: 2, publishes: 1,
		},
		{
			name: "Success: the next step finds an activation applied with an error",
			at:   pending,
			steps: []pubStep{
				{arrange: responding(appliedWith(dragonboat.ErrTimeout)), wantErr: true, state: activated},
				{want: stepUnchanged, state: activated},
			},
			proposals: 1, publishes: 1,
		},
		{
			name: "Success: an allocated pending attempt is only looked up",
			at:   pending,
			steps: []pubStep{
				{arrange: answeredBy(answering(attempted(soleAttempt, nil))), want: stepPending, state: pending},
				{want: stepPending, state: pending},
			},
			publishes: 1,
		},
		{
			name:      "Success: an indeterminate outcome leaves the proposal pending",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(answering(attempted(soleAttempt, &indeterminate))), want: stepPending, state: pending}},
			publishes: 1,
		},
		{
			name:      "Success: a conflicted outcome rejects the proposal",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(answering(attempted(soleAttempt, &conflicted))), want: stepRejected, state: rejected}},
			proposals: 1, publishes: 1,
		},
		{
			name: "Success: a publication on a basis no longer current fails, a later step's lookup rejects it, and the next plans afresh",
			at:   pending,
			steps: []pubStep{
				{arrange: committed(later), wantErr: true, state: pending},
				{want: stepRejected, state: rejected},
				{want: stepActivated, state: refreshed},
			},
			proposals: 3, publishes: 2,
		},
		{
			name: "Success: an uncommitted outcome rejects the proposal, and a later step plans a fresh revision",
			at:   active,
			steps: []pubStep{
				{arrange: answeredBy(answering(attempted(soleAttempt, &uncommitted))), want: stepRejected, state: rejected},
				{want: stepActivated, state: reactivated},
			},
			proposals: 4, publishes: 2,
		},
		{
			name:  "Error: ownership is not active",
			at:    inactive,
			steps: []pubStep{{wantErr: true, state: inactive}},
		},
		{
			name:       "Error: shard returns state from another generation",
			at:         active,
			generation: generation2,
			steps:      []pubStep{{wantErr: true, state: active}},
		},
		{
			name:  "Error: a canceled context",
			at:    active,
			call:  canceled,
			steps: []pubStep{{wantErr: true, state: active}},
		},
		{
			name:  "Error: a context canceled once the state is read stops before any proposal",
			at:    active,
			call:  canceling,
			steps: []pubStep{{wantErr: true, state: active}},
		},
		{
			name:  "Error: a credential without a scheme",
			at:    pending,
			steps: []pubStep{{args: func(a *stepArgs) { a.Credential.Scheme = "" }, wantErr: true, state: pending}},
		},
		{
			name:  "Error: no deadline",
			at:    pending,
			steps: []pubStep{{args: func(a *stepArgs) { a.Deadline = time.Time{} }, wantErr: true, state: pending}},
		},
		{
			name:  "Error: a credential without a token proposes nothing",
			at:    active,
			steps: []pubStep{{args: func(a *stepArgs) { a.Credential.Token = "" }, wantErr: true, state: active}},
		},
		{
			name:  "Error: a deadline no protobuf timestamp holds proposes nothing",
			at:    active,
			steps: []pubStep{{args: func(a *stepArgs) { a.Deadline = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) }, wantErr: true, state: active}},
		},
		{
			name:      "Error: a failed proposal is not published",
			at:        active,
			steps:     []pubStep{{arrange: responding(failing(dragonboat.ErrTimeout)), wantErr: true, state: active}},
			proposals: 1,
		},
		{
			name:  "Error: the anchor is not in the catalog's ancestry",
			at:    active,
			steps: []pubStep{{arrange: func(f *fakeCatalog, _ *fakeHost) { delete(f.chain, s0.GetID()) }, wantErr: true, state: active}},
		},
		{
			name: "Error: the catalog's snapshot with the anchor's ID is not the anchor",
			at:   active,
			steps: []pubStep{{
				arrange: func(f *fakeCatalog, _ *fakeHost) { f.chain[s0.GetID()] = snap(catalogAt(5, after)) }, wantErr: true, state: active,
			}},
		},
		{
			name:  "Error: the current catalog changes while its lineage is read",
			at:    active,
			steps: []pubStep{{arrange: func(f *fakeCatalog, _ *fakeHost) { f.during = func() { f.etag++ } }, wantErr: true, state: active}},
		},
		{
			name: "Error: a failed lookup is not published",
			at:   pending,
			steps: []pubStep{{arrange: looking(func(ctx context.Context, _ string) (model.Receipt, error) {
				return model.Receipt{}, errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, errors.New("lookup failed"))
			}), wantErr: true, state: pending}},
		},
		{
			name:      "Error: the publication is of another transaction",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(committing(func(s *model.CatalogSnapshot) { s.Transaction = transactionOf("another") }, nil)), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name:      "Error: the publication is of another attempt",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(committing(func(s *model.CatalogSnapshot) { s.Attempt = 2 }, nil)), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name:      "Error: the publication is not at the outcome's sequence",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(committing(func(s *model.CatalogSnapshot) { s.Sequence++ }, nil)), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name: "Error: the publication has other owners",
			at:   pending,
			steps: []pubStep{{
				arrange: answeredBy(committing(func(s *model.CatalogSnapshot) {
					s.Tables = catalogAt(7, set(after, table(3), grant(memberA, 4))).Tables
				}, nil)),
				wantErr: true, state: pending,
			}},
			publishes: 1,
		},
		{
			name: "Error: the publication is not on the basis",
			at:   pending,
			steps: []pubStep{{
				arrange: answeredBy(committing(func(s *model.CatalogSnapshot) { s.ParentID, s.Parent = s0.GetID(), record(s0.GetID()) }, nil)),
				wantErr: true, state: pending,
			}},
			publishes: 1,
		},
		{
			name:      "Error: the publication has another generation record",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(committing(func(s *model.CatalogSnapshot) { s.GenerationProof = proof2 }, nil)), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name: "Error: the committed publication is not in the catalog's ancestry",
			at:   pending,
			steps: []pubStep{{
				arrange: answeredBy(answering(attempted(soleAttempt, ptr(committedAt(pub))))), wantErr: true, state: pending,
			}},
			publishes: 1,
		},
		{
			name: "Error: the committed outcome names no snapshot",
			at:   pending,
			steps: []pubStep{{
				arrange: answeredBy(answering(attempted(soleAttempt, ptr(outcome(func(r *model.TransactionResult) { r.SetCommitted(model.Committed{}) }))))),
				wantErr: true, state: pending,
			}},
			publishes: 1,
		},
		{
			name:      "Error: an uncommitted outcome of another attempt does not reject",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(answering(attempted(2, &uncommitted))), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name: "Error: an uncommitted outcome of another principal does not reject",
			at:   pending,
			steps: []pubStep{{arrange: answeredBy(answering(func(key string) model.Receipt {
				r := attempted(soleAttempt, &uncommitted)(key)
				r.Principal = stranger
				return r
			})), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name: "Error: an uncommitted outcome of a non-canonical transaction does not reject",
			at:   pending,
			steps: []pubStep{{arrange: answeredBy(answering(func(key string) model.Receipt {
				r := attempted(soleAttempt, &uncommitted)(key)
				r.Transaction = model.TransactionID(strings.ToUpper(string(r.Transaction)))
				return r
			})), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name:      "Error: a pending receipt of no attempt does not leave the proposal quietly pending",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(answering(attempted(0, nil))), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name:  "Error: a pending receipt of another attempt does not leave the proposal quietly pending",
			at:    pending,
			steps: []pubStep{{arrange: looking(found(attempted(2, nil))), wantErr: true, state: pending}},
		},
		{
			name: "Error: a receipt of the one attempt without an execution state does not leave the proposal quietly pending",
			at:   pending,
			steps: []pubStep{{arrange: answeredBy(answering(func(key string) model.Receipt {
				return model.Receipt{Transaction: transactionOf(key), Attempt: soleAttempt, Principal: controller}
			})), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name:      "Error: a complete publication without an outcome does not leave the proposal quietly pending",
			at:        pending,
			steps:     []pubStep{{arrange: answeredBy(answering(attempted(soleAttempt, &model.TransactionResult{}))), wantErr: true, state: pending}},
			publishes: 1,
		},
		{
			name: "Error: a committed publication is not activated once the catalog is in a successor generation",
			at:   active,
			steps: []pubStep{
				{arrange: answeredBy(committing(nil, lost)), wantErr: true, state: pending},
				{arrange: regenerated(generation2, proof2), wantErr: true, state: pending},
			},
			proposals: 1, publishes: 1,
		},
		{
			name: "Error: an uncommitted publication is not rejected once the catalog is in a successor generation",
			at:   pending,
			steps: []pubStep{{arrange: func(f *fakeCatalog, h *fakeHost) {
				regenerated(generation2, proof2)(f, h)
				f.lookup = found(attempted(soleAttempt, &uncommitted))
			}, wantErr: true, state: pending}},
		},
		{
			name:  "Error: a pending proposal is not published on a catalog with another generation record",
			at:    pending,
			steps: []pubStep{{arrange: regenerated(generation1, proof2), wantErr: true, state: pending}},
		},
		{
			name:  "Error: a head older than the proposal basis cannot resolve the proposal",
			at:    pending,
			steps: []pubStep{{arrange: committed(s0), wantErr: true, state: pending}},
		},
		{
			name: "Error: a direct child names the basis but references a different record",
			at:   pending,
			steps: []pubStep{{arrange: committed(snap(edit(catalogAt(7, before), func(s *model.CatalogSnapshot) {
				s.Parent = record(snapshotID(99))
			}))), wantErr: true, state: pending}},
		},
		{
			name: "Error: an indirect child names another parent at the pending basis record's location",
			at:   pending,
			steps: []pubStep{{arrange: committed(snap(edit(catalogAt(8, before), func(s *model.CatalogSnapshot) {
				s.Parent.Location = record(d1.GetID()).Location
			}))), wantErr: true, state: pending}},
		},
		{
			name:  "Error: a wildcard ETag cannot identify the reconciliation head",
			at:    pending,
			steps: []pubStep{{arrange: func(f *fakeCatalog, _ *fakeHost) { f.badTag = "*" }, wantErr: true, state: pending}},
		},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: adapterOf(t, test.at(t))}
		f := catalogOf(s0, d1)
		generation := generation1
		if !test.generation.IsZero() {
			generation = test.generation
		}
		r, err := newRaftClient(t.Context(), h, hostShard, generation)
		if err != nil {
			t.Fatal(test.name, err)
		}
		c := publisherOf(t, generation, f, r)
		failed := false
		for i, s := range test.steps {
			f.publish, f.lookup, f.during, h.respond = nil, nil, nil, nil
			if s.arrange != nil {
				s.arrange(f, h)
			}
			args := stepArgs{
				Credential: auth.Credential{Scheme: "Bearer", Token: fmt.Sprintf("token-%d", i)}, Deadline: stepAt.Add(time.Duration(i) * time.Hour), Members: toB,
			}
			if s.args != nil {
				s.args(&args)
			}
			ctx, cancel := contextOf(t, test.call)
			h.prepare(test.call, cancel)
			got, err := c.step(ctx, args)
			cancel()
			switch {
			case (err != nil) != s.wantErr:
				t.Errorf("TestStep(%s): step %d: got err == %v, wantErr == %t", test.name, i, err, s.wantErr)
				failed = true
			case got != s.want:
				t.Errorf("TestStep(%s): step %d: got %d, want %d", test.name, i, got, s.want)
				failed = true
			}
			if got, want := stateOf(h.adapter.machine), stateOf(s.state(t)); got != want {
				t.Errorf("TestStep(%s): step %d: got state %s, want %s", test.name, i, got, want)
				failed = true
			}
			if failed {
				break
			}
		}
		if failed {
			continue
		}
		if h.proposals != test.proposals || f.publishes != test.publishes {
			t.Errorf("TestStep(%s): got %d proposals and %d publications, want %d and %d", test.name, h.proposals, f.publishes,
				test.proposals, test.publishes)
		}
		if f.republished || h.misrouted {
			t.Errorf("TestStep(%s): republished an allocated attempt %t, misrouted %t", test.name, f.republished, h.misrouted)
		}
	}
}

// TestReconcileCancellation checks the boundaries between state observation, catalog reads, publication and resolution.
// Cancellation may suppress a new send but must not undo an already recorded commit or cause it to be published twice.
func TestReconcileCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, stop   string
		calls, sends int
		want         stepResult
	}{
		{"Success: existing pending attempt needs no send", "", 2, 0, stepPending},
		{"Error: canceled shard read does not start catalog reconciliation", "shard", 0, 0, stepUnknown},
		{"Error: canceled inactive shard read is not an ownership refusal", "inactive", 0, 0, stepUnknown},
		{"Error: canceled generation check does not look up an attempt", "current", 1, 0, stepUnknown},
		{"Error: missing identity arrives with cancellation", "missing", 2, 0, stepUnknown},
		{"Error: allocated pending receipt arrives with cancellation", "pending", 2, 0, stepUnknown},
		{"Error: successful publication arrives with cancellation", "commit", 3, 1, stepUnknown},
		{"Error: contradictory publication snapshot arrives with cancellation", "snapshot", 4, 1, stepUnknown},
	} {
		state := pending
		if test.stop == "inactive" {
			state = inactive
		}
		h := &fakeHost{adapter: adapterOf(t, state(t))}
		f := catalogOf(s0, d1)
		c := publisherOf(t, generation1, f, clientOf(t, h))
		ctx, cancel := contextOf(t, dated)
		switch test.stop {
		case "shard", "inactive":
			h.prepare(canceling, cancel)
		case "current":
			f.afterCurrent = cancel
		}
		var saved model.ImCatalogSnapshot
		if test.stop == "commit" {
			f.publish = func(ctx context.Context, f *fakeCatalog, a catalog.OwnershipArgs) (model.Receipt, error) {
				r, err := committing(nil, nil)(ctx, f, a)
				cancel()
				return r, err
			}
		} else if test.stop == "snapshot" {
			f.publish = committing(nil, nil)
			f.during = func() {
				saved = f.chain[f.current]
				f.chain[f.current] = s0
				cancel()
			}
		} else {
			f.lookup = func(ctx context.Context, key string) (model.Receipt, error) {
				if test.stop != "" {
					cancel()
				}
				if test.stop == "missing" {
					return model.Receipt{}, errors.E(ctx, errors.CatRequest, errors.TypeNotFound, errors.New("no transaction"))
				}
				return attempted(soleAttempt, nil)(key), nil
			}
		}
		args := stepArgs{Credential: auth.Credential{Scheme: "Bearer", Token: "fixture"}, Deadline: stepAt, Members: toB}
		got, err := c.step(ctx, args)
		cancel()
		if got != test.want || (err != nil) != (test.stop != "") || err != nil && !errors.Is(err, context.Canceled) ||
			f.calls != test.calls || f.publishes != test.sends || h.proposals != 0 {
			t.Fatalf("%s: step %v, catalog calls %d, sends %d, proposals %d: %v", test.name, got, f.calls, f.publishes, h.proposals, err)
		}
		if test.stop == "snapshot" {
			f.chain[f.current], f.during = saved, nil
		}
		if test.stop == "commit" || test.stop == "snapshot" {
			ctx, cancel := contextOf(t, dated)
			got, err := c.step(ctx, args)
			cancel()
			if got != stepActivated || err != nil || f.publishes != 1 || h.proposals != 1 {
				t.Fatalf("fresh resolution: step %v, publications %d, proposals %d: %v", got, f.publishes, h.proposals, err)
			}
		}
	}
}

// TestStepConcurrent runs publishers of one generation concurrently, as racing replicas do, against one shard
// and one catalog. Some may fail on state that changed under them; none may manufacture a second revision or
// publication.
func TestStepConcurrent(t *testing.T) {
	t.Parallel()

	const publishers = 8
	h := &lockedHost{adapter: adapterOf(t, active(t))}
	f := catalogOf(s0, d1)
	results := make([]stepResult, publishers)
	errs := make([]error, publishers)
	g := context.Pool(t.Context()).Group()
	for i := range publishers {
		c := publisherOf(t, generation1, f, lockedClient(t, h))
		g.Go(t.Context(), func(context.Context) error {
			ctx, cancel := contextOf(t, dated)
			defer cancel()
			results[i], errs[i] = c.step(ctx, stepArgs{
				Credential: auth.Credential{Scheme: "Bearer", Token: fmt.Sprintf("token-%d", i)}, Deadline: stepAt.Add(time.Duration(i) * time.Minute), Members: toB,
			})
			return nil
		})
	}
	if err := g.Wait(t.Context()); err != nil {
		t.Fatalf("TestStepConcurrent: %v", err)
	}
	activations := 0
	for i, r := range results {
		switch {
		case errs[i] != nil:
		case r == stepActivated:
			activations++
		case r != stepUnchanged:
			t.Errorf("TestStepConcurrent: publisher %d: got %d, want an activation or no change", i, r)
		}
	}
	if activations == 0 {
		t.Errorf("TestStepConcurrent: got no activation, errors %v", errs)
	}

	ctx, cancel := contextOf(t, dated)
	defer cancel()
	got, err := publisherOf(t, generation1, f, lockedClient(t, h)).step(ctx, stepArgs{
		Credential: auth.Credential{Scheme: "Bearer", Token: "token"}, Deadline: stepAt, Members: toB,
	})
	if err != nil || got != stepUnchanged {
		t.Errorf("TestStepConcurrent: the settling step: got %d, %v, want no change", got, err)
	}
	if got, want := stateOf(h.adapter.machine), stateOf(activated(t)); got != want {
		t.Errorf("TestStepConcurrent: got state %s, want %s", got, want)
	}
	if f.attempts != 1 {
		t.Errorf("TestStepConcurrent: got %d allocated attempts, want 1", f.attempts)
	}
}

// TestNewPublisher checks the publisher's constructor refusals without contacting either dependency.
func TestNewPublisher(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		edit    func(*publisherArgs)
		wantErr bool
	}{
		{name: "Success: every dependency"},
		{name: "Error: the nil generation", edit: func(a *publisherArgs) { a.Generation = model.GenerationID{} }, wantErr: true},
		{name: "Error: no principal", edit: func(a *publisherArgs) { a.Principal = model.Principal{} }, wantErr: true},
		{name: "Error: a malformed principal", edit: func(a *publisherArgs) { a.Principal.TenantID = "not-a-uuid" }, wantErr: true},
		{name: "Error: no catalog", edit: func(a *publisherArgs) { a.Catalog = nil }, wantErr: true},
		{name: "Error: typed nil catalog", edit: func(a *publisherArgs) { a.Catalog = (*catalog.Store)(nil) }, wantErr: true},
		{name: "Error: no raft client", edit: func(a *publisherArgs) { a.Raft = nil }, wantErr: true},
		{name: "Error: typed nil raft host", edit: func(a *publisherArgs) { a.Raft.host = (*fakeHost)(nil) }, wantErr: true},
		{name: "Error: no routed shard", edit: func(a *publisherArgs) { a.Raft.shard = 0 }, wantErr: true},
		{name: "Error: client routes another generation", edit: func(a *publisherArgs) { a.Generation = generation2 }, wantErr: true},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: adapterOf(t, active(t))}
		f := catalogOf(s0, d1)
		args := publisherArgs{Generation: generation1, Principal: controller, Catalog: f, Raft: clientOf(t, h)}
		if test.edit != nil {
			test.edit(&args)
		}
		c, err := newPublisher(t.Context(), args)
		if (err != nil) != test.wantErr || (c == nil) != test.wantErr {
			t.Errorf("TestNewPublisher(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if h.reads != 0 || h.proposals != 0 || f.calls != 0 {
			t.Errorf("TestNewPublisher(%s): called a dependency", test.name)
		}
	}
}

// reactivated returns a machine whose retried proposal pub activated.
func reactivated(t *testing.T) *machine {
	m := retrying(t)
	if err := m.activatePending(t.Context(), retried(t), pub); err != nil {
		t.Fatalf("activatePending: %v", err)
	}
	return m
}

// refreshed returns a rejected machine whose proposal, planned afresh on later, activated its publication.
func refreshed(t *testing.T) *machine {
	m := rejected(t)
	p := planOn(t, rejected(t), later, toB)
	if err := m.propose(t.Context(), p); err != nil {
		t.Fatalf("propose: %v", err)
	}
	if err := m.activatePending(t.Context(), p, snap(catalogAt(8, after))); err != nil {
		t.Fatalf("activatePending: %v", err)
	}
	return m
}

// publisherOf returns a publisher of generation with the controller principal over f and r.
func publisherOf(t *testing.T, generation model.GenerationID, f *fakeCatalog, r *raftClient) *publisher {
	c, err := newPublisher(t.Context(), publisherArgs{Generation: generation, Principal: controller, Catalog: f, Raft: r})
	if err != nil {
		t.Fatalf("newPublisher: %v", err)
	}
	return c
}

// lockedClient returns a client of h for hostShard in generation 1.
func lockedClient(t *testing.T, h *lockedHost) *raftClient {
	c, err := newRaftClient(t.Context(), h, hostShard, generation1)
	if err != nil {
		t.Fatalf("newRaftClient: %v", err)
	}
	return c
}

// lockedHost is a raftHost over a real adapter that serializes its calls, as a shard applies its entries in order,
// so that concurrent clients may share it.
type lockedHost struct {
	mu      sync.Mutex
	adapter *stateMachine
}

// GetNoOPSession implements raftHost.
func (h *lockedHost) GetNoOPSession(shard uint64) *client.Session {
	return &client.Session{ClusterID: shard, SeriesID: client.NoOPSeriesID}
}

// SyncPropose implements raftHost.
func (h *lockedHost) SyncPropose(_ context.Context, _ *client.Session, cmd []byte) (sm.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.adapter.Update(cmd)
}

// SyncRead implements raftHost.
func (h *lockedHost) SyncRead(_ context.Context, _ uint64, query any) (any, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.adapter.Lookup(query)
}

// publishFunc answers a PublishOwnership of a key without an allocated attempt.
type publishFunc func(context.Context, *fakeCatalog, catalog.OwnershipArgs) (model.Receipt, error)

// fakeCatalog is an ownershipCatalog over an in-memory chain of authenticated snapshots, every one of which At finds
// as if it were an ancestor of the current one. The current pointer's ETag changes with every new current snapshot,
// and its reference to the snapshot's record carries a runtime size, which persisted references do not.
// Lookup answers with lookup, or else with the receipt kept for its key or NotFound. PublishOwnership of a key whose
// receipt has an attempt returns that receipt, as the Store's guard does, and records that it was asked; otherwise it
// answers with publish, or, when publish is nil, with committing's answer. Calls are serialized, so concurrent
// publishers may share it.
type fakeCatalog struct {
	mu      sync.Mutex
	chain   map[model.SnapshotID]model.ImCatalogSnapshot
	current model.SnapshotID
	etag    int
	badTag  blob.ETag
	// omitSizes models a reader without the optional observed object lengths.
	omitSizes bool
	receipts  map[string]model.Receipt
	publish   publishFunc
	lookup    func(context.Context, string) (model.Receipt, error)
	// during runs during every At.
	during func()
	// afterCurrent runs before a successful Current returns its view.
	afterCurrent func()

	calls, publishes, attempts int
	// republished is set by a PublishOwnership of a key whose receipt has an attempt.
	republished bool
}

var _ ownershipCatalog = (*fakeCatalog)(nil)

// catalogOf returns a catalog whose chain is snapshots, the last of them current.
func catalogOf(snapshots ...model.ImCatalogSnapshot) *fakeCatalog {
	f := &fakeCatalog{chain: map[model.SnapshotID]model.ImCatalogSnapshot{}, receipts: map[string]model.Receipt{}}
	for _, s := range snapshots {
		f.add(s)
	}
	return f
}

// add makes s the current snapshot.
func (f *fakeCatalog) add(s model.ImCatalogSnapshot) {
	f.chain[s.GetID()], f.current = s, s.GetID()
	f.etag++
}

// enter counts a call, which fails as the Store's does once ctx is done.
func (f *fakeCatalog) enter(ctx context.Context) error {
	f.calls++
	if err := ctx.Err(); err != nil {
		return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
	}
	return nil
}

// Current implements ownershipCatalog.
func (f *fakeCatalog) Current(ctx context.Context) (catalog.View, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx); err != nil {
		return catalog.View{}, err
	}
	v := viewOf(f.chain[f.current])
	v.Pointer.Snapshot.Size, v.ETag = 512, blob.ETag(fmt.Sprintf(`"%d"`, f.etag))
	if f.omitSizes {
		v.Pointer.Snapshot.Size, v.Pointer.GenerationProof.Size = 0, 0
	}
	if f.badTag != "" {
		v.ETag = f.badTag
	}
	if f.afterCurrent != nil {
		f.afterCurrent()
	}
	return v, nil
}

// At implements ownershipCatalog.
func (f *fakeCatalog) At(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx); err != nil {
		return model.ImCatalogSnapshot{}, err
	}
	if f.during != nil {
		f.during()
	}
	s, ok := f.chain[id]
	if !ok {
		return model.ImCatalogSnapshot{}, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, fmt.Errorf("snapshot %s is not an ancestor", id))
	}
	return s, nil
}

// Lookup implements ownershipCatalog.
func (f *fakeCatalog) Lookup(ctx context.Context, args catalog.LookupArgs) (model.Receipt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx); err != nil {
		return model.Receipt{}, err
	}
	if f.lookup != nil {
		return f.lookup(ctx, args.Key)
	}
	r, ok := f.receipts[args.Key]
	if !ok {
		return model.Receipt{}, errors.E(ctx, errors.CatRequest, errors.TypeNotFound, errors.New("no transaction has the key"))
	}
	return r, nil
}

// PublishOwnership implements ownershipCatalog.
func (f *fakeCatalog) PublishOwnership(ctx context.Context, args catalog.OwnershipArgs) (model.Receipt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx); err != nil {
		return model.Receipt{}, err
	}
	f.publishes++
	if r, ok := f.receipts[args.Key]; ok && r.Attempt != 0 {
		f.republished = true
		return r, nil
	}
	publish := f.publish
	if publish == nil {
		publish = committing(nil, nil)
	}
	return publish(ctx, f, args)
}

// committing returns a publish answer that allocates the one attempt and commits the owners on exactly the current
// basis. edit edits the published snapshot. It keeps the receipt, and returns it or, when lost is set, only lost. On
// any other basis it fails the attempt as the Store does: it keeps the Uncommitted receipt that only a later Lookup
// finds, and returns only a permanent PreconditionFailed error.
func committing(edit func(*model.CatalogSnapshot), lost error) publishFunc {
	return func(ctx context.Context, f *fakeCatalog, args catalog.OwnershipArgs) (model.Receipt, error) {
		f.attempts++
		basis, ok := f.chain[args.Basis]
		if !ok || args.Basis != f.current || refOf(args.BasisRecord) != record(args.Basis) || args.Generation != basis.GetGeneration() {
			f.receipts[args.Key] = attempted(soleAttempt, &uncommitted)(args.Key)
			return model.Receipt{}, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed,
				errors.Join(fmt.Errorf("the current catalog is not the exact basis snapshot %s", args.Basis), errors.ErrPermanent))
		}
		next := owned{}
		for _, t := range basis.GetTables().All() {
			next[t.GetID()] = t.GetOwner()
		}
		for id, o := range args.Owners.All() {
			next[id] = o
		}
		s := catalogAt(basis.GetSequence()+1, next)
		result := committedAt(snap(s))
		s.Transaction, s.Attempt = transactionOf(args.Key), soleAttempt
		if edit != nil {
			edit(&s)
		}
		f.add(snap(s))
		r := attempted(soleAttempt, &result)(args.Key)
		f.receipts[args.Key] = r
		return r, lost
	}
}

// answering returns a publish answer that keeps and returns receipt's receipt of the key, committing nothing.
func answering(receipt func(key string) model.Receipt) publishFunc {
	return func(_ context.Context, f *fakeCatalog, args catalog.OwnershipArgs) (model.Receipt, error) {
		r := receipt(args.Key)
		if r.Attempt != 0 {
			f.attempts++
		}
		f.receipts[args.Key] = r
		return r, nil
	}
}

// attempted returns the controller's receipt of attempt of a key's transaction with outcome, or Pending when outcome
// is nil.
func attempted(attempt model.AttemptID, outcome *model.TransactionResult) func(key string) model.Receipt {
	return func(key string) model.Receipt {
		r := model.Receipt{Transaction: transactionOf(key), Attempt: attempt, Principal: controller}
		if outcome == nil {
			r.State.SetPending(model.Pending{})
			return r
		}
		r.State.SetPublicationComplete(model.PublicationComplete{Outcome: *outcome})
		return r
	}
}

// found returns a lookup answer of receipt's receipt of the key.
func found(receipt func(key string) model.Receipt) func(context.Context, string) (model.Receipt, error) {
	return func(_ context.Context, key string) (model.Receipt, error) { return receipt(key), nil }
}

// committedAt returns the Committed outcome that published s.
func committedAt(s model.ImCatalogSnapshot) model.TransactionResult {
	return outcome(func(r *model.TransactionResult) {
		r.SetCommitted(model.Committed{Snapshot: s.GetID(), Sequence: s.GetSequence()})
	})
}

// transactionOf returns the transaction ID of a key, canonical lowercase SHA-256 hex as the catalog's are.
func transactionOf(key string) model.TransactionID {
	sum := sha256.Sum256([]byte(key))
	return model.TransactionID(hex.EncodeToString(sum[:]))
}

// committed returns an arrangement that commits s as the current snapshot.
func committed(s model.ImCatalogSnapshot) func(*fakeCatalog, *fakeHost) {
	return func(f *fakeCatalog, _ *fakeHost) { f.add(s) }
}

// regenerated returns an arrangement that commits a child of the current snapshot in generation with the generation
// record proof, its tables owned by the same processes in that generation.
func regenerated(generation model.GenerationID, proof model.ObjectRef) func(*fakeCatalog, *fakeHost) {
	return func(f *fakeCatalog, _ *fakeHost) {
		s := f.chain[f.current]
		owners := owned{}
		for _, t := range s.GetTables().All() {
			o := t.GetOwner()
			o.Generation = generation
			owners[t.GetID()] = o
		}
		next := catalogAt(s.GetSequence()+1, owners)
		next.Generation, next.GenerationProof = generation, proof
		f.add(snap(next))
	}
}

// answeredBy returns an arrangement that answers PublishOwnership with publish.
func answeredBy(publish publishFunc) func(*fakeCatalog, *fakeHost) {
	return func(f *fakeCatalog, _ *fakeHost) { f.publish = publish }
}

// looking returns an arrangement that answers Lookup with lookup.
func looking(lookup func(context.Context, string) (model.Receipt, error)) func(*fakeCatalog, *fakeHost) {
	return func(f *fakeCatalog, _ *fakeHost) { f.lookup = lookup }
}

// responding returns an arrangement that answers SyncPropose with respond.
func responding(respond func(*stateMachine, []byte) (sm.Result, error)) func(*fakeCatalog, *fakeHost) {
	return func(_ *fakeCatalog, h *fakeHost) { h.respond = respond }
}

// ptr returns a pointer to a copy of v.
func ptr[T any](v T) *T {
	return &v
}
