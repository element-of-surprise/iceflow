package catalog_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/maintenance"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/values/immutable"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// refusedResultListing delegates everything except the second discovery listing to the real catalog Store.
type refusedResultListing struct {
	catalog.Repository
	refusal error
}

// DiscoverResultPayloads refuses without returning any observations.
func (r refusedResultListing) DiscoverResultPayloads(context.Context, int) (immutable.Slice[model.ObjectRef], error) {
	return immutable.Slice[model.ObjectRef]{}, r.refusal
}

// interruptedListing cancels at either listing or repeats a nomination and counts fence dispatches.
type interruptedListing struct {
	catalog.Repository
	cancel    context.CancelFunc
	atResults bool
	across    bool
	first     model.ObjectRef
	results   int
	fences    int
}

// DiscoverManagedOutputs cancels after discovery or selects its first observation for repetition.
func (s *interruptedListing) DiscoverManagedOutputs(ctx context.Context, n int) (immutable.Slice[model.ObjectRef], error) {
	refs, err := s.Repository.DiscoverManagedOutputs(ctx, n)
	if s.cancel != nil {
		if !s.atResults {
			s.cancel()
		}
		return refs, err
	}
	if err != nil || refs.Len() == 0 {
		return refs, err
	}
	if s.across {
		s.first = refs.Get(0)
		return refs, nil
	}
	return immutable.NewSlice(append(refs.Copy(), refs.Get(0))), nil
}

// TestMaintenanceSweepRepeatedListing checks that duplicate locations within or across inventories never reach fencing.
func TestMaintenanceSweepRepeatedListing(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	e.expire(p)
	for _, test := range []struct {
		name        string
		across      bool
		wantResults int
	}{
		{"Error: repeated managed nomination", false, 0},
		{"Error: result inventory reuses a managed location with another digest", true, 1},
	} {
		s := &interruptedListing{Repository: p.s, across: test.across}
		err := sweepFixture(t, e, s).Sweep(t.Context())
		if fakeTypeOf(err) != errors.TypeCorruptMetadata || s.results != test.wantResults || s.fences != 0 || !e.exists(e.orphan) {
			t.Fatalf("%s: result dispatches=%d fences=%d err=%v", test.name, s.results, s.fences, err)
		}
		if seals, err := p.s.SealedDeletions(t.Context()); err != nil || seals.Len() != 0 {
			t.Fatalf("%s: invalid inventory left %d seals: %v", test.name, seals.Len(), err)
		}
	}
}

// DiscoverResultPayloads can repeat a managed location or cancel while returning an excessive inventory.
func (s *interruptedListing) DiscoverResultPayloads(ctx context.Context, n int) (immutable.Slice[model.ObjectRef], error) {
	s.results++
	if s.atResults {
		s.cancel()
		return immutable.NewSlice(make([]model.ObjectRef, n+1)), nil
	}
	refs, err := s.Repository.DiscoverResultPayloads(ctx, n)
	if !s.across || err != nil {
		return refs, err
	}
	ref := s.first
	ref.Digest[0] ^= 1
	return immutable.NewSlice(append(refs.Copy(), ref)), nil
}

// FenceDeletion counts calls before delegating, independently of whether storage records a seal.
func (s *interruptedListing) FenceDeletion(ctx context.Context, refs immutable.Slice[model.ObjectRef]) (catalog.DeletionFence, error) {
	s.fences++
	return s.Repository.FenceDeletion(ctx, refs)
}

// TestMaintenanceSweepCanceledListing checks that a successful answer at cancellation is discarded before
// the next listing, inventory-size validation or fence dispatch.
func TestMaintenanceSweepCanceledListing(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	e.expire(p)
	for _, test := range []struct {
		name        string
		atResults   bool
		wantResults int
	}{
		{"Error: canceled at managed listing", false, 0},
		{"Error: canceled at oversized result listing", true, 1},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		s := &interruptedListing{Repository: p.s, cancel: cancel, atResults: test.atResults}
		err := sweepFixture(t, e, s).Sweep(ctx)
		cancel()
		if !errors.Is(err, context.Canceled) || s.results != test.wantResults || s.fences != 0 || !e.exists(e.orphan) {
			t.Fatalf("%s: result dispatches=%d fences=%d err=%v", test.name, s.results, s.fences, err)
		}
		if seals, err := p.s.SealedDeletions(t.Context()); err != nil || seals.Len() != 0 {
			t.Fatalf("%s: interrupted listing left %d seals: %v", test.name, seals.Len(), err)
		}
	}
}

// interruptedSeal interrupts the caller immediately after the delegated catalog positively confirms its seal.
type interruptedSeal struct {
	catalog.Repository
	cancel      context.CancelFunc
	refusal     error
	completions int
}

// FenceDeletion returns the real seal, with either caller cancellation or an error alongside the handle.
func (s *interruptedSeal) FenceDeletion(ctx context.Context, refs immutable.Slice[model.ObjectRef]) (catalog.DeletionFence, error) {
	fence, err := s.Repository.FenceDeletion(ctx, refs)
	if err != nil {
		return catalog.DeletionFence{}, err
	}
	if s.cancel != nil {
		s.cancel()
	}
	return fence, s.refusal
}

// CompleteDeletion records even an attempted dispatch with an already canceled context.
func (s *interruptedSeal) CompleteDeletion(ctx context.Context, f catalog.DeletionFence) error {
	s.completions++
	return s.Repository.CompleteDeletion(ctx, f)
}

// sweepFixture constructs a caller-driven maintenance manager; Compact and Expire are not invoked.
func sweepFixture(t *testing.T, e *ggEnv, repo catalog.Repository) *maintenance.Manager {
	t.Helper()
	return sweepInterval(t, e, repo, time.Minute)
}

// sweepInterval constructs a fixture manager with the specified cadence between periodic passes.
func sweepInterval(t *testing.T, e *ggEnv, repo catalog.Repository, interval time.Duration) *maintenance.Manager {
	t.Helper()
	m, err := maintenance.New(t.Context(), maintenance.NewArgs{Store: e.fb.client("sweep-"+uuid.New().String(), 1), Catalog: repo,
		Tables: &tableio.Manager{}, Transactions: &transaction.Coordinator{}, Interval: interval,
		OrphanGrace: time.Minute, History: time.Hour, Results: time.Hour, IcebergAge: time.Hour, IcebergCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// periodicFixture delegates to the actual catalog. The third pass either fails discovery with the preceding
// fence's idle result, adds an independent failure or returns seal evidence alongside a genuine idle refusal.
type periodicFixture struct {
	catalog.Repository
	fences      int
	failListing bool
	evidence    *catalog.DeletionFence
	idle, stop  error
}

// DiscoverManagedOutputs can return the exact idle error from the wrong operation.
func (s *periodicFixture) DiscoverManagedOutputs(ctx context.Context, n int) (immutable.Slice[model.ObjectRef], error) {
	if s.failListing && s.fences == 2 {
		s.stop = s.idle
		return immutable.Slice[model.ObjectRef]{}, s.stop
	}
	return s.Repository.DiscoverManagedOutputs(ctx, n)
}

// FenceDeletion retains the second pass's actual idle refusal and can return a contradictory third answer.
func (s *periodicFixture) FenceDeletion(ctx context.Context, refs immutable.Slice[model.ObjectRef]) (catalog.DeletionFence, error) {
	s.fences++
	f, err := s.Repository.FenceDeletion(ctx, refs)
	switch s.fences {
	case 2:
		s.idle = err
	case 3:
		if s.evidence != nil {
			s.stop = err
			return *s.evidence, err
		}
		s.stop = errors.Join(err, errors.New("independent fence failure"))
		return f, s.stop
	case 4:
		return catalog.DeletionFence{}, errors.New("unexpected fourth fence")
	}
	return f, err
}

// TestMaintenancePeriodic exercises a collectible pass, an idle pass and a terminal refusal. A genuine idle
// error outside fencing, alongside another error or accompanied by seal evidence must not trigger another pass.
func TestMaintenancePeriodic(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		listing  bool
		evidence *catalog.DeletionFence
	}{
		{name: "Error: independent fence failure"},
		{name: "Error: idle outside fencing", listing: true},
		{name: "Error: idle with seal ID", evidence: &catalog.DeletionFence{ID: uuid.New().String()}},
		{name: "Error: idle with seal digest", evidence: &catalog.DeletionFence{Digest: model.Digest{1}}},
		{name: "Error: idle with candidate", evidence: &catalog.DeletionFence{Objects: immutable.NewSlice([]model.ObjectRef{{Location: "candidate"}})}},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		f := &periodicFixture{Repository: p.s, failListing: test.listing, evidence: test.evidence}
		m := sweepInterval(t, e, f, time.Millisecond)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		err := m.RunPeriodic(ctx)
		cancel()
		want := 3
		if test.listing {
			want = 2
		}
		if err == nil || !errors.Is(err, f.stop) || f.fences != want || !catalog.NoCollectible(f.idle) || e.exists(e.orphan) {
			t.Fatalf("%s: wrong pass outcome, fences=%d idle=%v err=%v", test.name, f.fences, f.idle, err)
		}
		if !test.listing && catalog.NoCollectible(err) {
			t.Fatal(test.name, "contradictory or compound failure treated as idle")
		}
		if test.evidence != nil && (fakeTypeOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent)) {
			t.Fatal(test.name, "contradictory seal not reported as corruption", err)
		}
	}
}

// TestMaintenanceSweepInterrupted checks that a confirmed seal survives interruption before completion and
// can be finished from the registry alone. Neither a canceled call nor a handle returned with an error may delete.
func TestMaintenanceSweepInterrupted(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		cancel bool
	}{
		{"Success: recover after caller cancellation following a confirmed seal", true},
		{"Success: recover without trusting a handle returned alongside an error", false},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		ctx, cancel := context.WithCancel(t.Context())
		s := &interruptedSeal{Repository: p.s}
		var want error = context.Canceled
		if test.cancel {
			s.cancel = cancel
		} else {
			want = errors.New("interrupted seal response")
			s.refusal = want
		}
		err := sweepFixture(t, e, s).Sweep(ctx)
		cancel()
		if err != want || s.completions != 0 || !e.exists(e.orphan) {
			t.Fatal(test.name, "interrupted caller dispatched completion or lost its error", err)
		}
		q := e.open()
		seals, err := q.s.SealedDeletions(t.Context())
		if err != nil || seals.Len() != 1 || !slices.Contains(seals.Get(0).Objects.Copy(), e.orphan) {
			t.Fatal(test.name, "cold store cannot recover the seal", err)
		}
		// Isolate recovery from a subsequent pass: even a failed listing cannot undo the recovered seal.
		stop := errors.New("refuse subsequent result discovery")
		err = sweepFixture(t, e, refusedResultListing{q.s, stop}).Sweep(t.Context())
		if err != stop || e.exists(e.orphan) {
			t.Fatal(test.name, "cold manager did not complete before discovery", err)
		}
		if seals, err := q.s.SealedDeletions(t.Context()); err != nil || seals.Len() != 0 {
			t.Fatal(test.name, "recovered seal still pending", err)
		}
	}
}

// TestMaintenanceSweep verifies recovery before nomination, independent result retention checks and no new seal
// after partial discovery. The manager uses the real catalog over private fixture providers, never a live account.
func TestMaintenanceSweep(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		wantErr bool
	}{
		{"Success: resume an old seal then collect other unreachable files and an expired result", false},
		{"Error: resume an old seal but refuse new work after the second listing fails", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		p, read := ggResultRead(e)
		read.complete(e, time.Minute, nil)
		read.release(e)
		other := e.store(ggDataRel("absent", strings.Repeat("a", 64), "1"))
		e.expire(p)
		if _, err := p.s.FenceDeletion(ctx, immutable.NewSlice([]model.ObjectRef{e.orphan})); err != nil {
			t.Fatal(test.name, err)
		}
		q := e.open()
		var repo catalog.Repository = q.s
		refusal := errors.New("result listing unavailable")
		if test.wantErr {
			repo = refusedResultListing{repo, refusal}
		}
		err := sweepFixture(t, e, repo).Sweep(ctx)
		if (err != nil) != test.wantErr || test.wantErr && err != refusal {
			t.Fatal(test.name, err)
		}
		if e.exists(e.orphan) || e.exists(other) != test.wantErr || e.exists(read.result) != test.wantErr {
			t.Fatal(test.name, "wrong objects after recovery and discovery")
		}
		if seals, err := q.s.SealedDeletions(ctx); err != nil || seals.Len() != 0 {
			t.Fatal(test.name, "unexpected pending seals", err)
		}
		for _, ref := range e.head {
			if !e.exists(ref) {
				t.Fatal(test.name, "lost a current object", ref)
			}
		}
	}
}

// sealInventory substitutes a repository's recovery inventory without changing the backing registry.
type sealInventory struct {
	catalog.Repository
	plans immutable.Slice[catalog.DeletionFence]
}

// SealedDeletions returns the supplied inventory, including any contradictory handles.
func (s sealInventory) SealedDeletions(context.Context) (immutable.Slice[catalog.DeletionFence], error) {
	return s.plans, nil
}

// TestMaintenanceResumeSealed refuses oversized, overlapping or malformed inventories before completing any plan,
// then recovers two genuine disjoint seals on a cold manager without sweeping the other eligible table or result.
// A second recovery sees no plan and still nominates nothing.
func TestMaintenanceResumeSealed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p, read := ggResultRead(e)
	read.complete(e, time.Minute, nil)
	read.release(e)
	tx := string(read.tx)
	target := e.store(ggDataRel("absent", tx, "1"))
	otherTarget := e.store(ggDataRel("other", tx, "1"))
	e.expire(p)
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	cut := &interruptedSeal{Repository: p.s, cancel: cancel}
	w := sweepFixture(t, e, cut)
	if next, err := w.StepTable(call, model.NewTableName("sales", "absent"), tx, 1); next != "" || err != context.Canceled {
		t.Fatal("interrupted step advanced or hid its failure", next, err)
	}
	if cut.completions != 0 || !e.exists(target) {
		t.Fatal("interrupted step dispatched completion")
	}
	q := e.open()
	plans, err := q.s.SealedDeletions(ctx)
	if err != nil || plans.Len() != 1 {
		t.Fatal("expected one recoverable seal", err)
	}
	first := plans.Get(0)
	over := make([]catalog.DeletionFence, 65)
	over[0] = first
	conflict := first
	conflict.Digest[0] ^= 1
	empty := catalog.DeletionFence{ID: uuid.New().String()}
	malformed := first
	malformed.ID = ""
	overlap := first
	overlap.ID = uuid.New().String()
	differentVersion := overlap
	objects := overlap.Objects.Copy()
	objects[0].Digest[0] ^= 1
	differentVersion.Objects = immutable.NewSlice(objects)
	for _, test := range []struct {
		name  string
		plans []catalog.DeletionFence
		want  errors.Type
	}{
		{"Error: oversized inventory", over, errors.TypeResourceExhausted},
		{"Error: repeated seal", []catalog.DeletionFence{first, first}, errors.TypeCorruptMetadata},
		{"Error: conflicting digest for same seal", []catalog.DeletionFence{first, conflict}, errors.TypeCorruptMetadata},
		{"Error: independent seals claim one location", []catalog.DeletionFence{first, overlap}, errors.TypeCorruptMetadata},
		{"Error: independent seals claim different versions at one location", []catalog.DeletionFence{first, differentVersion}, errors.TypeCorruptMetadata},
		{"Error: valid first seal followed by an empty candidate list", []catalog.DeletionFence{first, empty}, errors.TypeCorruptMetadata},
		{"Error: valid first seal followed by a malformed ID", []catalog.DeletionFence{first, malformed}, errors.TypeCorruptMetadata},
	} {
		recorder := &interruptedSeal{Repository: q.s}
		m := sweepFixture(t, e, sealInventory{recorder, immutable.NewSlice(test.plans)})
		if err := m.ResumeSealed(ctx); fakeTypeOf(err) != test.want || recorder.completions != 0 || !e.exists(target) {
			t.Fatal(test.name, recorder.completions, err)
		}
	}
	if _, err := q.s.FenceDeletion(ctx, immutable.NewSlice([]model.ObjectRef{otherTarget})); err != nil {
		t.Fatal("could not seal the disjoint recovery target", err)
	}
	cold := sweepFixture(t, e, refusedResultListing{q.s, errors.New("unexpected result discovery")})
	for range 2 {
		if err := cold.ResumeSealed(ctx); err != nil {
			t.Fatal("standalone recovery needed discovery", err)
		}
		if e.exists(target) || e.exists(otherTarget) || !e.exists(read.result) || !e.exists(e.orphan) {
			t.Fatal("standalone recovery did not delete exactly the two sealed targets")
		}
	}
	if plans, err := q.s.SealedDeletions(ctx); err != nil || plans.Len() != 0 {
		t.Fatal("resume left sealed work", err)
	}
}

// completionReply records each dispatch and can fail before delivery or replace a successful catalog reply.
type completionReply struct {
	catalog.Repository
	calls  []string
	unsent bool
	err    error
}

// CompleteDeletion returns the injected error before delegation if unsent, or after a successful completion otherwise.
func (r *completionReply) CompleteDeletion(ctx context.Context, f catalog.DeletionFence) error {
	r.calls = append(r.calls, f.ID)
	if r.unsent {
		return r.err
	}
	if err := r.Repository.CompleteDeletion(ctx, f); err != nil {
		return err
	}
	return r.err
}

// TestMaintenanceResumeLostReply stops one pass before delivery and a fresh pass after catalog completion, with
// the same caller-visible error. The reopened inventories must retain two seals and one seal respectively, and
// losing the final acknowledgment must leave no dispatch for a fresh manager and spare the unsealed neighbor.
func TestMaintenanceResumeLostReply(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	tx := strings.Repeat("a", 64)
	left := e.store(ggDataRel("left", tx, "1"))
	right := e.store(ggDataRel("right", tx, "1"))
	e.expire(p)
	targets := map[string]model.ObjectRef{}
	for _, target := range []model.ObjectRef{left, right} {
		f, err := p.s.FenceDeletion(ctx, immutable.NewSlice([]model.ObjectRef{target}))
		if err != nil {
			t.Fatal(err)
		}
		targets[f.ID] = target
	}
	failure := errors.New("completion did not return an acknowledgement")
	unsent := &completionReply{Repository: p.s, unsent: true, err: failure}
	if err := sweepFixture(t, e, unsent).ResumeSealed(ctx); err != failure || len(unsent.calls) != 1 {
		t.Fatal("expected one attempted dispatch before delivery", unsent.calls, err)
	}
	p = e.open()
	plans, err := p.s.SealedDeletions(ctx)
	if err != nil || plans.Len() != 2 || plans.Get(0).ID == plans.Get(1).ID {
		t.Fatal("expected both distinct seals after an unsent completion", plans.Len(), err)
	}
	for _, plan := range plans.All() {
		target, ok := targets[plan.ID]
		if !ok || plan.Objects.Len() != 1 || plan.Objects.Get(0) != target || !e.exists(target) {
			t.Fatal("unsent completion changed a sealed target", plan.ID)
		}
	}
	lost := &completionReply{Repository: p.s, err: failure}
	if err := sweepFixture(t, e, lost).ResumeSealed(ctx); err != lost.err || len(lost.calls) != 1 {
		t.Fatal("expected one attempted completion and its reply error", lost.calls, err)
	}
	completed, ok := targets[lost.calls[0]]
	if !ok || e.exists(completed) {
		t.Fatal("first completion did not delete its sealed target", lost.calls)
	}
	delete(targets, lost.calls[0])
	q := e.open()
	pending, err := q.s.SealedDeletions(ctx)
	if err != nil || pending.Len() != 1 {
		t.Fatal("expected one outstanding seal", pending.Len(), err)
	}
	id := pending.Get(0).ID
	remaining, ok := targets[id]
	if !ok || !e.exists(remaining) || !e.exists(e.orphan) {
		t.Fatal("recovery inventory or surviving objects disagree", id)
	}
	cold := &completionReply{Repository: q.s, err: failure}
	if err := sweepFixture(t, e, cold).ResumeSealed(ctx); err != failure || !slices.Equal(cold.calls, []string{id}) {
		t.Fatal("expected the outstanding plan's completion and its lost reply", cold.calls, err)
	}
	last := e.open()
	pending, err = last.s.SealedDeletions(ctx)
	if err != nil || pending.Len() != 0 || e.exists(remaining) || e.exists(completed) || !e.exists(e.orphan) {
		t.Fatal("lost final reply left work or deleted the unsealed neighbor", pending.Len(), err)
	}
	empty := &completionReply{Repository: last.s, unsent: true, err: failure}
	if err := sweepFixture(t, e, empty).ResumeSealed(ctx); err != nil || len(empty.calls) != 0 || !e.exists(e.orphan) {
		t.Fatal("fresh recovery dispatched after both seals were completed", empty.calls, err)
	}
}

// substitutedFence returns an existing handle instead of sealing the supplied nominations.
type substitutedFence struct {
	catalog.Repository
	fence catalog.DeletionFence
}

// FenceDeletion substitutes the fixture handle to exercise the nomination-to-completion boundary.
func (s substitutedFence) FenceDeletion(context.Context, immutable.Slice[model.ObjectRef]) (catalog.DeletionFence, error) {
	return s.fence, nil
}

// TestMaintenanceCollectPartition collects table files and result payloads independently even when their
// transaction ID is identical. A crowded partition creates no fence; neighboring eligible objects survive.
// Even a genuine handle for a neighboring partition must not be dispatched for this listing.
func TestMaintenanceCollectPartition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p, read := ggResultRead(e)
	m := sweepFixture(t, e, p.s)
	tx := string(read.tx)
	if err := m.CollectResultPartition(ctx, tx, 128); !catalog.NoCollectible(err) || !e.exists(read.result) {
		t.Fatal("live result partition bypassed or swallowed the fence refusal", err)
	}
	read.complete(e, time.Minute, nil)
	read.release(e)
	table := model.NewTableName("sales", "absent")
	file := e.store(ggDataRel("absent", tx, "1"))
	neighbor := e.store(ggDataRel("other", tx, "1"))
	ignored := e.store(ggDataRel("absent", tx, "01"))
	e.expire(p)
	seals := len(ggRegistry(t, e).GetSweeps())
	if err := m.CollectTablePartition(ctx, table, tx[:3], 1); fakeTypeOf(err) != errors.TypeResourceExhausted {
		t.Fatal("crowded table partition did not refuse", err)
	}
	if !e.exists(file) || !e.exists(read.result) || !e.exists(neighbor) || len(ggRegistry(t, e).GetSweeps()) != seals {
		t.Fatal("overflow created a seal or began physical cleanup")
	}
	other, err := p.s.FenceDeletion(ctx, immutable.NewSlice([]model.ObjectRef{neighbor}))
	if err != nil {
		t.Fatal(err)
	}
	wrongDigest, wrongSize := file, file
	wrongDigest.Digest[0] ^= 1
	wrongSize.Size++
	for _, test := range []struct {
		name, id string
		objects  []model.ObjectRef
	}{
		{"Error: genuine seal for another table", other.ID, []model.ObjectRef{neighbor}},
		{"Error: changed digest", other.ID, []model.ObjectRef{wrongDigest}},
		{"Error: changed byte length", other.ID, []model.ObjectRef{wrongSize}},
		{"Error: repeated nomination in seal", other.ID, []model.ObjectRef{file, file}},
		{"Error: successful but empty seal", other.ID, nil},
		{"Error: nominated object returned with no seal ID", "", []model.ObjectRef{file}},
	} {
		handle := other
		handle.ID = test.id
		handle.Objects = immutable.NewSlice(test.objects)
		recorder := &interruptedSeal{Repository: p.s}
		collector := sweepFixture(t, e, substitutedFence{recorder, handle})
		err := collector.CollectTablePartition(ctx, table, tx[:3], 2)
		if fakeTypeOf(err) != errors.TypeCorruptMetadata || recorder.completions != 0 || !e.exists(neighbor) || !e.exists(file) {
			t.Fatal(test.name, recorder.completions, err)
		}
	}
	if err := m.CollectTablePartition(ctx, table, tx[:3], 2); err != nil {
		t.Fatal(err)
	}
	if e.exists(file) || !e.exists(read.result) || !e.exists(neighbor) || !e.exists(ignored) {
		t.Fatal("table partition collected a result, neighboring table, or malformed attempt")
	}
	if err := m.CollectResultPartition(ctx, tx, 128); err != nil {
		t.Fatal(err)
	}
	if e.exists(read.result) || !e.exists(neighbor) || !e.exists(ignored) || !e.exists(e.orphan) {
		t.Fatal("result partition failed to collect only the expired result")
	}
}

// TestMaintenanceCollectAttempt isolates a known attempt after even its full transaction ID overflows.
// The same eligible sibling that caused overflow must remain after cleanup, and a fresh file still needs grace.
func TestMaintenanceCollectAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	tx := strings.Repeat("a", 64)
	file := e.store(ggDataRel("absent", tx, "1"))
	sibling := e.store(ggDataRel("absent", tx, "10"))
	p := e.open()
	m := sweepFixture(t, e, p.s)
	d := catalog.OutputDirectory{Table: model.NewTableName("sales", "absent"), Attempt: model.NewAttemptKey(model.TransactionID(tx), 1)}
	if err := m.CollectAttempt(ctx, d, 1); !catalog.NoCollectible(err) || !e.exists(file) {
		t.Fatal("attempt cleanup bypassed orphan grace", err)
	}
	e.expire(p)
	if next, err := m.StepTable(ctx, d.Table, tx, 1); !catalog.DiscoveryLimit(err) || next != "" {
		t.Fatal("overfull transaction advanced", next, err)
	}
	if err := m.CollectAttempt(ctx, d, 1); err != nil {
		t.Fatal(err)
	}
	if e.exists(file) || !e.exists(sibling) || !e.exists(e.orphan) {
		t.Fatal("attempt cleanup missed its file or removed a neighboring file")
	}
}

// mixedResultListing substitutes one transaction's result partition for a single attempt's result.
type mixedResultListing struct {
	catalog.Repository
}

// DiscoverAttemptResult returns both sibling payloads, within the visit budget but not the requested attempt.
func (s mixedResultListing) DiscoverAttemptResult(ctx context.Context, key model.AttemptKey, n int) (immutable.Slice[model.ObjectRef], error) {
	return s.Repository.DiscoverResultPartition(ctx, string(key.Transaction()), n)
}

// TestMaintenanceAttemptResult collects an expired result without scanning transaction control records.
// A suffix lookalike consumes listing capacity. Two individually collectible results from one listing must not be fenced.
func TestMaintenanceAttemptResult(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p, read := ggResultRead(e)
	key := model.NewAttemptKey(read.tx, 1)
	dir := "transactions/" + string(read.tx) + "/attempts/"
	sibling := e.store(dir + "10/result.pb")
	suffix := e.store(dir + "1/result.pb.save")
	m := sweepFixture(t, e, p.s)
	if err := m.CollectAttemptResult(ctx, key, 2); !catalog.NoCollectible(err) || !e.exists(read.result) {
		t.Fatal("live payload bypassed the deletion fence", err)
	}
	read.complete(e, time.Minute, nil)
	read.release(e)
	e.expire(p)
	mixed := sweepFixture(t, e, mixedResultListing{p.s})
	before := len(ggRegistry(t, e).GetSweeps())
	if err := mixed.CollectAttemptResult(ctx, key, 128); fakeTypeOf(err) != errors.TypeCorruptMetadata ||
		len(ggRegistry(t, e).GetSweeps()) != before || !e.exists(read.result) || !e.exists(sibling) {
		t.Fatal("single-attempt collection accepted multiple payloads", err)
	}
	if err := m.CollectAttemptResult(ctx, key, 1); !catalog.DiscoveryLimit(err) || !e.exists(read.result) {
		t.Fatal("suffix lookalike did not consume listing capacity", err)
	}
	if err := m.CollectAttemptResult(ctx, key, 2); err != nil {
		t.Fatal(err)
	}
	if e.exists(read.result) || !e.exists(sibling) || !e.exists(suffix) || !e.exists(e.orphan) {
		t.Fatal("attempt cleanup did not isolate the expired payload")
	}
	before = len(ggRegistry(t, e).GetSweeps())
	if err := m.CollectAttemptResult(ctx, key, 1); err != nil || len(ggRegistry(t, e).GetSweeps()) != before {
		t.Fatal("suffix without a result must not create another seal", err)
	}
}

// expandedTableListing visits one name beyond the caller's limit and can substitute observations before returning.
type expandedTableListing struct {
	catalog.Repository
	listings, fences int
	edit             func([]model.ObjectRef)
	partial          error
}

// DiscoverTablePartition returns observations under a larger visit limit, optionally attaching an overflow
// to a partial result or editing a successful listing.
func (s *expandedTableListing) DiscoverTablePartition(ctx context.Context, t model.TableName, prefix string, n int) (immutable.Slice[model.ObjectRef], error) {
	s.listings++
	refs, err := s.Repository.DiscoverTablePartition(ctx, t, prefix, n+1)
	if err == nil && s.partial != nil {
		return immutable.NewSlice(refs.Copy()[:1]), s.partial
	}
	if err != nil || s.edit == nil {
		return refs, err
	}
	copy := refs.Copy()
	s.edit(copy)
	return immutable.NewSlice(copy), nil
}

// FenceDeletion counts dispatches before delegating the actual fence.
func (s *expandedTableListing) FenceDeletion(ctx context.Context, refs immutable.Slice[model.ObjectRef]) (catalog.DeletionFence, error) {
	s.fences++
	return s.Repository.FenceDeletion(ctx, refs)
}

// TestMaintenanceNominationBound checks that invalid table or transaction components dispatch no listing, and excessive,
// malformed, partial or repeated observations neither fence nor advance. Two collectible objects can be fenced at their bound.
func TestMaintenanceNominationBound(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	table := model.NewTableName("sales", "absent")
	left := e.store(ggDataRel("absent", "90"+strings.Repeat("0", 62), "1"))
	right := e.store(ggDataRel("absent", "91"+strings.Repeat("0", 62), "1"))
	e.expire(p)
	s := &expandedTableListing{Repository: p.s}
	m := sweepFixture(t, e, s)
	if err := m.CollectTablePartition(ctx, table, "9", 0); fakeTypeOf(err) != errors.TypeInvalidArgument || s.listings != 0 {
		t.Fatal("invalid direct limit reached inventory", s.listings, err)
	}
	for _, prefix := range []string{"", "9F", strings.Repeat("a", 65)} {
		if next, err := m.StepTable(ctx, table, prefix, 1); next != "" || fakeTypeOf(err) != errors.TypeInvalidArgument || s.listings != 0 {
			t.Fatal("invalid traversal prefix reached inventory or advanced", prefix, next, s.listings, err)
		}
		if err := m.CollectTablePartition(ctx, table, prefix, 1); fakeTypeOf(err) != errors.TypeInvalidArgument || s.listings != 0 {
			t.Fatal("invalid direct transaction prefix reached inventory", prefix, s.listings, err)
		}
	}
	for _, invalid := range []model.TableName{model.NewTableName("", "absent"), model.NewTableName("sales", "other/table")} {
		if next, err := m.StepTable(ctx, invalid, "9", 1); next != "" || fakeTypeOf(err) != errors.TypeInvalidArgument || s.listings != 0 {
			t.Fatal("invalid table reached inventory or advanced", next, s.listings, err)
		}
		if err := m.CollectTablePartition(ctx, invalid, "9", 1); fakeTypeOf(err) != errors.TypeInvalidArgument || s.listings != 0 {
			t.Fatal("invalid direct table reached inventory", s.listings, err)
		}
	}
	if next, err := m.StepTable(ctx, table, "9", 4097); next != "" || fakeTypeOf(err) != errors.TypeInvalidArgument || s.listings != 0 {
		t.Fatal("invalid traversal limit reached inventory or advanced", next, s.listings, err)
	}
	if err := m.CollectTablePartition(ctx, table, "9", 1); fakeTypeOf(err) != errors.TypeResourceExhausted || s.fences != 0 {
		t.Fatal("oversized direct listing was not refused before fencing", s.fences, err)
	}
	if next, err := m.StepTable(ctx, table, "9", 1); next != "" || fakeTypeOf(err) != errors.TypeResourceExhausted || s.fences != 0 {
		t.Fatal("oversized successful step fenced or advanced", next, s.fences, err)
	}
	if !e.exists(left) || !e.exists(right) {
		t.Fatal("oversized inventory removed a candidate")
	}
	_, overflow := p.s.DiscoverTablePartition(ctx, table, "9", 1)
	if !catalog.DiscoveryLimit(overflow) {
		t.Fatal("expected actual catalog overflow", overflow)
	}
	s.partial = overflow
	if next, err := m.StepTable(ctx, table, "9", 1); next != "" || fakeTypeOf(err) != errors.TypeCorruptMetadata ||
		catalog.DiscoveryLimit(err) || !errors.Is(err, overflow) || s.fences != 0 {
		t.Fatal("overflow with partial nominations was treated as safe descent", next, s.fences, err)
	}
	s.partial = nil
	for _, test := range []struct {
		name string
		edit func([]model.ObjectRef)
	}{
		{"Error: repeated exact observation", func(r []model.ObjectRef) { r[1] = r[0] }},
		{"Error: missing location after a valid observation", func(r []model.ObjectRef) { r[1].Location = "" }},
		{"Error: negative size after a valid observation", func(r []model.ObjectRef) { r[1].Size = -1 }},
		{"Error: conflicting sizes at one location", func(r []model.ObjectRef) { r[1] = r[0]; r[1].Size++ }},
		{"Error: conflicting digests at one location", func(r []model.ObjectRef) { r[1] = r[0]; r[1].Digest[0] ^= 1 }},
	} {
		s.edit = test.edit
		next, err := m.StepTable(ctx, table, "9", 2)
		if next != "" || fakeTypeOf(err) != errors.TypeCorruptMetadata || s.fences != 0 || !e.exists(left) || !e.exists(right) {
			t.Fatal(test.name, next, s.fences, err)
		}
	}
	s.edit = nil
	if next, err := m.StepTable(ctx, table, "9", 2); err != nil || next != "a" || s.fences != 1 || e.exists(left) || e.exists(right) {
		t.Fatal("exact-bound inventory did not complete", next, s.fences, err)
	}
}

// TestMaintenancePartitionSteps checks bounded descent and successor selection without skipping either child.
// A leaf that cannot split and non-overflow failures produce no progress.
func TestMaintenancePartitionSteps(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p, read := ggResultRead(e)
	m := sweepFixture(t, e, p.s)
	tab := model.NewTableName("sales", "absent")
	a, b := "90"+strings.Repeat("0", 62), "91"+strings.Repeat("0", 62)
	left := e.store(ggDataRel("absent", a, "1"))
	right := e.store(ggDataRel("absent", b, "1"))
	other := e.store(ggDataRel("other", a, "1"))
	next, err := m.StepTable(ctx, tab, "9", 1)
	if err != nil || next != "90" || !e.exists(left) || !e.exists(right) {
		t.Fatal("overflow did not descend without deletion", next, err)
	}
	if after, err := m.StepTable(ctx, tab, next, 1); err != nil || after != "91" || !e.exists(left) {
		t.Fatal("fresh orphan was not retained while advancing", after, err)
	}
	tx := string(read.tx)
	if _, err := m.StepResults(ctx, tx, 128); err != nil || !e.exists(read.result) {
		t.Fatal("live payload did not remain protected", err)
	}
	read.complete(e, time.Minute, nil)
	read.release(e)
	e.expire(p)
	next, err = m.StepTable(ctx, tab, next, 1)
	if err != nil || next != "91" || e.exists(left) || !e.exists(right) {
		t.Fatal("left step affected its neighbor", next, err)
	}
	next, err = m.StepTable(ctx, tab, next, 1)
	if err != nil || next != "92" || e.exists(right) || !e.exists(other) {
		t.Fatal("right step crossed table boundary or failed", next, err)
	}
	if next, err := m.StepResults(ctx, tx, 1); next != "" || !catalog.DiscoveryLimit(err) || !e.exists(read.result) {
		t.Fatal("overfull full ID advanced", next, err)
	} else if catalog.DiscoveryLimit(errors.Join(err, errors.New("secondary listing failure"))) {
		t.Fatal("compound failure mistaken for pure overflow")
	}
	if _, err := m.StepResults(ctx, tx, 128); err != nil || e.exists(read.result) {
		t.Fatal("expired result not collected", err)
	}
	for _, test := range []struct{ prefix, want string }{{"9ff", "a"}, {"feff", "ff"}, {"fff", ""}} {
		if next, err := m.StepTable(ctx, tab, test.prefix, 1); err != nil || next != test.want {
			t.Fatalf("successor of %q: %q, %v; want %q", test.prefix, next, err, test.want)
		}
	}
}

// resultWalkCatalog delegates actual partition discovery up to the start of the second cycle. Refusing there
// makes the synchronous runner return so the test can inspect both progress and recovery.
type resultWalkCatalog struct {
	catalog.Repository
	prefixes []string
	stop     error
}

// DiscoverResultPartition records each requested prefix and refuses the second visit to the initial prefix.
func (r *resultWalkCatalog) DiscoverResultPartition(ctx context.Context, prefix string, limit int) (immutable.Slice[model.ObjectRef], error) {
	r.prefixes = append(r.prefixes, prefix)
	if prefix == "0" && len(r.prefixes) > 1 {
		return immutable.Slice[model.ObjectRef]{}, r.stop
	}
	return r.Repository.DiscoverResultPartition(ctx, prefix, limit)
}

// TestMaintenanceResultWalk follows a complete cycle, with one crowded prefix. A cold manager recovers a
// table seal before walking and collects an expired result, but never nominates another eligible table object.
// Neither direct collection nor traversal dispatches an empty transaction prefix.
func TestMaintenanceResultWalk(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p, read := ggResultRead(e)
	read.complete(e, time.Minute, nil)
	read.release(e)
	other := e.store(ggDataRel("absent", strings.Repeat("a", 64), "1"))
	for i := range 129 {
		e.store(fmt.Sprintf("transactions/0%d/ignored-%d", i%2, i))
	}
	e.expire(p)
	if _, err := p.s.FenceDeletion(ctx, immutable.NewSlice([]model.ObjectRef{e.orphan})); err != nil {
		t.Fatal(err)
	}
	q := e.open()
	r := &resultWalkCatalog{Repository: q.s, stop: errors.New("stop at next traversal")}
	m := sweepInterval(t, e, r, time.Millisecond)
	if err := m.CollectResultPartition(ctx, "", 128); fakeTypeOf(err) != errors.TypeInvalidArgument || len(r.prefixes) != 0 {
		t.Fatal("empty direct prefix reached result discovery", r.prefixes, err)
	}
	if next, err := m.StepResults(ctx, "", 128); next != "" || fakeTypeOf(err) != errors.TypeInvalidArgument || len(r.prefixes) != 0 {
		t.Fatal("terminal prefix reached result discovery or advanced", next, r.prefixes, err)
	}
	if err := m.RunResultPartitions(ctx, 0); fakeTypeOf(err) != errors.TypeInvalidArgument || !e.exists(e.orphan) {
		t.Fatal("invalid limit started recovery", err)
	}
	bounded, cancel := context.WithTimeout(ctx, fakeGuard)
	defer cancel()
	if err := m.RunResultPartitions(bounded, 128); err != r.stop {
		t.Fatal("cycle did not reach or preserve its listing refusal", err)
	}
	want := []string{"0"}
	for _, d := range "0123456789abcdef" {
		want = append(want, "0"+string(d))
	}
	for _, d := range "123456789abcdef0" {
		want = append(want, string(d))
	}
	if !slices.Equal(r.prefixes, want) || e.exists(read.result) || e.exists(e.orphan) || !e.exists(other) {
		t.Fatal("wrong prefix order, result collection or seal recovery", r.prefixes)
	}
}

// catalogWalk records table nominations and refuses the next inventory after the first cycle.
type catalogWalk struct {
	catalog.Repository
	inventories int
	visits      []string
	stop        error
	afterNames  context.CancelFunc
	extraName   bool
	editNames   func([]model.TableName)
	results     int
}

// RecentTableNames can alter the size or contents of a real inventory or cancel after it. It refuses a second inventory.
func (w *catalogWalk) RecentTableNames(ctx context.Context, depth, limit int) (immutable.Slice[model.TableName], error) {
	w.inventories++
	if w.inventories != 1 {
		return immutable.Slice[model.TableName]{}, w.stop
	}
	if w.extraName {
		limit++
	}
	names, err := w.Repository.RecentTableNames(ctx, depth, limit)
	if err == nil && w.editNames != nil {
		values := names.Copy()
		w.editNames(values)
		names = immutable.NewSlice(values)
	}
	if err == nil && w.afterNames != nil {
		w.afterNames()
	}
	return names, err
}

// DiscoverResultPartition counts dispatches even when the real catalog would refuse a canceled call.
func (w *catalogWalk) DiscoverResultPartition(ctx context.Context, prefix string, limit int) (immutable.Slice[model.ObjectRef], error) {
	w.results++
	return w.Repository.DiscoverResultPartition(ctx, prefix, limit)
}

// DiscoverTablePartition records the actual table and literal prefix before delegating the listing.
func (w *catalogWalk) DiscoverTablePartition(ctx context.Context, t model.TableName, prefix string, n int) (immutable.Slice[model.ObjectRef], error) {
	w.visits = append(w.visits, t.Namespace()+"/"+t.Name()+"/"+prefix)
	return w.Repository.DiscoverTablePartition(ctx, t, prefix, n)
}

// TestMaintenanceCatalogWalk checks inventory bounds, addressability and strict ordering before any partition visit,
// and fresh selection on the next cycle.
func TestMaintenanceCatalogWalk(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	e.control.policy.Acquisitions = 256 // One-use lease IDs for seal recovery and fences across a full cycle.
	p, read := ggResultRead(e)
	read.complete(e, time.Minute, nil)
	read.release(e)
	absent := e.store(ggDataRel("absent", strings.Repeat("a", 64), "1"))
	e.expire(p)
	w := &catalogWalk{Repository: p.s, stop: errors.New("stop at next inventory")}
	m := sweepInterval(t, e, w, time.Millisecond)
	if err := m.RunCatalogPartitions(ctx, 1, 128); fakeTypeOf(err) != errors.TypeResourceExhausted ||
		len(w.visits) != 0 || !e.exists(read.result) || !e.exists(e.orphan) {
		t.Fatal("oversized table inventory started nominations", err)
	}
	w.inventories, w.extraName = 0, true
	if err := m.RunCatalogPartitions(ctx, 1, 128); fakeTypeOf(err) != errors.TypeResourceExhausted ||
		w.results != 0 || len(w.visits) != 0 || !e.exists(read.result) || !e.exists(e.orphan) {
		t.Fatal("walker accepted oversized successful inventory", w.results, w.visits, err)
	}
	w.inventories, w.extraName = 0, false
	for _, test := range []struct {
		name string
		edit func([]model.TableName)
	}{
		{"Error: repeated table", func(names []model.TableName) { names[1] = names[0] }},
		{"Error: ordered inventory starts with empty namespace", func(names []model.TableName) {
			names[0] = model.NewTableName("", names[0].Name())
		}},
		{"Error: ordered inventory ends with a multisegment table", func(names []model.TableName) {
			names[1] = model.NewTableName(names[1].Namespace(), "orders/child")
		}},
		{"Error: descending names", func(names []model.TableName) { names[0], names[1] = names[1], names[0] }},
		{"Error: descending namespaces despite ascending names", func(names []model.TableName) {
			names[0] = model.NewTableName("west", names[0].Name())
		}},
	} {
		w.inventories, w.editNames = 0, test.edit
		if err := m.RunCatalogPartitions(ctx, 2, 128); fakeTypeOf(err) != errors.TypeCorruptMetadata ||
			w.results != 0 || len(w.visits) != 0 || !e.exists(read.result) || !e.exists(e.orphan) {
			t.Fatal(test.name, w.results, w.visits, err)
		}
	}
	w.inventories, w.editNames = 0, nil
	cut, stop := context.WithCancel(ctx)
	defer stop()
	w.afterNames = stop
	if err := m.RunCatalogPartitions(cut, 2, 128); !errors.Is(err, context.Canceled) || w.results != 0 || len(w.visits) != 0 {
		t.Fatal("canceled inventory dispatched a partition listing", w.results, w.visits, err)
	}
	w.inventories, w.afterNames = 0, nil
	call, cancel := context.WithTimeout(ctx, fakeGuard)
	defer cancel()
	if err := m.RunCatalogPartitions(call, 2, 128); err != w.stop {
		t.Fatal("did not return the next inventory failure", err)
	}
	var want []string
	for _, name := range []string{"sales/items/", "sales/orders/"} {
		for _, d := range "0123456789abcdef" {
			want = append(want, name+string(d))
		}
	}
	if !slices.Equal(w.visits, want) || e.exists(e.orphan) || e.exists(read.result) || !e.exists(absent) {
		t.Fatal("incorrect prefix traversal or fenced deletion", w.visits)
	}
	for _, ref := range e.head {
		if !e.exists(ref) {
			t.Fatal("removed a live object", ref)
		}
	}
}

// TestMaintenanceHistoryWalk nominates a recently dropped table by its parent snapshot, not by inspecting its files.
// Both a single oversized snapshot and the union of individually admissible snapshots must respect the name ceiling.
func TestMaintenanceHistoryWalk(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	e.control.policy.Acquisitions = 256
	p, err := ggAttach(e, func(a *catalog.NewArgs) { a.Retention.OrphanGrace = ggResultGrace })
	if err != nil {
		t.Fatal(err)
	}
	never := e.store(ggDataRel("never", strings.Repeat("a", 64), "1"))
	e.expire(p)
	drop := e.publish(e.fb.clock.Now(), ggTable(e, e.tables.Items))
	e.fb.seed(drop.Rel, drop.Raw)
	items, orders := model.NewTableName("sales", "items"), model.NewTableName("sales", "orders")
	tests := []struct {
		name         string
		depth, limit int
		want         []model.TableName
		wantErr      errors.Type
	}{
		{"Success: current inventory cannot see the dropped table", 1, 1, []model.TableName{items}, 0},
		{"Success: one parent restores its scheduling name", 2, 2, []model.TableName{items, orders}, 0},
		{"Success: no duplicate names and stop at genesis", 64, 2, []model.TableName{items, orders}, 0},
		{"Error: parent alone exceeds the name limit", 2, 1, nil, errors.TypeResourceExhausted},
		{"Error: zero history depth", 0, 2, nil, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		got, err := p.s.RecentTableNames(ctx, test.depth, test.limit)
		if !slices.Equal(got.Copy(), test.want) || (err != nil) != (test.wantErr != 0) || err != nil && fakeTypeOf(err) != test.wantErr {
			t.Fatal(test.name, got.Copy(), err)
		}
	}
	w := &catalogWalk{Repository: p.s, stop: errors.New("stop after history cycle")}
	m := sweepInterval(t, e, w, time.Millisecond)
	call, cancel := context.WithTimeout(ctx, fakeGuard)
	defer cancel()
	if err := m.RunHistoryPartitions(call, 2, 2, 128); err != w.stop || e.exists(e.orphan) || !e.exists(never) {
		t.Fatal("did not collect the dropped table's orphan and retain the unknown directory", err)
	}
	for _, ref := range ggClosure(t, e, e.tables.Items.Metadata) {
		if !e.exists(ref) {
			t.Fatal("history nomination removed current closure", ref)
		}
	}
	parent := e.snaps[len(e.snaps)-2]
	e.fb.seed(parent.Rel, []byte("not the referenced snapshot"))
	if names, err := p.s.RecentTableNames(ctx, 2, 2); err == nil || names.Len() != 0 {
		t.Fatal("returned partial scheduling hints after a parent failed verification", err)
	}
	head := e.publish(e.fb.clock.Now(), ggTable(e, e.tables.OrdersV2))
	e.fb.seed(head.Rel, head.Raw)
	for _, test := range []struct {
		name    string
		limit   int
		want    []model.TableName
		wantErr errors.Type
	}{
		{"Success: disjoint snapshots fit exactly", 2, []model.TableName{items, orders}, 0},
		{"Error: individually admissible snapshots exceed the union limit", 1, nil, errors.TypeResourceExhausted},
	} {
		names, err := p.s.RecentTableNames(ctx, 2, test.limit)
		if !slices.Equal(names.Copy(), test.want) || (err != nil) != (test.wantErr != 0) || err != nil && fakeTypeOf(err) != test.wantErr {
			t.Errorf("%s: names %v, error %v", test.name, names.Copy(), err)
		}
	}
}

// heldSweepListing signals entry into the second listing and retains the call after observing cancellation.
type heldSweepListing struct {
	catalog.Repository
	entered, canceled, release chan struct{}
}

// DiscoverResultPayloads returns no nominations and does not finish until explicitly released.
func (s heldSweepListing) DiscoverResultPayloads(ctx context.Context, limit int) (immutable.Slice[model.ObjectRef], error) {
	close(s.entered)
	<-ctx.Done()
	close(s.canceled)
	<-s.release
	return immutable.Slice[model.ObjectRef]{}, ctx.Err()
}

// TestMaintenanceClose holds a pass after it observes cancellation. Closing a copy must stop admission on the
// original, respect the waiter's own deadline and never close the caller's catalog. Refused maintenance calls
// must not advance a partition walk or dispatch any Blob request, even when the caller is already canceled.
func TestMaintenanceClose(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	e.expire(p)
	h := heldSweepListing{p.s, make(chan struct{}), make(chan struct{}), make(chan struct{})}
	m := sweepFixture(t, e, h)
	alias := *m
	g := context.Pool(ctx).Default().Group()
	var runErr error
	finished := make(chan struct{})
	g.Go(ctx, func(ctx context.Context) error {
		defer close(finished)
		runErr = m.RunPeriodic(ctx)
		return nil
	})
	release := true
	defer func() {
		if release {
			close(h.release)
		}
	}()
	select {
	case <-h.entered:
	case <-finished:
		t.Fatal("pass returned before the held listing", runErr)
	}
	if err := alias.RunPeriodic(ctx); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatal("manager copy admitted a second periodic loop", err)
	}
	if err := alias.RunResultPartitions(ctx, 128); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatal("manager copy admitted a result walk alongside the full sweep", err)
	}
	wait, cancel := context.WithCancel(ctx)
	cancel()
	if err := alias.Close(wait); err != context.Canceled {
		t.Fatal("canceled wait did not return its context error", err)
	}
	<-h.canceled
	deadline, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if err := m.Close(deadline); err != context.DeadlineExceeded {
		t.Fatal("close returned before held pass left", err)
	}
	sent := len(e.fb.journal(fakeSent, nil))
	table := model.NewTableName("sales", "orders")
	resultNext, resultStep := m.StepResults(wait, "0", 1)
	tableNext, tableStep := alias.StepTable(ctx, table, "0", 1)
	_, compact := m.Compact(ctx, model.TableID{})
	_, expire := m.Expire(ctx, model.TableID{}, immutable.Slice[int64]{})
	for _, err := range []error{m.Sweep(ctx), alias.Run(ctx), m.RunPeriodic(ctx), compact, expire, resultStep, tableStep,
		m.ResumeSealed(ctx), alias.RunResultPartitions(wait, 1), m.RunCatalogPartitions(ctx, 1, 1), alias.RunHistoryPartitions(ctx, 2, 1, 1),
		m.CollectNamespace(ctx, "sales", 1), alias.CollectTablePrefix(ctx, "sales", "o", 1), m.CollectNamespacePrefix(ctx, "s", 1),
		alias.CollectResultPartition(ctx, "0", 1), m.CollectTablePartition(ctx, table, "0", 1),
		m.CollectAttempt(ctx, catalog.OutputDirectory{}, 0), alias.CollectAttemptResult(ctx, model.AttemptKey{}, 0)} {
		if fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
			t.Fatal("closed frontend did not refuse before calling its dependency", err)
		}
	}
	if resultNext != "" || tableNext != "" || len(e.fb.journal(fakeSent, nil)) != sent {
		t.Fatal("closed maintenance advanced a partition walk or sent a storage request")
	}
	close(h.release)
	release = false
	if err := alias.Close(ctx); err != nil {
		t.Fatal("close failed after release", err)
	}
	if err := g.Wait(ctx); err != nil || runErr != context.Canceled {
		t.Fatal("admitted pass lost cancellation", err, runErr)
	}
	if seals, err := p.s.SealedDeletions(ctx); err != nil || seals.Len() != 0 || !e.exists(e.orphan) {
		t.Fatal("close touched the caller's catalog or published a partial sweep", err)
	}
}

// TestGCDiscoverOutputs checks that even ignored names count against the bound and a textual attempt prefix
// does not include sibling attempts or tables. No error may return partial nominations. The completed-list
// histogram includes ignored names and empty listings, while only a direct overflow increments the refusal counter.
func TestGCDiscoverOutputs(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	tx := strings.Repeat("c", 64)
	dir := "tables/sales/orders/attempts/" + tx + "/1/"
	file := e.store(dir + "data/rows.parquet")
	index := e.store(dir + "indexes/key/run.sst")
	e.store(dir + "data/unknown")
	e.store(ggDataRel("orders", tx, "10"))
	e.store(ggDataRel("items", tx, "1"))
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	p, err := e.attachContext(ctx, uuid.New().String())
	if err != nil {
		t.Fatal(err)
	}
	key := model.NewAttemptKey(model.TransactionID(tx), 1)
	tests := []struct {
		name    string
		table   string
		limit   int
		wantErr errors.Type
		want    []model.ObjectRef
	}{
		{"Success: only managed names directly in the requested attempt", "orders", 3, 0, []model.ObjectRef{file, index}},
		{"Success: no such directory is an empty observation", "missing", 1, 0, nil},
		{"Success: a four-byte character counts once in the scoped name", strings.Repeat("\U0001f600", 800), 1, 0, nil},
		{"Error: unknown name consumes capacity", "orders", 2, errors.TypeResourceExhausted, nil},
		{"Error: no traversal via table name", "../orders", 3, errors.TypeInvalidArgument, nil},
		{"Error: table segment cannot end in a dot", "orders.", 3, errors.TypeInvalidArgument, nil},
		{"Error: addressable table component but overlong attempt prefix", strings.Repeat("a", 990), 3, errors.TypeInvalidArgument, nil},
		{"Error: table exceeds maximum UTF-8 byte width", strings.Repeat("\U0001f600", 1025), 1, errors.TypeInvalidArgument, nil},
	}
	for _, test := range tests {
		d := catalog.OutputDirectory{Table: model.NewTableName("sales", test.table), Attempt: key}
		got, err := p.s.DiscoverOutputs(ctx, d, test.limit)
		if (err != nil) != (test.wantErr != 0) || err != nil && fakeTypeOf(err) != test.wantErr || !slices.Equal(got.Copy(), test.want) {
			t.Errorf("%s: got %v, %v; want %v, %v", test.name, got.Copy(), err, test.want, test.wantErr)
		}
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	var completed uint64
	var visits, overflows int64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "iceflow.gc.discovery_names":
				for _, point := range m.Data.(metricdata.Histogram[int64]).DataPoints {
					if point.Attributes.Len() != 0 {
						t.Fatal("discovery visit histogram exposed labels", point.Attributes)
					}
					completed += point.Count
					visits += point.Sum
				}
			case "iceflow.gc.discovery_overflows":
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					if point.Attributes.Len() != 0 {
						t.Fatal("discovery overflow counter exposed labels", point.Attributes)
					}
					overflows += point.Value
				}
			}
		}
	}
	if completed != 3 || visits != 3 || overflows != 1 {
		t.Fatalf("got %d complete listings, %d visited names and %d direct overflows", completed, visits, overflows)
	}
}

// TestGCDiscoverTablePartition splits an absent table's crowded inventory without consulting current tables.
// A full ID covers multiple attempts, but neither a neighboring table nor a sibling prefix contributes visits.
func TestGCDiscoverTablePartition(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	parent := strings.Repeat("a", 61)
	a, b := parent+"001", parent+"123"
	left := []model.ObjectRef{e.store(ggDataRel("absent", a, "1")), e.store(ggDataRel("absent", a, "2"))}
	right := e.store(ggDataRel("absent", b, "1"))
	ignored := e.store(ggDataRel("absent", b, "01"))
	neighbor := e.store(ggDataRel("absent2", a, "1"))
	p := e.open()
	table := model.NewTableName("sales", "absent")
	tests := []struct {
		name, prefix string
		table        model.TableName
		limit        int
		want         []model.ObjectRef
		wantErr      errors.Type
	}{
		{"Success: split child includes both attempts", parent + "0", table, 2, left, 0},
		{"Success: full ID ignores noncanonical attempt", b, table, 2, []model.ObjectRef{right}, 0},
		{"Success: other namespace has no nominations", a, model.NewTableName("other", "absent"), 1, nil, 0},
		{"Error: overfull parent returns nothing", parent, table, 3, nil, errors.TypeResourceExhausted},
		{"Error: ignored name is still charged", b, table, 1, nil, errors.TypeResourceExhausted},
		{"Error: path is not a transaction ID prefix", "a/", table, 2, nil, errors.TypeInvalidArgument},
		{"Error: path is not a table component", a, model.NewTableName("sales", "absent/attempts"), 2, nil, errors.TypeInvalidArgument},
		{"Error: namespace segment cannot be two dots", a, model.NewTableName("..", "absent"), 2, nil, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		got, err := p.s.DiscoverTablePartition(t.Context(), test.table, test.prefix, test.limit)
		if (err != nil) != (test.wantErr != 0) || err != nil && fakeTypeOf(err) != test.wantErr || !slices.Equal(got.Copy(), test.want) {
			t.Errorf("%s: got %v, %v; want %v, %v", test.name, got.Copy(), err, test.want, test.wantErr)
		}
	}
	part, err := p.s.DiscoverTablePartition(t.Context(), table, b, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.s.FenceDeletion(t.Context(), part); !catalog.NoCollectible(err) {
		t.Fatal("fresh nomination passed orphan grace", err)
	}
	e.expire(p)
	fence, err := p.s.FenceDeletion(t.Context(), part)
	if err != nil {
		t.Fatal(err)
	}
	if msg := ggCheckSealed(t, e, fence, []model.ObjectRef{right}); msg != "" {
		t.Fatal(msg)
	}
	if err := e.open().s.CompleteDeletion(t.Context(), fence); err != nil {
		t.Fatal(err)
	}
	if e.exists(right) || !e.exists(ignored) || !e.exists(neighbor) || !e.exists(left[0]) || !e.exists(left[1]) {
		t.Fatal("partition cleanup removed objects outside its seal or retained the sealed file")
	}
}

// TestGCDiscoverResultPartition refines an over-capacity parent into disjoint prefixes without dropping ignored
// names from the visit count. Exact IDs and partial nibbles are valid, but arbitrary Blob paths are not.
func TestGCDiscoverResultPartition(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	parent := strings.Repeat("a", 61)
	a, b := parent+"001", parent+"123"
	left := e.store("transactions/" + a + "/attempts/1/result.pb")
	right := e.store("transactions/" + b + "/attempts/2/result.pb")
	e.store("transactions/" + a + "/attempts/01/result.pb")
	e.store("transactions/" + b + "0/attempts/2/result.pb")
	p := e.open()
	tests := []struct {
		name, prefix string
		limit        int
		want         []model.ObjectRef
		wantErr      errors.Type
	}{
		{"Success: ordered parent inventory", parent, 4, []model.ObjectRef{left, right}, 0},
		{"Error: crowded parent returns no partial list", parent, 2, nil, errors.TypeResourceExhausted},
		{"Success: only left child plus ignored name charged", parent + "0", 2, []model.ObjectRef{left}, 0},
		{"Success: only right child charged", parent + "1", 2, []model.ObjectRef{right}, 0},
		{"Success: complete ID", b, 2, []model.ObjectRef{right}, 0},
		{"Error: full literal prefix charges longer lookalike", b, 1, nil, errors.TypeResourceExhausted},
		{"Success: empty child", parent + "2", 1, nil, 0},
		{"Error: empty partition", "", 1, nil, errors.TypeInvalidArgument},
		{"Error: uppercase is not canonical", "F", 1, nil, errors.TypeInvalidArgument},
		{"Error: embedded separator", "a/f", 1, nil, errors.TypeInvalidArgument},
		{"Error: longer than a full transaction ID", a + "0", 1, nil, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		got, err := p.s.DiscoverResultPartition(t.Context(), test.prefix, test.limit)
		if (err != nil) != (test.wantErr != 0) || err != nil && fakeTypeOf(err) != test.wantErr || !slices.Equal(got.Copy(), test.want) {
			t.Errorf("%s: got %v, %v; want %v, %v", test.name, got.Copy(), err, test.want, test.wantErr)
		}
	}
}

// TestGCDiscoverResultPayloads checks that active and expired results are visible alike, but noncanonical
// attempts and other transaction records never qualify. The fence alone decides whether to seal the result.
func TestGCDiscoverResultPayloads(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	p, read := ggResultRead(e)
	lookalike := e.store("transactions/" + string(read.tx) + "/attempts/01/result.pb")
	before, err := p.s.DiscoverResultPayloads(t.Context(), 128)
	if err != nil || !slices.Equal(before.Copy(), []model.ObjectRef{read.result}) {
		t.Fatal("canonical live result was not the sole nomination", err)
	}
	if partial, err := p.s.DiscoverResultPayloads(t.Context(), 1); fakeTypeOf(err) != errors.TypeResourceExhausted || partial.Len() != 0 {
		t.Fatal("other transaction records did not consume listing capacity", err)
	}
	read.complete(e, 5*time.Second, nil)
	read.release(e)
	e.fb.clock.Advance(2 * time.Minute)
	after, err := p.s.DiscoverResultPayloads(t.Context(), 128)
	if err != nil || !slices.Equal(after.Copy(), before.Copy()) {
		t.Fatal("expiry changed the nominations", err)
	}
	partition, err := p.s.DiscoverResultPartition(t.Context(), string(read.tx)[:3], 128)
	if err != nil || !slices.Equal(partition.Copy(), after.Copy()) {
		t.Fatal("transaction prefix did not nominate the exact expired result", err)
	}
	fence, err := p.s.FenceDeletion(t.Context(), partition)
	if err != nil {
		t.Fatal(err)
	}
	if msg := ggCheckSealed(t, e, fence, []model.ObjectRef{read.result}); msg != "" {
		t.Fatal(msg)
	}
	next := e.open()
	sealed, err := next.s.SealedDeletions(t.Context())
	if err != nil || sealed.Len() != 1 || sealed.Get(0).ID != fence.ID {
		t.Fatal("missing recovered result seal", err)
	}
	if err := next.s.CompleteDeletion(t.Context(), sealed.Get(0)); err != nil {
		t.Fatal(err)
	}
	if e.exists(read.result) || !e.exists(lookalike) {
		t.Fatal("sweep did not remove only the canonical expired result")
	}
	if err := next.s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if refs, err := next.s.DiscoverResultPayloads(t.Context(), 128); refs.Len() != 0 || fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatal("closed store admitted discovery", err)
	}
	if refs, err := next.s.DiscoverResultPartition(t.Context(), "a", 1); refs.Len() != 0 || fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatal("closed store admitted partition discovery", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if refs, err := next.s.DiscoverResultPartition(ctx, "", 1); refs.Len() != 0 || !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation did not precede partition validation and store admission", err)
	}
}

// TestMaintenanceCollectNamespace confines discovery to an exact namespace, including never-cataloged tables
// but not sibling namespaces. Ignored names count against capacity; a refused pass leaves every object intact.
func TestMaintenanceCollectNamespace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	dir := "/attempts/" + strings.Repeat("b", 64) + "/1/data/"
	lost := e.store("tables/archive/gone" + dir + "one.parquet")
	second := e.store("tables/archive/other" + dir + "two.parquet")
	ignored := e.store("tables/archive/gone" + dir + "keep.txt")
	sibling := e.store("tables/archived/gone" + dir + "one.parquet")
	p := e.open()
	e.expire(p)
	m := sweepFixture(t, e, p.s)
	before := len(ggRegistry(t, e).GetSweeps())
	longest := strings.Repeat("\u00e9", 1024-utf8.RuneCountInString(e.fb.base+"tables//x"))
	if refs, err := p.s.DiscoverNamespaceOutputs(ctx, longest, 1); err != nil || refs.Len() != 0 {
		t.Fatal("addressable Unicode namespace refused at its rune limit", err)
	}
	lists := func(r fakeRequest) bool { return r.Op == fakeList }
	beforeLists := len(e.fb.journal(fakeReturned, lists))
	for _, ns := range []string{"", "archive/gone", "..", "archive.", `archive\gone`, longest + "a"} {
		if err := m.CollectNamespace(ctx, ns, 3); fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Fatal("invalid namespace accepted", ns, err)
		}
		if len(e.fb.journal(fakeReturned, lists)) != beforeLists {
			t.Fatal("invalid namespace reached the listing provider")
		}
	}
	if err := m.CollectNamespace(ctx, "archive", 2); !catalog.DiscoveryLimit(err) {
		t.Fatal("ignored name did not count against the namespace limit", err)
	}
	if before != len(ggRegistry(t, e).GetSweeps()) || !e.exists(lost) || !e.exists(second) {
		t.Fatal("refusal created a seal or removed a file")
	}
	if err := m.CollectNamespace(ctx, "archive", 3); err != nil {
		t.Fatal(err)
	}
	if e.exists(lost) || e.exists(second) || !e.exists(ignored) || !e.exists(sibling) || !e.exists(e.orphan) {
		t.Fatal("namespace collection removed a sibling or missed an eligible file")
	}
}

// TestMaintenanceCollectTablePrefix subdivides a crowded namespace without discovering table identities from
// the catalog. Only a complete listing can reach the fence; a sibling namespace or name remains untouched.
func TestMaintenanceCollectTablePrefix(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	dir := "/attempts/" + strings.Repeat("c", 64) + "/1/data/"
	old := e.store("tables/archive/gone" + dir + "one.parquet")
	older := e.store("tables/archive/gone-2" + dir + "two.parquet")
	ignored := e.store("tables/archive/gone" + dir + "keep.txt")
	peer := e.store("tables/archive/other" + dir + "three.parquet")
	sibling := e.store("tables/archived/gone" + dir + "four.parquet")
	p := e.open()
	e.expire(p)
	m := sweepFixture(t, e, p.s)
	lists := func(r fakeRequest) bool { return r.Op == fakeList }
	beforeLists := len(e.fb.journal(fakeReturned, lists))
	for _, prefix := range []string{"", ".", "gone/", `gone\2`} {
		if err := m.CollectTablePrefix(ctx, "archive", prefix, 3); fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Fatal("invalid table prefix accepted", prefix, err)
		}
	}
	if len(e.fb.journal(fakeReturned, lists)) != beforeLists {
		t.Fatal("invalid prefix reached the listing provider")
	}
	before := len(ggRegistry(t, e).GetSweeps())
	if err := m.CollectNamespace(ctx, "archive", 3); !catalog.DiscoveryLimit(err) {
		t.Fatal("unpartitioned namespace should exceed limit", err)
	}
	if err := m.CollectTablePrefix(ctx, "archive", "gon", 2); !catalog.DiscoveryLimit(err) {
		t.Fatal("ignored name should count against prefix limit", err)
	}
	if before != len(ggRegistry(t, e).GetSweeps()) || !e.exists(old) || !e.exists(older) {
		t.Fatal("overflow produced a partial collection")
	}
	if err := m.CollectTablePrefix(ctx, "archive", "gon", 3); err != nil {
		t.Fatal(err)
	}
	if e.exists(old) || e.exists(older) || !e.exists(ignored) || !e.exists(peer) || !e.exists(sibling) {
		t.Fatal("collection crossed the selected prefix or missed an eligible file")
	}
}

// TestMaintenanceCollectNamespacePrefix collects eligible files across two never-cataloged namespaces only
// after their complete listing fits. An ignored name consumes capacity but cannot be deleted.
func TestMaintenanceCollectNamespacePrefix(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	dir := "/lost/attempts/" + strings.Repeat("c", 64) + "/1/data/"
	old := e.store("tables/stage" + dir + "one.parquet")
	other := e.store("tables/stage-west" + dir + "two.parquet")
	keep := e.store("tables/stage" + dir + "note.txt")
	outside := e.store("tables/west-stage" + dir + "three.parquet")
	p := e.open()
	e.expire(p)
	m := sweepFixture(t, e, p.s)
	lists := func(r fakeRequest) bool { return r.Op == fakeList }
	before := len(e.fb.journal(fakeReturned, lists))
	for _, prefix := range []string{"", "stage/", "stage.", `stage\west`} {
		if err := m.CollectNamespacePrefix(ctx, prefix, 3); fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Fatal("invalid namespace prefix accepted", prefix, err)
		}
	}
	if len(e.fb.journal(fakeReturned, lists)) != before {
		t.Fatal("invalid prefix reached listing")
	}
	seals := len(ggRegistry(t, e).GetSweeps())
	if err := m.CollectNamespacePrefix(ctx, "stage", 2); !catalog.DiscoveryLimit(err) {
		t.Fatal("ignored name did not count against the prefix bound", err)
	}
	if len(ggRegistry(t, e).GetSweeps()) != seals || !e.exists(old) || !e.exists(other) {
		t.Fatal("incomplete prefix listing sealed or deleted an object")
	}
	if err := m.CollectNamespacePrefix(ctx, "stage", 3); err != nil {
		t.Fatal(err)
	}
	if e.exists(old) || e.exists(other) || !e.exists(keep) || !e.exists(outside) || !e.exists(e.orphan) {
		t.Fatal("prefix collection missed an eligible file or removed an unrelated one")
	}
}

// TestGCDiscoverManagedSweep nominates an absent table without a table inventory. A sealed plan, not the
// discovery list, determines what a fresh Store removes, while unknown files also consume listing capacity.
func TestGCDiscoverManagedSweep(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	tx := strings.Repeat("b", 64)
	dir := "tables/abandoned/absent/attempts/" + tx + "/2/"
	lost := e.store(dir + "data/rows.parquet")
	unknown := e.store(dir + "data/preserve.txt")
	outside := e.store("tables_backup/sales/missing/attempts/" + tx + "/1/data/keep.parquet")
	p := e.open()
	e.expire(p)
	list, err := p.s.DiscoverManagedOutputs(t.Context(), 128)
	if err != nil {
		t.Fatal(err)
	}
	found := list.Copy()
	if !slices.Contains(found, lost) || !slices.Contains(found, e.orphan) ||
		slices.Contains(found, unknown) || slices.Contains(found, outside) {
		t.Fatal("wrong managed nominations across table directories")
	}
	if partial, err := p.s.DiscoverManagedOutputs(t.Context(), len(found)); partial.Len() != 0 || fakeTypeOf(err) != errors.TypeResourceExhausted {
		t.Fatal("ignored name or partial list escaped the shared limit", err)
	}
	want := ggSorted(ggJoin(e.v1Only, []model.ObjectRef{lost, e.orphan}))
	fence, err := p.s.FenceDeletion(t.Context(), list)
	if err != nil {
		t.Fatal(err)
	}
	if msg := ggCheckSealed(t, e, fence, want); msg != "" {
		t.Fatal(msg)
	}
	next := e.open()
	sealed, err := next.s.SealedDeletions(t.Context())
	if err != nil || sealed.Len() != 1 || sealed.Get(0).ID != fence.ID {
		t.Fatal("missing recovered all-table seal", err)
	}
	if err := next.s.CompleteDeletion(t.Context(), sealed.Get(0)); err != nil {
		t.Fatal(err)
	}
	for _, file := range append(found, unknown, outside) {
		if e.exists(file) == slices.Contains(want, file) {
			t.Fatalf("unexpected post-sweep existence for %v", file)
		}
	}
}

// TestGCDiscoverTableSweep submits an observation of all managed files in a current table's attempt directories
// to GC, including a live writer's unpublished file. A fresh Store resumes the seal, never the original listing.
func TestGCDiscoverTableSweep(t *testing.T) {
	t.Parallel()
	tx := strings.Repeat("d", 64)
	e := newGGEnv(t, ggOptions{registrations: func(e *ggEnv) []*storage.Registration {
		return []*storage.Registration{e.writer(tx, e.fb.clock.Now().Add(3*time.Hour))}
	}})
	own := e.store(ggDataRel("orders", tx, "1"))
	tenth := e.store(ggDataRel("orders", tx, "10"))
	p := e.open()
	e.expire(p)
	table := model.NewTableName("sales", "orders")
	list, err := p.s.DiscoverTableOutputs(t.Context(), table, 128)
	if err != nil {
		t.Fatal(err)
	}
	want := ggSorted(ggJoin(e.v1Only, []model.ObjectRef{e.orphan, tenth}))
	observed := list.Copy()
	for _, file := range append(slices.Clone(want), own) {
		if !slices.Contains(observed, file) {
			t.Fatalf("table discovery missed %v", file)
		}
	}
	if list.Len() <= len(want) {
		t.Fatal("fixture did not nominate any protected files")
	}
	fence, err := p.s.FenceDeletion(t.Context(), list)
	if err != nil {
		t.Fatal(err)
	}
	if msg := ggCheckSealed(t, e, fence, want); msg != "" {
		t.Fatal(msg)
	}
	q := e.open()
	sealed, err := q.s.SealedDeletions(t.Context())
	if err != nil || sealed.Len() != 1 || sealed.Get(0).ID != fence.ID {
		t.Fatalf("missing recovered discovery seal: %v", err)
	}
	if err := q.s.CompleteDeletion(t.Context(), sealed.Get(0)); err != nil {
		t.Fatal(err)
	}
	for _, file := range list.All() {
		if e.exists(file) == slices.Contains(want, file) {
			t.Fatalf("unexpected post-sweep existence for %v", file)
		}
	}
}
