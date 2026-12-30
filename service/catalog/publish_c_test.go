package catalog_test

// Focused rows for Prepare, Commit and CompleteRead over the rcEnv of runtime_c_env_test.go. Every attempt is admitted
// through the catalog's own Identify, Reserve and Pin; only the caller-uploaded validation receipt and inventory, which
// a worker writes, are seeded. The published candidate keeps the genesis base's empty table set, so its validation
// receipt is a CONTROL receipt of an unchanged table state.

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"slices"
	"strconv"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// pcTx is one transaction admitted through the public Identify, Reserve and Pin of p.
type pcTx struct {
	t         *testing.T
	e         *rcEnv
	p         rcProcess
	principal model.Principal
	cmd       model.FrozenCommand
	id        catalog.Identity
	ticket    model.PublicationTicket
	plan      catalog.ExecutionPlan
	pinned    catalog.Pinned
	intent    *storage.IntentRecord
	// validation and inventory are the seeded caller uploads of a writer.
	validation, inventory model.ObjectRef
}

// pcDigest is the semantic digest of an empty preimage of kind, as the runtime derives it for an empty table set.
func pcDigest(t *testing.T, kind string, m proto.Message) model.Digest {
	t.Helper()
	var d model.Digest
	if b, err := hex.DecodeString(fixtureHash(t, kind, m)); err != nil || copy(d[:], b) != len(d) {
		t.Fatalf("pcDigest(%s): %v", kind, err)
	}
	return d
}

func pcGraph(t *testing.T) model.Digest {
	return pcDigest(t, "constraint_graph", &storage.ConstraintGraphPreimage{FormatVersion: 1})
}

func pcState(t *testing.T) string {
	d := pcDigest(t, "table_state", &storage.TableStatePreimage{FormatVersion: 1})
	return hex.EncodeToString(d[:])
}

// pcWriter admits a DrainMember writer with an empty plan and seeds its CONTROL validation receipt and empty inventory.
func pcWriter(t *testing.T) *pcTx {
	t.Helper()
	e := newRCEnv(t, rcOptions{})
	return pcAdmit(t, e, e.open())
}

// pcReserve bootstraps the fixture and reserves its first DrainMember attempt without pinning a writer.
func pcReserve(t *testing.T, e *rcEnv, p rcProcess) *pcTx {
	t.Helper()
	e.bootstrap(p)
	x := &pcTx{t: t, e: e, p: p, principal: newTestPrincipal()}
	now := e.fb.clock.Now()
	x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(now)
	ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		t.Fatalf("pcReserve: Reserve: %v", err)
	}
	x.ticket = ticket
	x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
	return x
}

// pcAdmit bootstraps e's catalog through p and admits a writer as pcWriter does.
func pcAdmit(t *testing.T, e *rcEnv, p rcProcess) *pcTx {
	t.Helper()
	x := pcReserve(t, e, p)
	now := e.fb.clock.Now()
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &x.ticket})

	state := pcState(t)
	v := x.seed("validation.pb", &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
		RequestDigest: x.intent.GetRequestDigest(), Base: x.intent.GetBase(), BaseTableStateSha256: state, FinalTableStateSha256: state,
		ConstraintGraphSha256: x.intent.GetConstraintGraphSha256(), ValidatedAt: timestamppb.New(now),
	})
	x.validation = v
	x.inventory = x.seed("objects.pb", &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n())})
	return x
}

// pcReader admits a read-only Execute as a durable read with an empty plan.
func pcReader(t *testing.T) *pcTx {
	t.Helper()
	e := newRCEnv(t, rcOptions{})
	p := e.open()
	e.bootstrap(p)
	x := &pcTx{t: t, e: e, p: p, principal: newTestPrincipal()}
	now := e.fb.clock.Now()
	x.cmd = rtQuery(t, x.principal, now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(now)
	x.pin(catalog.PinArgs{Kind: catalog.PinDurableRead, Deadline: x.id.Deadline})
	return x
}

func (x *pcTx) identify(now time.Time) {
	id, err := x.p.s.Identify(x.t.Context(), catalog.IdentityArgs{
		Command: x.cmd, Credential: x.e.access.credential(x.principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		x.t.Fatalf("pcTx: Identify: %v", err)
	}
	x.id = id
}

func (x *pcTx) pin(args catalog.PinArgs) {
	if err := x.tryPin(args); err != nil {
		x.t.Fatalf("pcTx: Pin: %v", err)
	}
}

// tryPin is pin that returns Pin's error.
func (x *pcTx) tryPin(args catalog.PinArgs) error {
	args.Credential, args.Identity, args.Command, args.Plan = x.e.access.credential(x.principal), &x.id, x.cmd, &x.plan
	pinned, err := x.p.s.Pin(x.t.Context(), args)
	if err != nil {
		return err
	}
	x.pinned = pinned
	x.intent = &storage.IntentRecord{}
	ocDecode(x.t, x.e, x.dir()+"intent.pb", x.intent)
	return nil
}

func (x *pcTx) n() model.AttemptID { return x.pinned.Registration.Attempt }

func (x *pcTx) dir() string {
	return "transactions/" + string(x.id.Transaction) + "/attempts/" + strconv.FormatUint(uint64(x.n()), 10) + "/"
}

// seed stores m as the attempt's caller upload name and returns its reference.
func (x *pcTx) seed(name string, m proto.Message) model.ObjectRef {
	o := x.e.genesis.encode(x.t, x.dir()+name, m, false)
	x.e.fb.seed(o.Rel, o.Raw)
	return rcRef(x.t, o)
}

func pcBatch(t *testing.T, rows int) model.Batch {
	t.Helper()
	boolean := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	row := &pb.Row{Values: []*pb.Scalar{{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: true}}}}
	b, err := model.FreezeBatch(t.Context(), &pb.Batch{
		Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "one", Type: boolean}}},
		Rows:   slices.Repeat([]*pb.Row{row}, rows),
	})
	if err != nil {
		t.Fatalf("pcBatch: %v", err)
	}
	return b
}

func pcResult(t *testing.T, rows ...int) immutable.Slice[model.Batch] {
	var out []model.Batch
	for _, r := range rows {
		out = append(out, pcBatch(t, r))
	}
	return immutable.NewSlice(out)
}

// prepareArgs prepares x's base unchanged under its base's generation.
func (x *pcTx) prepareArgs(result immutable.Slice[model.Batch]) catalog.PreparedArgs {
	base := x.pinned.View.Snapshot
	return catalog.PreparedArgs{
		Identity: x.id, Command: x.cmd, Pin: x.pinned, Reservation: x.ticket, Plan: x.plan,
		Candidate: catalog.CatalogState{
			Tables: base.GetTables(), CreateGrants: base.GetCreateGrants(), Generation: base.GetGeneration(),
			GenerationProof: base.GetGenerationProof(),
		},
		Inventory: x.inventory, Validation: x.validation, Result: result,
	}
}

func (x *pcTx) attempt() *storage.AttemptStatus {
	st := &storage.StatusRecord{}
	ocDecode(x.t, x.e, rtTxRel(x.id.Transaction, "status.pb"), st)
	return ocAttempt(st, x.n())
}

// registration returns the registry's state of x's registration, or UNSPECIFIED once it is gone.
func (x *pcTx) registration() storage.RegistrationState {
	life := &storage.LifetimesRecord{}
	ocDecode(x.t, x.e, "control/lifetimes.pb", life)
	for _, g := range life.GetRegistrations() {
		if g.GetId() == x.pinned.Registration.ID.String() {
			return g.GetState()
		}
	}
	return storage.RegistrationState_REGISTRATION_STATE_UNSPECIFIED
}

func (x *pcTx) commit(pp model.PreparedProposal) (model.TransactionResult, error) {
	return x.p.s.Commit(x.t.Context(), catalog.CommitArgs{Proposal: pp, Command: x.cmd, Credential: x.e.access.credential(x.principal)})
}

func (x *pcTx) acquires(mark int, lease string) int {
	id := blob.LeaseID(uuid.MustParse(lease))
	return ocSince(x.e, mark).count(fakeAcquire, func(r fakeRequest) bool { return r.Lease == id })
}

// TestPrepare checks that only the admitted writer with its issued ticket can prepare the base's child and that
// repeating an identical prepare returns the stored proposal without acquiring a publication lease.
func TestPrepare(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// edit changes the arguments of the call under test.
		edit func(x *pcTx, args *catalog.PreparedArgs)
		// before runs before the call under test.
		before   func(x *pcTx)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: prepares the base's child with a result"},
		{
			name: "Success: the same ticket deadline in another time zone",
			edit: func(_ *pcTx, args *catalog.PreparedArgs) {
				args.Reservation.Deadline = args.Reservation.Deadline.In(time.FixedZone("UTC-2", -2*60*60))
			},
		},
		{
			name: "Error: ticket names another generation after writer admission",
			edit: func(_ *pcTx, args *catalog.PreparedArgs) {
				args.Reservation.Generation = model.GenerationID(uuid.New())
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ticket extends its hard deadline after writer admission",
			edit: func(_ *pcTx, args *catalog.PreparedArgs) {
				args.Reservation.Deadline = args.Reservation.Deadline.Add(time.Minute)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ticket changes the issued identity size after writer admission",
			edit: func(_ *pcTx, args *catalog.PreparedArgs) {
				args.Reservation.Identity.Size++
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Success: repeating an identical prepare returns the same proposal",
			before: func(x *pcTx) {
				if _, err := x.p.s.Prepare(x.t.Context(), x.prepareArgs(pcResult(x.t, 2))); err != nil {
					x.t.Fatalf("first Prepare: %v", err)
				}
			},
		},
		{
			name: "Error: a different result after a prepare conflicts",
			before: func(x *pcTx) {
				if _, err := x.p.s.Prepare(x.t.Context(), x.prepareArgs(pcResult(x.t, 1))); err != nil {
					x.t.Fatalf("first Prepare: %v", err)
				}
			},
			wantErr: true, wantType: errors.TypeAlreadyExists, perm: rcPermanent,
		},
		{
			name:    "Error: more rows than ResultRows",
			edit:    func(x *pcTx, args *catalog.PreparedArgs) { args.Result = pcResult(x.t, 600, 401) },
			wantErr: true, wantType: errors.TypeResourceExhausted, perm: rcPermanent,
		},
		{
			name: "Error: validation receipt binds another final state",
			edit: func(x *pcTx, args *catalog.PreparedArgs) {
				v := &storage.ValidationRecord{}
				ocDecode(x.t, x.e, x.dir()+"validation.pb", v)
				v.Mode, v.FinalTableStateSha256 = storage.ValidationMode_VALIDATION_MODE_DATA, hex.EncodeToString(make([]byte, 32))
				args.Validation = x.seed("validation.pb", v)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:    "Error: plan is not the admitted plan",
			edit:    func(x *pcTx, args *catalog.PreparedArgs) { args.Plan.ConstraintGraph = model.Digest{1} },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: registration the attempt was not admitted under",
			edit: func(x *pcTx, args *catalog.PreparedArgs) {
				args.Pin.Registration.ID = model.RegistrationID(uuid.New())
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: candidate changes the cluster generation",
			edit: func(x *pcTx, args *catalog.PreparedArgs) {
				args.Candidate.Generation = model.GenerationID(uuid.New())
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: inventory lists an object outside the output prefixes",
			edit: func(x *pcTx, args *catalog.PreparedArgs) {
				args.Inventory = x.seed("objects.pb", &storage.InventoryRecord{
					FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
					Objects: []*storage.Object{{
						Location: genesisLocation(x.e.genesis.Scope, x.dir()+"stray.parquet"), Sha256: hex.EncodeToString(make([]byte, 32)),
						ByteLength: 1, Role: storage.ObjectRole_OBJECT_ROLE_DATA,
					}},
				})
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: registration ended",
			before: func(x *pcTx) {
				x.e.fb.clock.Advance(x.pinned.Registration.ExpiresAt.Sub(x.e.fb.clock.Now()) + time.Minute)
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		x := pcWriter(t)
		args := x.prepareArgs(pcResult(t, 2))
		if test.edit != nil {
			test.edit(x, &args)
		}
		if test.before != nil {
			test.before(x)
		}
		mark := len(x.e.fb.events())
		got, err := x.p.s.Prepare(t.Context(), args)
		t.Logf("TestPrepare(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestPrepare(%s): %s", test.name, msg)
			continue
		}
		a := x.attempt()
		if err != nil {
			if a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_PREPARED && test.before == nil {
				t.Errorf("TestPrepare(%s): a failed prepare left the attempt prepared", test.name)
			}
			continue
		}
		if a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED || !a.GetMayPublish() ||
			a.GetCapability().GetProposalDigest() != hex.EncodeToString(got.Proposal[:]) {
			t.Errorf("TestPrepare(%s): attempt is %v with capability %v, want PREPARED naming proposal %x", test.name, a.GetPhase(), a.GetCapability(), got.Proposal)
		}
		if got.Transaction != x.id.Transaction || got.Attempt != x.n() || got.Request != x.id.Digest ||
			got.Validation != x.validation || got.Inventory != x.inventory {
			t.Errorf("TestPrepare(%s): proposal %+v does not bind the attempt and its uploads", test.name, got)
		}
		if got.Pointer.Sequence != x.intent.GetBase().GetSequence()+1 {
			t.Errorf("TestPrepare(%s): pointer sequence %d, want the base's successor", test.name, got.Pointer.Sequence)
		}
		again, err := x.p.s.Prepare(t.Context(), args)
		if err != nil {
			t.Errorf("TestPrepare(%s): repeated Prepare: %v", test.name, err)
			continue
		}
		if !pcSameProposal(got, again) {
			t.Errorf("TestPrepare(%s): repeated Prepare returned %+v, want %+v", test.name, again, got)
		}
		if test.before != nil {
			// The repeat of an earlier identical prepare writes nothing.
			if n := ocSince(x.e, mark).count(fakePut, nil); n != 0 {
				t.Errorf("TestPrepare(%s): repeating a prepare sent %d writes, want 0", test.name, n)
			}
		}
		if n := x.acquires(mark, a.GetCapability().GetPublicationLeaseId()); n != 0 {
			t.Errorf("TestPrepare(%s): Prepare acquired the publication lease %d times", test.name, n)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestPrepare(%s): %s", test.name, b)
		}
	}
}

func pcSameProposal(x, y model.PreparedProposal) bool {
	return x.Transaction == y.Transaction && x.Attempt == y.Attempt && x.Request == y.Request && x.Proposal == y.Proposal &&
		x.Candidate == y.Candidate && x.Inventory == y.Inventory && x.Validation == y.Validation && x.Result == y.Result &&
		x.Pointer.SnapshotID == y.Pointer.SnapshotID && x.Pointer.Sequence == y.Pointer.Sequence
}

// TestPrepareRetry retries a Prepare whose proposal record Put was abandoned in flight after its result, candidate
// snapshot and their upload intents were stored. The abandoned write applies before the retry, or only while the
// retry, having found no stored proposal, writes its own fresh one. A final Prepare with the original arguments shows
// the attempt stayed preparable with the abandoned call's proposal.
func TestPrepareRetry(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// late applies the abandoned write only once the retry's own proposal record Put is about to be sent.
		late bool
		// edit changes the retry's arguments.
		edit     func(x *pcTx, args *catalog.PreparedArgs)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: a retry returns the proposal an abandoned prepare stored before it"},
		{name: "Success: a retry returns the proposal an abandoned prepare stored while it wrote its own", late: true},
		{
			name: "Error: a retry with another validation receipt conflicts with the proposal an abandoned prepare stored while it wrote its own",
			late: true,
			edit: func(x *pcTx, args *catalog.PreparedArgs) {
				v := &storage.ValidationRecord{}
				ocDecode(x.t, x.e, x.dir()+"validation.pb", v)
				v.ValidatedAt = timestamppb.New(v.GetValidatedAt().AsTime().Add(-time.Second))
				args.Validation = x.seed("validation.pb", v)
			},
			wantErr: true, wantType: errors.TypeAlreadyExists, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		x := pcWriter(t)
		args := x.prepareArgs(pcResult(t, 2))
		rel := x.dir() + "proposal.pb"
		held := x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, rel), Hold: true})
		ctx, cancel := context.WithCancel(t.Context())
		first := chGo(t.Context(), func() error {
			_, err := x.p.s.Prepare(ctx, args)
			return err
		})
		abandoned := held.InFlight()
		cancel()
		t.Logf("TestPrepareRetry(%s): abandoned Prepare err = %v", test.name, first.wait(t))
		receipt, _ := x.e.fb.object(x.dir() + "validation.pb")
		retryArgs := args
		if test.edit != nil {
			test.edit(x, &retryArgs)
		}
		var stalled *fakeArmed
		if test.late {
			stalled = x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, rel), Stall: true})
		} else {
			held.Apply()
			held.Respond(fakeAnswered)
		}
		var got model.PreparedProposal
		retry := chGo(t.Context(), func() error {
			var err error
			got, err = x.p.s.Prepare(t.Context(), retryArgs)
			return err
		})
		if test.late {
			stalled.Stalled()
			held.Apply()
			held.Respond(fakeAnswered)
			stalled.Send()
		}
		err := retry.wait(t)
		t.Logf("TestPrepareRetry(%s): retried Prepare err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestPrepareRetry(%s): %s", test.name, msg)
			continue
		}
		if o, ok := x.e.fb.object(rel); !ok || !slices.Equal(o.Data, abandoned.body) {
			t.Errorf("TestPrepareRetry(%s): the stored proposal record is not the abandoned prepare's", test.name)
		}
		if test.edit != nil {
			x.e.fb.seed(x.dir()+"validation.pb", receipt.Data)
		}
		stored, serr := x.p.s.Prepare(t.Context(), args)
		if serr != nil {
			t.Errorf("TestPrepareRetry(%s): a Prepare with the original arguments: %v", test.name, serr)
			continue
		}
		if a := x.attempt(); a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED ||
			a.GetCapability().GetProposalDigest() != hex.EncodeToString(stored.Proposal[:]) {
			t.Errorf("TestPrepareRetry(%s): attempt is %v with capability %v, want PREPARED naming proposal %x", test.name, a.GetPhase(), a.GetCapability(), stored.Proposal)
		}
		if err == nil && !pcSameProposal(got, stored) {
			t.Errorf("TestPrepareRetry(%s): retried Prepare returned %+v, want the stored proposal %+v", test.name, got, stored)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestPrepareRetry(%s): %s", test.name, b)
		}
	}
}

func TestCommit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// before runs after Prepare and before Commit.
		before   func(x *pcTx)
		edit     func(x *pcTx, pp *model.PreparedProposal)
		want     model.TransactionResultType
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
		// acquires is how often Commit acquires the capability's publication lease.
		acquires int
		// committed is whether the candidate becomes the current pointer.
		committed bool
		// fenced is whether the commit is known only from verified ancestry, without an acknowledgement: the attempt
		// stays committing and its registration protects it until a fence records the outcome.
		fenced bool
		// retry is whether the failed Commit left the attempt prepared, so that a retry commits it.
		retry bool
	}{
		{name: "Success: installs the proposal's pointer", want: model.TransactionResultTypeCommitted, acquires: 1, committed: true},
		{
			name: "Success: a lost reply of an applied pointer write commits",
			before: func(x *pcTx) {
				x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, "catalog/current.pb"), Reply: fakeLost})
			},
			want: model.TransactionResultTypeCommitted, acquires: 1, committed: true,
		},
		{
			name: "Success: an applied pointer write answered 412 commits",
			before: func(x *pcTx) {
				x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, "catalog/current.pb"), Reply: fakeRejected})
			},
			want: model.TransactionResultTypeCommitted, acquires: 1, committed: true, fenced: true,
		},
		{
			name: "Error: base pointer rewritten after prepare is indeterminate",
			before: func(x *pcTx) {
				o, ok := x.e.fb.object("catalog/current.pb")
				if !ok {
					x.t.Fatal("no current pointer")
				}
				x.e.fb.seed("catalog/current.pb", o.Data)
			},
			want: model.TransactionResultTypeIndeterminate, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, acquires: 1,
		},
		{
			name: "Error: publisher denied once publication began is indeterminate",
			before: func(x *pcTx) {
				x.e.pubs.policy.deny(x.e.pubs.process(x.p.incarnation), rcStage(catalog.StagePublication))
			},
			want: model.TransactionResultTypeIndeterminate, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, acquires: 1,
		},
		{
			name: "Error: a dropped pointer write is indeterminate",
			before: func(x *pcTx) {
				x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, "catalog/current.pb"), Reply: fakeDropped})
			},
			want: model.TransactionResultTypeIndeterminate, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, acquires: 1,
		},
		{
			name: "Error: an unsent committing status leaves the attempt prepared for a retry",
			before: func(x *pcTx) {
				x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, "transactions/"+string(x.id.Transaction)+"/status.pb"), Unsent: fakeNoConnection})
			},
			want: model.TransactionResultTypeIndeterminate, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, retry: true,
		},
		{
			name:    "Error: proposal digest is not the prepared one",
			edit:    func(x *pcTx, pp *model.PreparedProposal) { pp.Proposal[0] ^= 1 },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:    "Error: candidate reference is not the prepared one",
			edit:    func(x *pcTx, pp *model.PreparedProposal) { pp.Candidate.Digest[0] ^= 1 },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: reservation lapsed before commit",
			before: func(x *pcTx) {
				life := &storage.LifetimesRecord{}
				ocDecode(x.t, x.e, "control/lifetimes.pb", life)
				x.e.fb.clock.Advance(life.GetReservation().GetExpiresAt().AsTime().Sub(x.e.fb.clock.Now()) + 2*time.Minute)
			},
			wantErr: true, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		x := pcWriter(t)
		pp, err := x.p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Errorf("TestCommit(%s): Prepare: %v", test.name, err)
			continue
		}
		lease := x.attempt().GetCapability().GetPublicationLeaseId()
		base, ok := x.e.fb.object("catalog/current.pb")
		if !ok {
			t.Errorf("TestCommit(%s): no current pointer", test.name)
			continue
		}
		if test.edit != nil {
			test.edit(x, &pp)
		}
		if test.before != nil {
			test.before(x)
		}
		mark := len(x.e.fb.events())
		got, err := x.commit(pp)
		t.Logf("TestCommit(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCommit(%s): %s", test.name, msg)
			continue
		}
		if test.want != model.TransactionResultTypeNotSet && got.Type() != test.want {
			t.Errorf("TestCommit(%s): got %v, want %v", test.name, got.Type(), test.want)
		}
		if n := x.acquires(mark, lease); n != test.acquires {
			t.Errorf("TestCommit(%s): acquired the publication lease %d times, want %d", test.name, n, test.acquires)
		}
		current, _ := x.e.fb.object("catalog/current.pb")
		proposal := &storage.ProposalRecord{}
		ocDecode(t, x.e, x.dir()+"proposal.pb", proposal)
		switch installed := string(current.Data) == string(proposal.GetPointerBytes()); {
		case installed != test.committed:
			t.Errorf("TestCommit(%s): candidate pointer installed = %v, want %v", test.name, installed, test.committed)
		case !test.committed && test.before == nil && string(current.Data) != string(base.Data):
			t.Errorf("TestCommit(%s): a rejected commit changed the current pointer", test.name)
		}
		a := x.attempt()
		if !test.committed {
			if test.acquires == 0 && a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
				t.Errorf("TestCommit(%s): a commit that never used its capability left the attempt %v", test.name, a.GetPhase())
			}
			if test.retry {
				again, err := x.commit(pp)
				if err != nil || again.Type() != model.TransactionResultTypeCommitted {
					t.Errorf("TestCommit(%s): retried Commit = (%+v, %v), want the commit", test.name, again, err)
				}
				if n := x.acquires(mark, lease); n != 1 {
					t.Errorf("TestCommit(%s): the publication lease was acquired %d times in all, want once", test.name, n)
				}
				continue
			}
			if test.want == model.TransactionResultTypeIndeterminate {
				again, err := x.commit(pp)
				if kind := errors.Type(errors.Details(err).GetKind()); kind != errors.TypeIndeterminateCommit || again.Type() != model.TransactionResultTypeIndeterminate {
					t.Errorf("TestCommit(%s): repeated Commit got (%v, %v), want Indeterminate", test.name, again.Type(), err)
				}
				if n := x.acquires(mark, lease); n != test.acquires {
					t.Errorf("TestCommit(%s): a repeated Commit reused the publication lease (%d acquisitions)", test.name, n)
				}
			}
			continue
		}
		if test.fenced {
			if a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING || a.GetCommitAck() != nil {
				t.Errorf("TestCommit(%s): attempt is %v with ack %v, want COMMITTING until it is fenced", test.name, a.GetPhase(), a.GetCommitAck())
			}
			if st := x.registration(); st != storage.RegistrationState_REGISTRATION_STATE_LIVE {
				t.Errorf("TestCommit(%s): registration is %v before the commit's evidence is durable, want LIVE", test.name, st)
			}
			cause := errors.E(t.Context(), errors.CatStorage, errors.TypePreconditionFailed, errors.New("pointer write answered 412"))
			if err := x.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
				t.Errorf("TestCommit(%s): Release: %v", test.name, err)
				continue
			}
			a = x.attempt()
			if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED || a.GetFenceEvidence() == nil {
				t.Errorf("TestCommit(%s): fenced attempt is %v with fence %v, want COMMITTED by its fence", test.name, a.GetOutcome(), a.GetFenceEvidence())
			}
		} else {
			if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED || a.GetCommitAck().GetPublicationLeaseId() != lease {
				t.Errorf("TestCommit(%s): attempt is %v with ack %v, want COMMITTED under the capability's lease", test.name, a.GetOutcome(), a.GetCommitAck())
			}
			if a.GetCommitAck().GetSnapshot().GetSnapshotId() != pp.Pointer.SnapshotID.String() || a.GetResult().GetExpiresAt() == nil {
				t.Errorf("TestCommit(%s): commit acknowledgement %v or result %v is not the candidate's", test.name, a.GetCommitAck(), a.GetResult())
			}
		}
		if st := x.registration(); st == storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestCommit(%s): registration is still LIVE after the commit's evidence is durable", test.name)
		}
		c := got.Committed()
		if c.Snapshot != pp.Pointer.SnapshotID || c.Sequence != pp.Pointer.Sequence || c.Result.Location != pp.Result.Location || c.Result.Digest != pp.Result.Digest {
			t.Errorf("TestCommit(%s): committed %+v is not the proposal's candidate and result", test.name, c)
		}
		resolved, err := x.p.s.ResolveTransaction(t.Context(), x.id.Transaction)
		if err != nil || resolved.Type() != model.TransactionResultTypeCommitted || resolved.Committed() != c {
			t.Errorf("TestCommit(%s): ResolveTransaction = (%+v, %v), want the commit", test.name, resolved, err)
		}
		again, err := x.commit(pp)
		if err != nil || again.Type() != model.TransactionResultTypeCommitted || again.Committed() != c {
			t.Errorf("TestCommit(%s): repeated Commit = (%+v, %v), want the commit", test.name, again, err)
		}
		if n := x.acquires(mark, lease); n != 1 {
			t.Errorf("TestCommit(%s): the publication lease was acquired %d times in all, want once", test.name, n)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestCommit(%s): %s", test.name, b)
		}
	}
}

// pcSection is the paired section budget of TestCommitSection's process: short, so a held read reaches the section's
// real deadline quickly, yet long enough for every other section of the test to finish on a loaded machine.
const pcSection = 2 * time.Second

// TestCommitSection holds one registry read of Commit's paired section in flight until the section's own deadline
// passes in real time while the caller's context stays live. Before the attempt is consumed, the spent section is
// retryable unavailability that leaves the attempt prepared, and a retry commits; once the attempt is saved committing,
// the outcome stays unresolved. A caller deadline that ends first stays the caller's deadline.
func TestCommitSection(t *testing.T) {
	// Sequential: the rows measure real section deadlines, which parallel load would stretch.

	tests := []struct {
		name string
		// read is which Get of the registry after Commit's lifetime gate is held: 1 is before the attempt is consumed
		// and 2 after it is saved committing.
		read int
		// timeout bounds the caller's context; zero is fakeGuard, which outlives the section.
		timeout time.Duration
		// wantCtxErr is the caller's context's error when Commit returned, before the test cancels it.
		wantCtxErr error
		want       model.TransactionResultType
		wantType   errors.Type
		perm       rcPermanence
		wantPhase  storage.AttemptPhase
	}{
		{
			name: "Error: a section spent before the attempt is consumed is retryable and leaves it prepared",
			read: 1, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
			wantPhase: storage.AttemptPhase_ATTEMPT_PHASE_PREPARED,
		},
		{
			name: "Error: a section spent after the attempt is saved committing is indeterminate",
			read: 2, want: model.TransactionResultTypeIndeterminate, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable,
			wantPhase: storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING,
		},
		{
			name: "Error: a caller deadline before the section's is the caller's deadline",
			read: 1, timeout: pcSection / 4, wantCtxErr: context.DeadlineExceeded, wantType: errors.TypeDeadlineExceeded, perm: rcAnyPermanence,
			wantPhase: storage.AttemptPhase_ATTEMPT_PHASE_PREPARED,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p, err := ggAttach(&ggEnv{rcEnv: e}, func(a *catalog.NewArgs) { a.PairedSection = pcSection })
		if err != nil {
			t.Fatalf("TestCommitSection(%s): %v", test.name, err)
		}
		x := pcAdmit(t, e, p)
		pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Errorf("TestCommitSection(%s): Prepare: %v", test.name, err)
			continue
		}
		// Match runs under the backend's lock, so gated and gets are only touched there.
		gated, gets := false, 0
		acquire, get := e.fb.on(fakeAcquire, "control/lifetimes.pb"), e.fb.on(fakeGet, "control/lifetimes.pb")
		held := e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
			switch {
			case r.Client != p.client:
			case acquire(r):
				gated, gets = true, 0
			case gated && get(r):
				gets++
				return gets == test.read
			}
			return false
		}, Hold: true})
		timeout := test.timeout
		if timeout == 0 {
			timeout = fakeGuard
		}
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		start := time.Now()
		got, err := p.s.Commit(ctx, catalog.CommitArgs{Proposal: pp, Command: x.cmd, Credential: e.access.credential(x.principal)})
		elapsed := time.Since(start)
		ctxErr := ctx.Err()
		cancel()
		if ctxErr != test.wantCtxErr {
			t.Errorf("TestCommitSection(%s): the caller's context ended with %v when Commit returned, want %v", test.name, ctxErr, test.wantCtxErr)
		}
		if msg := rcCheckErr(err, true, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCommitSection(%s): %s", test.name, msg)
			continue
		}
		if got.Type() != test.want {
			t.Errorf("TestCommitSection(%s): got %v, want %v", test.name, got.Type(), test.want)
		}
		if !held.Abandoned() {
			t.Errorf("TestCommitSection(%s): Commit returned without abandoning the held registry read", test.name)
		}
		if test.timeout == 0 && elapsed < pcSection {
			t.Errorf("TestCommitSection(%s): Commit returned after %v, before its section's %v budget was spent", test.name, elapsed, pcSection)
		}
		if a := x.attempt(); a.GetPhase() != test.wantPhase {
			t.Errorf("TestCommitSection(%s): the attempt is %v, want %v", test.name, a.GetPhase(), test.wantPhase)
		}
		if st := x.registration(); st != storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestCommitSection(%s): the registration is %v, want LIVE", test.name, st)
		}
		if test.wantPhase != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
			continue
		}
		again, err := x.commit(pp)
		if err != nil || again.Type() != model.TransactionResultTypeCommitted {
			t.Errorf("TestCommitSection(%s): retried Commit = (%v, %v), want the commit", test.name, again.Type(), err)
		}
	}
}

func TestCompleteRead(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		before   func(x *pcTx)
		edit     func(x *pcTx, args *catalog.CompleteReadArgs)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: completes at the pinned base"},
		{
			name: "Success: repeating an identical completion returns its receipt",
			before: func(x *pcTx) {
				if _, err := x.p.s.CompleteRead(x.t.Context(), x.readArgs(pcResult(x.t, 2))); err != nil {
					x.t.Fatalf("first CompleteRead: %v", err)
				}
			},
		},
		{
			name: "Error: a different result after completion conflicts",
			before: func(x *pcTx) {
				if _, err := x.p.s.CompleteRead(x.t.Context(), x.readArgs(pcResult(x.t, 1))); err != nil {
					x.t.Fatalf("first CompleteRead: %v", err)
				}
			},
			wantErr: true, wantType: errors.TypeAlreadyExists, perm: rcPermanent,
		},
		{
			name:   "Success: repeating the completion after GC collected its expired result returns its receipt",
			before: func(x *pcTx) { x.collected(pcResult(x.t, 2)) },
		},
		{
			name:    "Error: a different result after GC collected the expired result conflicts",
			before:  func(x *pcTx) { x.collected(pcResult(x.t, 1)) },
			wantErr: true, wantType: errors.TypeAlreadyExists, perm: rcPermanent,
		},
		{
			name:    "Error: a different result after GC collected the result at its expiry is unavailable while time is uncertain",
			before:  func(x *pcTx) { x.uncertain(pcResult(x.t, 1), 0) },
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name:    "Error: a different result after GC collected the result just past its expiry is unavailable while time is uncertain",
			before:  func(x *pcTx) { x.uncertain(pcResult(x.t, 1), 200*time.Millisecond) },
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name:   "Success: repeating the completion after GC collected its result while time is uncertain returns its receipt",
			before: func(x *pcTx) { x.uncertain(pcResult(x.t, 2), 200*time.Millisecond) },
		},
		{
			name:    "Error: a different result whose certainly expired result was replaced by other bytes is corrupt",
			before:  func(x *pcTx) { x.present(pcResult(x.t, 1), time.Minute, x.replace) },
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a different result whose certainly expired result was damaged at rest reports the store's error",
			before:  func(x *pcTx) { x.present(pcResult(x.t, 1), time.Minute, x.damage) },
			wantErr: true, wantType: errors.TypeObjectUnavailable,
		},
		{
			name:    "Error: a different result whose result was replaced by other bytes while time is uncertain is corrupt",
			before:  func(x *pcTx) { x.present(pcResult(x.t, 1), 200*time.Millisecond, x.replace) },
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a different result whose certainly unexpired result was replaced by other bytes is corrupt",
			before:  func(x *pcTx) { x.present(pcResult(x.t, 1), -time.Hour, x.replace) },
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a missing unexpired result is corrupt",
			before: func(x *pcTx) {
				if _, err := x.p.s.CompleteRead(x.t.Context(), x.readArgs(pcResult(x.t, 1))); err != nil {
					x.t.Fatalf("first CompleteRead: %v", err)
				}
				x.e.fb.remove(x.dir() + "result.pb")
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: more rows than ResultRows",
			edit:    func(x *pcTx, args *catalog.CompleteReadArgs) { args.Result = pcResult(x.t, 1001) },
			wantErr: true, wantType: errors.TypeResourceExhausted, perm: rcPermanent,
		},
		{
			name: "Error: registration ended",
			before: func(x *pcTx) {
				x.e.fb.clock.Advance(x.pinned.Registration.ExpiresAt.Sub(x.e.fb.clock.Now()) + time.Minute)
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
		{
			name:    "Error: pinned view is not the attempt's base",
			edit:    func(x *pcTx, args *catalog.CompleteReadArgs) { args.Pin.View.ETag = "other" },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:    "Error: registration of another attempt",
			edit:    func(x *pcTx, args *catalog.CompleteReadArgs) { args.Pin.Registration.Attempt++ },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: registration the attempt was not admitted under",
			edit: func(x *pcTx, args *catalog.CompleteReadArgs) {
				args.Pin.Registration.ID = model.RegistrationID(uuid.New())
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		x := pcReader(t)
		args := x.readArgs(pcResult(t, 2))
		if test.edit != nil {
			test.edit(x, &args)
		}
		if test.before != nil {
			test.before(x)
		}
		got, err := x.p.s.CompleteRead(t.Context(), args)
		t.Logf("TestCompleteRead(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCompleteRead(%s): %s", test.name, msg)
			continue
		}
		a := x.attempt()
		if err != nil {
			if test.before == nil && a.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE {
				t.Errorf("TestCompleteRead(%s): a failed completion completed the attempt", test.name)
			}
			if _, ok := x.e.fb.object(x.dir() + "result.pb"); ok && test.before == nil {
				t.Errorf("TestCompleteRead(%s): a failed completion wrote a result", test.name)
			}
			continue
		}
		rc := got.State.ReadComplete()
		if got.Transaction != x.id.Transaction || got.Attempt != x.n() || got.State.Type() != model.ExecutionResultTypeReadComplete ||
			rc.Snapshot.String() != x.intent.GetBase().GetSnapshotId() || got.Results.Len() != args.Result.Len() {
			t.Errorf("TestCompleteRead(%s): receipt %+v is not the read's completion at its base", test.name, got)
		}
		if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE || !proto.Equal(a.GetReadCompletion().GetRootSnapshot(), x.intent.GetBase()) ||
			a.GetResult().GetExpiresAt() == nil {
			t.Errorf("TestCompleteRead(%s): attempt %v is not READ_COMPLETE at its base with an expiring result", test.name, a)
		}
		if st := x.registration(); st == storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestCompleteRead(%s): registration is still LIVE after completion", test.name)
		}
		again, err := x.p.s.CompleteRead(t.Context(), args)
		if err != nil || again.State.ReadComplete() != rc {
			t.Errorf("TestCompleteRead(%s): repeated CompleteRead = (%+v, %v), want the same completion", test.name, again.State, err)
		}
		looked, err := x.p.s.Lookup(t.Context(), catalog.LookupArgs{
			Credential: x.e.access.credential(x.principal), Principal: x.principal,
			Key: x.cmd.Key(), OutcomeOnly: true,
		})
		if err != nil || looked.State.Type() != model.ExecutionResultTypeReadComplete || looked.State.ReadComplete() != rc {
			t.Errorf("TestCompleteRead(%s): Lookup = (%+v, %v), want the completion %+v", test.name, looked.State, err, rc)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestCompleteRead(%s): %s", test.name, b)
		}
	}
}

// collected completes the read with result, lets its result expire and removes it, as GC's RESULT_EXPIRED sweep does.
func (x *pcTx) collected(result immutable.Slice[model.Batch]) {
	x.t.Helper()
	if _, err := x.p.s.CompleteRead(x.t.Context(), x.readArgs(result)); err != nil {
		x.t.Fatalf("first CompleteRead: %v", err)
	}
	x.e.fb.clock.Advance(x.attempt().GetResult().GetExpiresAt().AsTime().Sub(x.e.fb.clock.Now()) + time.Minute)
	x.e.fb.remove(x.dir() + "result.pb")
}

// uncertain completes the read with result, moves the clock to past its result's expiry and removes the result. A
// fresh sample's server interval, [D-ServerTimeError, D+1s+serverMax(rtt)+ServerTimeError] with D the Date truncated
// to the second, then still holds the expiry: the result may have expired, and an observer whose own sample proved it
// may have collected it, but this process cannot prove either.
func (x *pcTx) uncertain(result immutable.Slice[model.Batch], past time.Duration) {
	x.t.Helper()
	if _, err := x.p.s.CompleteRead(x.t.Context(), x.readArgs(result)); err != nil {
		x.t.Fatalf("first CompleteRead: %v", err)
	}
	x.e.fb.clock.Advance(x.attempt().GetResult().GetExpiresAt().AsTime().Sub(x.e.fb.clock.Now()) + past)
	x.e.fb.remove(x.dir() + "result.pb")
}

// present completes the read with result, moves the clock to past beyond its result's expiry, or past before it when
// past is negative, and then lets alter change the stored result in place. The result stays present: no expiry, and
// no collection of it, can explain a failure to read it, so the read's own error must survive.
func (x *pcTx) present(result immutable.Slice[model.Batch], past time.Duration, alter func(rel string)) {
	x.t.Helper()
	if _, err := x.p.s.CompleteRead(x.t.Context(), x.readArgs(result)); err != nil {
		x.t.Fatalf("first CompleteRead: %v", err)
	}
	x.e.fb.clock.Advance(x.attempt().GetResult().GetExpiresAt().AsTime().Sub(x.e.fb.clock.Now()) + past)
	alter(x.dir() + "result.pb")
}

// replace stores other bytes, with their own digest, at rel.
func (x *pcTx) replace(rel string) { x.e.fb.seed(rel, []byte("not the completed result")) }

// damage changes rel's bytes at rest, keeping the digest the store records for it.
func (x *pcTx) damage(rel string) { x.e.fb.corrupt(rel, []byte("damaged at rest")) }

func (x *pcTx) readArgs(result immutable.Slice[model.Batch]) catalog.CompleteReadArgs {
	return catalog.CompleteReadArgs{Identity: x.id, Command: x.cmd, Pin: x.pinned, Result: result}
}

// TestCompleteReadRace parks a CompleteRead that passed its phase check while a duplicate completes the read with
// pcResult(rows) and closes its registration; the parked call then resumes. It parks before its result's upload intent
// Put, having written nothing, or at its lifetime gate acquisition, having written its result.
//
// No native schedule brings the parked call's gate a stored result other than its own: a duplicate's result shares the
// upload intent name, which GC never collects, so the later of two different results conflicts there, as the native
// "another result" row shows. A planted row therefore removes the parked call's upload intent and result before the
// duplicate, and the duplicate's result after it, and then moves the clock to past beyond the duplicate's result
// expiry. That is planted absence, not an executed GC, which collects only once its own interval's Lo passed the
// expiry; it reaches the gate's classification of a missing result by the section's own server time.
func TestCompleteReadRace(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// gate parks the first call at its lifetime gate acquisition rather than at its upload intent Put.
		gate bool
		// rows sizes the duplicate's result; the first call's is pcResult(2).
		rows    int
		planted bool
		past    time.Duration
		// wantErr and its classification are the parked call's; the duplicate always completes the read.
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: a duplicate completed the read with the same result before this call wrote it", rows: 2},
		{name: "Success: a duplicate completed the read with the same result after this call wrote it", gate: true, rows: 2},
		{
			name: "Error: a duplicate completed the read with another result before this call wrote it", rows: 1,
			wantErr: true, wantType: errors.TypeAlreadyExists, perm: rcPermanent,
		},
		{
			name: "Error: another missing result whose expiry the section's server time holds is unavailable (planted)",
			gate: true, rows: 1, planted: true, past: 200 * time.Millisecond,
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name: "Error: another missing result the section's server time proves expired conflicts (planted)",
			gate: true, rows: 1, planted: true, past: time.Minute,
			wantErr: true, wantType: errors.TypeAlreadyExists, perm: rcPermanent,
		},
		{
			name: "Error: another missing result the section's server time proves unexpired is corrupt (planted)",
			gate: true, rows: 1, planted: true, past: -30 * time.Minute,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		x := pcReader(t)
		args := x.readArgs(pcResult(t, 2))
		client, upload, result := x.p.client, x.resultUpload(), x.dir()+"result.pb"
		at := x.e.fb.on(fakePut, upload)
		if test.gate {
			at = x.e.fb.on(fakeAcquire, "control/lifetimes.pb")
		}
		h := x.e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Client == client && at(r) }, Stall: true})
		var got model.Receipt
		call := chGo(t.Context(), func() error {
			var err error
			got, err = x.p.s.CompleteRead(t.Context(), args)
			return err
		})
		h.Stalled()
		if _, wrote := x.e.fb.object(result); wrote != test.gate {
			t.Errorf("TestCompleteReadRace(%s): parked call wrote its result: %v, want %v", test.name, wrote, test.gate)
		}
		if test.planted {
			x.e.fb.remove(upload)
			x.e.fb.remove(result)
		}
		dup, derr := x.p.s.CompleteRead(t.Context(), x.readArgs(pcResult(t, test.rows)))
		if derr != nil {
			t.Errorf("TestCompleteReadRace(%s): duplicate CompleteRead: %v", test.name, derr)
		}
		if test.planted {
			x.e.fb.remove(result)
			x.e.fb.clock.Advance(x.attempt().GetResult().GetExpiresAt().AsTime().Sub(x.e.fb.clock.Now()) + test.past)
		}
		status, _ := x.e.fb.object(rtTxRel(x.id.Transaction, "status.pb"))
		mark := len(x.e.fb.events())
		h.Send()
		err := call.wait(t)
		t.Logf("TestCompleteReadRace(%s): parked CompleteRead err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCompleteReadRace(%s): %s", test.name, msg)
			continue
		}
		pointer := x.e.fb.on(fakeGet, "catalog/current.pb")
		if n := ocSince(x.e, mark).count(fakeGet, func(r fakeRequest) bool { return r.Client == client && pointer(r) }); n != 0 {
			t.Errorf("TestCompleteReadRace(%s): the parked call read the current pointer %d times, want its section's own time", test.name, n)
		}
		if now, _ := x.e.fb.object(rtTxRel(x.id.Transaction, "status.pb")); now.ETag != status.ETag {
			t.Errorf("TestCompleteReadRace(%s): the parked call changed the transaction's status", test.name)
		}
		if _, ok := x.e.fb.object(result); ok == test.planted {
			t.Errorf("TestCompleteReadRace(%s): result present = %v after the parked call, want %v", test.name, ok, !test.planted)
		}
		if st := x.registration(); st == storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestCompleteReadRace(%s): registration is LIVE after the duplicate completed the read", test.name)
		}
		if err == nil && (got.State.Type() != model.ExecutionResultTypeReadComplete || got.State.ReadComplete() != dup.State.ReadComplete()) {
			t.Errorf("TestCompleteReadRace(%s): receipt %+v, want the duplicate's completion %+v", test.name, got.State, dup.State)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestCompleteReadRace(%s): %s", test.name, b)
		}
	}
}

// resultUpload is the layout name of the upload intent of x's read result.
func (x *pcTx) resultUpload() string {
	sum := sha256.Sum256([]byte(genesisLocation(x.e.genesis.Scope, x.dir()+"result.pb")))
	return x.dir() + "uploads/" + hex.EncodeToString(sum[:]) + ".pb"
}

// TestReleaseCloseFailure checks that a registration close that fails after a read completion or a commit saved its
// terminal status neither negates nor hides the outcome: the call returns it, the registration stays open and
// protecting until Release closes it, an ambiguous close keeps the section's gate lease, and the failure is logged.
// It is not parallel: ocLogged swaps the process loggers while it attaches the capture.
func TestReleaseCloseFailure(t *testing.T) {
	tests := []struct {
		name string
		// read completes a read; otherwise a prepared publication commits.
		read  bool
		fault fakeFault
		// proof faults the first read of the saved terminal evidence, before any close is attempted.
		proof bool
		// kept requires the section to keep its gate lease, as an ambiguous write does.
		kept bool
	}{
		{
			name: "Success: a read completion whose registration close never leaves keeps it open and is logged",
			read: true, fault: fakeFault{Unsent: fakeNoConnection},
		},
		{
			name: "Success: a read completion whose registration close is ambiguous keeps it open and the gate held and is logged",
			read: true, fault: fakeFault{Reply: fakeDropped}, kept: true,
		},
		{
			name:  "Success: a commit whose registration close never leaves keeps it open and is logged",
			fault: fakeFault{Unsent: fakeNoConnection},
		},
		{
			name:  "Success: a commit whose registration close is ambiguous keeps it open and the gate held and is logged",
			fault: fakeFault{Reply: fakeDropped}, kept: true,
		},
		{
			name: "Success: a read completion whose evidence cannot be read back keeps the registration open and is logged",
			read: true, proof: true, fault: fakeFault{Unsent: fakeNoConnection},
		},
		{
			name:  "Success: a commit whose evidence cannot be read back keeps the registration open and is logged",
			proof: true, fault: fakeFault{Unsent: fakeNoConnection},
		},
	}

	for _, test := range tests {
		var x *pcTx
		var pp model.PreparedProposal
		outcome := storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE
		if test.read {
			x = pcReader(t)
		} else {
			x = pcWriter(t)
			var err error
			if pp, err = x.p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3))); err != nil {
				t.Errorf("TestReleaseCloseFailure(%s): Prepare: %v", test.name, err)
				continue
			}
			outcome = storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED
		}
		client, registry := x.p.client, x.e.fb.on(fakePut, "control/lifetimes.pb")
		// intent records whether the faulted read is the evidence's first, its intent's.
		var intent bool
		fault := test.fault
		fault.Match = func(r fakeRequest) bool { return r.Client == client && registry(r) }
		if test.proof {
			// The client's first read after its pointer write, if any, and then its terminal status write.
			status, pointer := x.e.fb.on(fakePut, rtTxRel(x.id.Transaction, "status.pb")), x.e.fb.on(fakePut, "catalog/current.pb")
			proof := x.e.fb.on(fakeGet, x.dir()+"intent.pb")
			published, saved := test.read, false
			fault.Match = func(r fakeRequest) bool {
				switch {
				case r.Client != client:
				case !published:
					published = pointer(r)
				case !saved:
					saved = status(r)
				case r.Op == fakeGet:
					intent = proof(r)
					return true
				}
				return false
			}
		}
		armed := x.e.fb.arm(fault)
		ctx, records := ocLogged(t)
		mark := len(x.e.fb.events())

		var err error
		var done bool
		if test.read {
			var got model.Receipt
			got, err = x.p.s.CompleteRead(ctx, x.readArgs(pcResult(t, 2)))
			done = got.State.Type() == model.ExecutionResultTypeReadComplete
		} else {
			var got model.TransactionResult
			got, err = x.p.s.Commit(ctx, catalog.CommitArgs{Proposal: pp, Command: x.cmd, Credential: x.e.access.credential(x.principal)})
			done = got.Type() == model.TransactionResultTypeCommitted
		}
		if err != nil || !done {
			t.Errorf("TestReleaseCloseFailure(%s): got done %v, err %v, want the outcome", test.name, done, err)
			continue
		}
		if a := x.attempt(); a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL || a.GetOutcome() != outcome {
			t.Errorf("TestReleaseCloseFailure(%s): attempt is %v %v, want terminal %v", test.name, a.GetPhase(), a.GetOutcome(), outcome)
		}
		if err := armed.Returned(); err == nil {
			t.Errorf("TestReleaseCloseFailure(%s): the faulted request returned no error", test.name)
		}
		if test.proof && !intent {
			t.Errorf("TestReleaseCloseFailure(%s): the faulted read is not the saved evidence's intent", test.name)
		}
		if st := x.registration(); st != storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestReleaseCloseFailure(%s): registration is %v after its close failed, want LIVE", test.name, st)
		}
		// An unsent close never leaves; a dropped one does. No other registry write is sent.
		j, sent := ocSince(x.e, mark), 0
		if test.kept && !test.proof {
			sent = 1
		}
		if n := j.count(fakePut, registry); n != sent {
			t.Errorf("TestReleaseCloseFailure(%s): sent %d registry writes, want %d: only the faulted close", test.name, n, sent)
		}
		if n := j.count(fakeRelease, x.e.fb.on(fakeRelease, "control/lifetimes.pb")); test.kept && n != 0 {
			t.Errorf("TestReleaseCloseFailure(%s): released the gate lease %d times after an ambiguous registry write, want none", test.name, n)
		}
		if n, all := pcWarnings(records, "catalog: closing a terminal attempt's registration failed", x.id.Transaction); n != 1 {
			t.Errorf("TestReleaseCloseFailure(%s): logged the failed close %d times among %d records, want once", test.name, n, all)
		}

		// Release closes the registration later without changing the outcome.
		x.e.fb.clock.Advance(2 * time.Minute)
		if err := x.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: x.pinned.Registration}); err != nil {
			t.Errorf("TestReleaseCloseFailure(%s): Release: %v", test.name, err)
			continue
		}
		if st := x.registration(); st == storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestReleaseCloseFailure(%s): registration is still LIVE after Release", test.name)
		}
		if a := x.attempt(); a.GetOutcome() != outcome {
			t.Errorf("TestReleaseCloseFailure(%s): Release changed the outcome to %v, want %v", test.name, a.GetOutcome(), outcome)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestReleaseCloseFailure(%s): %s", test.name, b)
		}
	}
}

// pcWarnings drains records and returns how many warnings with message msg name tx, and how many records there were.
func pcWarnings(records chan slog.Record, msg string, tx model.TransactionID) (int, int) {
	n, all := 0, 0
	for {
		select {
		case r := <-records:
			all++
			if r.Level != slog.LevelWarn || r.Message != msg {
				continue
			}
			r.Attrs(func(a slog.Attr) bool {
				if a.Key == "transaction" && a.Value.String() == string(tx) {
					n++
				}
				return true
			})
		default:
			return n, all
		}
	}
}

// TestCommitStoredRevalidation checks how Commit classifies its revalidation of the records Prepare stored. A stored
// inventory rewritten consistently after Prepare, so that every reference and digest still agrees but the candidate
// change no longer verifies, is corrupt metadata, not the caller's invalid argument. A failed read or an ended context while
// revalidating keeps its own classification. Either way the capability stays unused.
func TestCommitStoredRevalidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// forge rewrites stored records after Prepare and points pp at the rewritten ones. The candidate and validation
		// records are inside the proposal's semantic preimage, so only the inventory can be rewritten without a new
		// proposal digest and pointer.
		forge func(x *pcTx, pp *model.PreparedProposal)
		// fault fails Commit's read of the inventory before it is sent.
		fault bool
		// cancel ends Commit's context while its inventory read is in flight.
		cancel   bool
		wantType errors.Type
		perm     rcPermanence
		// retry is whether a retry with a live context commits.
		retry bool
	}{
		{
			name: "Error: a consistently rewritten inventory listing an object outside the output prefixes is corrupt",
			forge: func(x *pcTx, pp *model.PreparedProposal) {
				pp.Inventory = x.seed("objects.pb", &storage.InventoryRecord{
					FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
					Objects: []*storage.Object{{
						Location: genesisLocation(x.e.genesis.Scope, x.dir()+"stray.parquet"), Sha256: hex.EncodeToString(make([]byte, 32)),
						ByteLength: 1, Role: storage.ObjectRole_OBJECT_ROLE_DATA,
					}},
				})
				x.restore(func(p *storage.ProposalRecord) { p.Inventory = pcStoredRef(pp.Inventory) })
			},
			wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:  "Error: an unsent inventory read stays unavailable and leaves the attempt prepared",
			fault: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable, retry: true,
		},
		{
			name:   "Error: an ended context during the inventory read stays canceled and leaves the attempt prepared",
			cancel: true, wantType: errors.TypeCanceled, perm: rcAnyPermanence, retry: true,
		},
	}

	for _, test := range tests {
		x := pcWriter(t)
		pp, err := x.p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Errorf("TestCommitStoredRevalidation(%s): Prepare: %v", test.name, err)
			continue
		}
		lease := x.attempt().GetCapability().GetPublicationLeaseId()
		base, _ := x.e.fb.object("catalog/current.pb")
		if test.forge != nil {
			test.forge(x, &pp)
		}
		client, inventory := x.p.client, x.e.fb.on(fakeGet, x.dir()+"objects.pb")
		var held *fakeArmed
		switch {
		case test.fault:
			x.e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Client == client && inventory(r) }, Unsent: fakeNoConnection})
		case test.cancel:
			held = x.e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Client == client && inventory(r) }, Hold: true})
		}
		mark := len(x.e.fb.events())
		ctx, cancel := context.WithCancel(t.Context())
		args := catalog.CommitArgs{Proposal: pp, Command: x.cmd, Credential: x.e.access.credential(x.principal)}
		call := chGo(t.Context(), func() error {
			_, err := x.p.s.Commit(ctx, args)
			return err
		})
		if held != nil {
			held.InFlight()
			cancel()
		}
		err = call.wait(t)
		cancel()
		if held != nil {
			held.Respond(fakeDropped)
		}
		t.Logf("TestCommitStoredRevalidation(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, true, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCommitStoredRevalidation(%s): %s", test.name, msg)
			continue
		}
		if a := x.attempt(); a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
			t.Errorf("TestCommitStoredRevalidation(%s): attempt is %v, want PREPARED with its capability unused", test.name, a.GetPhase())
		}
		if n := x.acquires(mark, lease); n != 0 {
			t.Errorf("TestCommitStoredRevalidation(%s): acquired the publication lease %d times, want none", test.name, n)
		}
		if current, _ := x.e.fb.object("catalog/current.pb"); string(current.Data) != string(base.Data) {
			t.Errorf("TestCommitStoredRevalidation(%s): the current pointer changed", test.name)
		}
		again, err := x.commit(pp)
		switch {
		case test.retry && (err != nil || again.Type() != model.TransactionResultTypeCommitted):
			t.Errorf("TestCommitStoredRevalidation(%s): retried Commit = (%v, %v), want the commit", test.name, again.Type(), err)
		case !test.retry && errors.Type(errors.Details(err).GetKind()) != test.wantType:
			t.Errorf("TestCommitStoredRevalidation(%s): retried Commit err = %v, want %v again", test.name, err, test.wantType)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestCommitStoredRevalidation(%s): %s", test.name, b)
		}
	}
}

// restore rewrites x's stored proposal record with edit and points its attempt's capability at the rewritten record,
// keeping every digest consistent, as a consistent rewrite of the stored records would.
func (x *pcTx) restore(edit func(p *storage.ProposalRecord)) {
	p := &storage.ProposalRecord{}
	ocDecode(x.t, x.e, x.dir()+"proposal.pb", p)
	edit(p)
	o := x.e.genesis.encode(x.t, x.dir()+"proposal.pb", p, false)
	x.e.fb.seed(o.Rel, o.Raw)
	st := &storage.StatusRecord{}
	rel := rtTxRel(x.id.Transaction, "status.pb")
	ocDecode(x.t, x.e, rel, st)
	ocAttempt(st, x.n()).GetCapability().Proposal = pcStoredRef(rcRef(x.t, o))
	s := x.e.genesis.encode(x.t, rel, st, true)
	x.e.fb.seed(s.Rel, s.Raw)
}

// pcStoredRef is the stored form of ref.
func pcStoredRef(ref model.ObjectRef) *storage.Ref {
	return &storage.Ref{Location: ref.Location, Sha256: hex.EncodeToString(ref.Digest[:])}
}
