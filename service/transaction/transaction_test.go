package transaction

import (
	"reflect"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type evidenceCatalog struct {
	catalog.Repository
	outcome model.TransactionResult
	receipt model.Receipt
	err     error
	lookups int
	args    catalog.LookupArgs
}

func (c *evidenceCatalog) Lookup(_ context.Context, args catalog.LookupArgs) (model.Receipt, error) {
	c.lookups++
	c.args = args
	return c.receipt, c.err
}
func (c *evidenceCatalog) ResolveTransaction(context.Context, model.TransactionID) (model.TransactionResult, error) {
	return c.outcome, c.err
}

// endingReplay ends the calling context before returning one scripted catalog observation.
type endingReplay struct {
	catalog.Repository
	cancel  func()
	observe func(auth.Credential, model.FrozenCommand)
	found   bool
	receipt model.Receipt
	err     error
}

// Replay observes the supplied credential and command, then cancels the caller before returning the scripted evidence.
func (s endingReplay) Replay(_ context.Context, cred auth.Credential, cmd model.FrozenCommand) (model.Receipt, bool, error) {
	s.observe(cred, cmd)
	s.cancel()
	return s.receipt, s.found, s.err
}

// TestCoordinatorReplayCancellation exercises Execute after the caller edits the wire input of an exact-fit frozen
// request. Replay must still use the original identity, deadline and operation. Cancellation distinguishes a clean
// miss from a catalog refusal or verified receipt, and never dispatches an operation.
func TestCoordinatorReplayCancellation(t *testing.T) {
	t.Parallel()
	principal := model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "caller"}
	cred := auth.Credential{Scheme: "fixture", Token: "replay-only"}
	query := &pb.QueryPlan{Select: []*pb.Projection{{Label: "ok", Expression: &pb.Expression{
		Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{
			Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{Boolean: true}}}}}}}
	wire := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "late-replay", Deadline: timestamppb.Now(),
		Operations: []*pb.Operation{{Operation: &pb.Operation_Query{Query: query}}}}
	verified := model.Receipt{Transaction: "recorded", Principal: principal, Attempt: 1}
	verified.State.SetPending(model.Pending{})
	refused := errors.ErrInvalidArgument(t.Context(), errors.New("catalog refused replay"))
	denied := errors.ErrUnauthorized(t.Context(), errors.New("credential did not prove the expected caller"))
	for _, test := range []struct {
		name    string
		found   bool
		receipt model.Receipt
		err     error
		wantErr error
	}{
		{"Error: canceled clean miss cannot become a permanent execution refusal", false, model.Receipt{}, nil, context.Canceled},
		{"Error: denial before identity lookup is not a canceled clean miss", false, model.Receipt{}, denied, denied},
		{"Success: cancellation does not discard a pending receipt", true, verified, nil, nil},
		{"Error: cancellation preserves evidence alongside a catalog failure", true, verified, refused, refused},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		s := endingReplay{cancel: cancel, found: test.found, receipt: test.receipt, err: test.err,
			observe: func(actual auth.Credential, cmd model.FrozenCommand) {
				calls++
				command := cmd.Command()
				if actual != cred || cmd.Kind() != model.KindExecute || cmd.Principal() != principal ||
					cmd.Key() != wire.IdempotencyKey || !cmd.Deadline().Equal(wire.Deadline.AsTime()) ||
					!proto.Equal(command.Request().Wire(), wire) {
					t.Errorf("%s: replay changed the credential, principal or request", test.name)
				}
			}}
		executor := &countingExecutor{}
		a := coordinatorArgs(s, executor)
		a.Limits.RequestBytes = int64(proto.Size(wire))
		c, err := New(ctx, a)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		input := wire.CloneVT()
		request, err := c.FreezeRequest(auth.WithPrincipal(ctx, principal), input)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		input.IdempotencyKey = "edit-replay"
		input.Deadline.Seconds++
		input.Operations[0].GetQuery().Select[0].Label = "no"
		got, err := c.Execute(ctx, cred, request)
		cancel()
		if calls != 1 || executor.calls != 0 {
			t.Errorf("%s: replay calls = %d, executor calls = %d", test.name, calls, executor.calls)
		}
		if !errors.Is(err, test.wantErr) || !reflect.DeepEqual(got, test.receipt) {
			t.Errorf("%s: receipt %v, error %v", test.name, got, err)
		}
	}
}

type countingExecutor struct{ calls int }

func (e *countingExecutor) Run(context.Context, OperationArgs) (OperationResult, error) {
	e.calls++
	return OperationResult{}, nil
}

// coordinatorArgs supplies exact-fit local limits. Its cluster, policy and validator must never be called by lookup.
func coordinatorArgs(store catalog.Repository, executor Executor) NewArgs {
	return NewArgs{Catalog: store, Executor: executor, Cluster: &cluster.Manager{}, Policy: &authorize.Policy{},
		Integrity: &integrity.Validator{}, ResolutionTimeout: time.Minute, TemporaryTotalBytes: 2, TemporaryHeadroomBytes: 1,
		Limits: Limits{Operations: 1, RequestBytes: 1, ResultRows: 1, ResultBytes: 1, StagingBytes: 1, Deadline: time.Second}}
}

// newCoordinator opens admission for evidence operations without a live write authority.
func newCoordinator(t *testing.T, store catalog.Repository, executor Executor) *Coordinator {
	t.Helper()
	c, err := New(t.Context(), coordinatorArgs(store, executor))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestLookupNeverInitiatesExecution checks that an absent key cannot start a transaction.
func TestLookupNeverInitiatesExecution(t *testing.T) {
	t.Parallel()
	missing := errors.E(t.Context(), errors.CatCatalog, errors.TypeNotFound, errors.New("unknown identity"))
	store := &evidenceCatalog{err: missing}
	executor := &countingExecutor{}
	coordinator := newCoordinator(t, store, executor)
	_, err := coordinator.Lookup(t.Context(), catalog.LookupArgs{Key: "key"})
	classified, ok := errors.AsType[errors.Error](err)
	// NotFound tells clients to retry the same key; it is not a terminal noncommit outcome.
	if !ok || classified.Type != errors.TypeNotFound {
		t.Fatalf("lookup classification was lost: %v", err)
	}
	if executor.calls != 0 || store.lookups != 1 {
		t.Fatalf("execution calls=%d lookup calls=%d", executor.calls, store.lookups)
	}
}

// TestLookupPreservesVerifiedReceipt checks same-key lookups with fresh credentials and distinct caller and owner
// identities. A refused row replay and a later observed expiry must both preserve the catalog's committed outcome.
func TestLookupPreservesVerifiedReceipt(t *testing.T) {
	t.Parallel()
	snapshot, err := model.ParseSnapshotID(t.Context(), "00000000-0000-4000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	var outcome model.TransactionResult
	outcome.SetCommitted(model.Committed{Snapshot: snapshot, Sequence: 2, Result: model.ObjectRef{Location: "result"}})
	var state model.ExecutionResult
	state.SetPublicationComplete(model.PublicationComplete{Outcome: outcome})
	owner := model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "owner"}
	caller := model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "caller"}
	verified := model.Receipt{Transaction: "transaction", Principal: owner, Attempt: 1, State: state}
	unsupported := errors.E(t.Context(), errors.CatCatalog, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("row replay is unsupported"), errors.ErrPermanent))

	tests := []struct {
		name        string
		outcomeOnly bool
		token       string
		expired     bool
		err         error
	}{
		{name: "Success: an outcome-only lookup returns the verified receipt", outcomeOnly: true, token: "fixture-one"},
		{name: "Error: an unsupported row replay keeps the verified receipt beside its error", token: "fixture-two", err: unsupported},
		{name: "Success: expired results return the committed receipt without rows", token: "fixture-three", expired: true},
	}
	store := &evidenceCatalog{}
	executor := &countingExecutor{}
	coordinator := newCoordinator(t, store, executor)
	for _, test := range tests {
		want := verified
		want.Expired = test.expired
		store.receipt, store.err = want, test.err
		args := catalog.LookupArgs{Credential: auth.Credential{Scheme: "fixture", Token: test.token},
			ExpectedCaller: caller, Principal: owner, Key: "key", OutcomeOnly: test.outcomeOnly}
		calls := store.lookups
		got, err := coordinator.Lookup(t.Context(), args)
		classified, _ := errors.AsType[errors.Error](err)
		switch {
		case (err == nil) != (test.err == nil) || err != nil && (classified.Type != errors.TypeUnsupportedOperation || !errors.Details(err).GetPermanent()):
			t.Errorf("TestLookupPreservesVerifiedReceipt(%s): got error %v, want %v", test.name, err, test.err)
		case !reflect.DeepEqual(got, want):
			t.Errorf("TestLookupPreservesVerifiedReceipt(%s): got receipt %+v, want %+v", test.name, got, want)
		case store.args != args || store.lookups != calls+1 || executor.calls != 0:
			t.Errorf("%s: expected one catalog lookup with unchanged arguments and no execution", test.name)
		}
	}
}

// TestResolvePreservesIndeterminate checks that an accompanying catalog error does not discard outcome evidence.
func TestResolvePreservesIndeterminate(t *testing.T) {
	t.Parallel()
	var outcome model.TransactionResult
	outcome.SetIndeterminate(model.Indeterminate{Evidence: model.ObjectRef{Location: "evidence"}})
	unavailable := errors.E(t.Context(), errors.CatStorage, errors.TypeTemporaryUnavailable, errors.New("unavailable"))
	coordinator := newCoordinator(t, &evidenceCatalog{outcome: outcome, err: unavailable}, &countingExecutor{})
	got, err := coordinator.Resolve(t.Context(), "transaction")
	if got.Type() != model.TransactionResultTypeIndeterminate {
		t.Fatalf("ambiguous publication was reclassified as %v", got.Type())
	}
	if got.Indeterminate().Evidence.Location != "evidence" {
		t.Fatal("resolution evidence was lost")
	}
	if !errors.Is(err, unavailable) {
		t.Fatalf("resolution transport failure was discarded: %v", err)
	}
}

// TestCoordinatorNew refuses missing clients and infeasible declarations before touching any dependency.
func TestCoordinatorNew(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		edit func(*NewArgs)
	}{
		{"Error: typed nil catalog", func(a *NewArgs) { a.Catalog = (*evidenceCatalog)(nil) }},
		{"Error: typed nil executor", func(a *NewArgs) { a.Executor = (*countingExecutor)(nil) }},
		{"Error: missing ownership manager", func(a *NewArgs) { a.Cluster = nil }},
		{"Error: missing authorization", func(a *NewArgs) { a.Policy = nil }},
		{"Error: missing integrity validator", func(a *NewArgs) { a.Integrity = nil }},
		{"Error: unbounded resolution", func(a *NewArgs) { a.ResolutionTimeout = 0 }},
		{"Error: unbounded operations", func(a *NewArgs) { a.Limits.Operations = 0 }},
		{"Error: unbounded requests", func(a *NewArgs) { a.Limits.RequestBytes = 0 }},
		{"Error: unbounded rows", func(a *NewArgs) { a.Limits.ResultRows = 0 }},
		{"Error: unbounded result bytes", func(a *NewArgs) { a.Limits.ResultBytes = 0 }},
		{"Error: unbounded staging", func(a *NewArgs) { a.Limits.StagingBytes = 0 }},
		{"Error: unbounded deadline", func(a *NewArgs) { a.Limits.Deadline = 0 }},
		{"Error: missing headroom", func(a *NewArgs) { a.TemporaryHeadroomBytes = 0 }},
		{"Error: headroom consumes all space", func(a *NewArgs) { a.TemporaryHeadroomBytes = 2 }},
		{"Error: staging exceeds usable bytes", func(a *NewArgs) { a.Limits.StagingBytes = 2 }},
	} {
		a := coordinatorArgs(&evidenceCatalog{}, &countingExecutor{})
		test.edit(&a)
		c, err := New(t.Context(), a)
		// Construction errors require correcting the wiring, not retrying admission.
		kind, ok := errors.AsType[errors.Error](err)
		if c != nil || !ok || kind.Type != errors.TypeInvalidArgument {
			t.Error(test.name, c, err)
		}
	}
}

// TestCoordinatorMaintain distinguishes malformed commands from unsupported publication without issuing a receipt.
func TestCoordinatorMaintain(t *testing.T) {
	t.Parallel()
	executor := &countingExecutor{}
	store := &evidenceCatalog{}
	c := newCoordinator(t, store, executor)
	var compact, noCompactTable MaintenanceCommand
	compact.SetCompact(Compact{Table: model.TableID{1}})
	noCompactTable.SetCompact(Compact{})
	expire := func(table model.TableID, ids ...int64) MaintenanceCommand {
		var cmd MaintenanceCommand
		cmd.SetExpire(Expire{Table: table, Retain: immutable.NewSlice(ids)})
		return cmd
	}
	table := model.TableID{2}
	ids := make([]int64, 4097)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	for _, test := range []struct {
		name string
		cmd  MaintenanceCommand
		want pb.ErrorKind
	}{
		{"Error: unset command", MaintenanceCommand{}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: compaction without a table", noCompactTable, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: expiration without a table", expire(model.TableID{}, 1), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: expiration without retained snapshots", expire(table), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: repeated retained snapshot", expire(table, 9, 1, 9), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: zero retained snapshot", expire(table, 0), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: retain set over the inventory limit", expire(table, ids...), pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: exact-fit retain set cannot publish", expire(table, ids[:4096]...), pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: targeted compaction cannot publish", compact, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: targeted expiration with unordered retained IDs cannot publish", expire(table, 9, 1), pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
	} {
		got, err := c.Maintain(t.Context(), test.cmd)
		// Neither correcting a malformed request nor enabling publication is a transient retry.
		if d := errors.Details(err); d.GetKind() != test.want || !d.GetPermanent() || !reflect.ValueOf(got).IsZero() {
			t.Errorf("%s: got %+v, %v", test.name, got, err)
		}
	}
	if executor.calls != 0 || store.lookups != 0 {
		t.Fatal("maintenance refusal dispatched work", executor.calls, store.lookups)
	}
}

// TestCoordinatorRequestLimits checks exact-fit wire preparation and independent pre-execution refusals.
func TestCoordinatorRequestLimits(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "user"}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Boolean{Boolean: true}}}}
	q := &pb.Operation{Operation: &pb.Operation_Query{Query: &pb.QueryPlan{Select: []*pb.Projection{{Expression: lit, Label: "ok"}}}}}
	w := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "bounded", Deadline: timestamppb.Now(), Operations: []*pb.Operation{q, q}}
	args := coordinatorArgs(&evidenceCatalog{}, &countingExecutor{})
	args.Limits.Operations, args.Limits.RequestBytes = len(w.Operations), int64(proto.Size(w))
	prep, err := New(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	r, err := prep.FreezeRequest(auth.WithPrincipal(ctx, p), w)
	if err != nil {
		t.Fatal(err)
	}
	size := int64(proto.Size(r.Wire()))
	if err := r.CheckLimits(ctx, 2, size); err != nil {
		t.Fatal("exact fit", err)
	}
	for _, test := range []struct {
		name string
		ops  int
		size int64
	}{
		{"Error: operation over the limit", 1, size},
		{"Error: encoded request one byte too large", 2, size - 1},
	} {
		a := coordinatorArgs(&evidenceCatalog{}, &countingExecutor{})
		a.Limits.Operations, a.Limits.RequestBytes = test.ops, test.size
		c, err := New(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Execute(ctx, auth.Credential{}, r)
		// Reducing the request is necessary; retrying it unchanged cannot fit the same limit.
		kind, ok := errors.AsType[errors.Error](err)
		if got.Transaction != "" || got.State != (model.ExecutionResult{}) || !ok ||
			kind.Type != errors.TypeResourceExhausted || !errors.Is(err, errors.ErrPermanent) {
			t.Error(test.name, got, err)
		}
	}
}

// heldPrincipal delays the transport principal read while the request is in preparation.
type heldPrincipal struct {
	context.Context
	entered, release chan struct{}
}

// Value passes through all lookups except the selected principal observation.
func (h *heldPrincipal) Value(key any) any {
	v := h.Context.Value(key)
	if _, ok := v.(model.Principal); ok {
		close(h.entered)
		<-h.release
	}
	return v
}

// TestFreezeRequestShutdown holds an admitted preparation before it can copy wire data. Shutdown cannot
// finish until it returns, and an ended preparation must not return a frozen request.
func TestFreezeRequestShutdown(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := newCoordinator(t, &evidenceCatalog{}, &countingExecutor{})
	p := model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "user"}
	h := &heldPrincipal{auth.WithPrincipal(ctx, p), make(chan struct{}), make(chan struct{})}
	jobs := context.Pool(ctx).Default().Group()
	jobs.Go(ctx, func(context.Context) error {
		got, err := c.FreezeRequest(h, nil)
		if got != (model.Request{}) || !errors.Is(err, context.Canceled) {
			return errors.New("held preparation did not return cancellation and a zero request")
		}
		return nil
	})
	<-h.entered
	wait, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if err := c.Shutdown(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("shutdown returned before preparation joined: %v", err)
	}
	close(h.release)
	if err := errors.Join(jobs.Wait(ctx), c.Shutdown(ctx)); err != nil {
		t.Fatal(err)
	}
}

// deadlineCatalog captures an evidence call's deadline. When expire is set, it returns the supplied evidence
// alongside the expired context's error.
type deadlineCatalog struct {
	catalog.Repository
	deadline time.Time
	calls    int
	expire   bool
	receipt  model.Receipt
	outcome  model.TransactionResult
}

// Lookup records the effective deadline and returns the fixture receipt without reading any payload.
func (s *deadlineCatalog) Lookup(ctx context.Context, _ catalog.LookupArgs) (model.Receipt, error) {
	s.deadline, _ = ctx.Deadline()
	s.calls++
	if s.expire {
		<-ctx.Done()
	}
	return s.receipt, ctx.Err()
}

// ResolveTransaction records the effective deadline and returns the fixture outcome.
func (s *deadlineCatalog) ResolveTransaction(ctx context.Context, _ model.TransactionID) (model.TransactionResult, error) {
	s.deadline, _ = ctx.Deadline()
	s.calls++
	if s.expire {
		<-ctx.Done()
	}
	return s.outcome, ctx.Err()
}

// TestCoordinatorResolutionDeadline checks the effective deadline on both evidence calls and verifies that a
// coordinator timeout neither cancels the caller nor discards a pending receipt or an indeterminate outcome.
func TestCoordinatorResolutionDeadline(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		wait   time.Duration
		expire bool
	}{
		{"Success: coordinator caps a long caller deadline", time.Hour, false},
		{"Success: caller caps a longer resolution budget", time.Minute, false},
		{"Error: expired resolution budget retains observed evidence", 5 * time.Second, true},
	} {
		s := &deadlineCatalog{expire: test.expire}
		s.receipt = model.Receipt{Transaction: "pending", Attempt: 1}
		s.receipt.State.SetPending(model.Pending{})
		s.outcome.SetIndeterminate(model.Indeterminate{Evidence: model.ObjectRef{Location: "unsettled"}})
		a := coordinatorArgs(s, &countingExecutor{})
		a.ResolutionTimeout = 2 * time.Minute
		var wantErr error
		if test.expire {
			a.ResolutionTimeout, wantErr = time.Millisecond, context.DeadlineExceeded
		}
		c, err := New(t.Context(), a)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		stop := start.Add(test.wait)
		ctx, cancel := context.WithDeadline(t.Context(), stop)
		for _, lookup := range []bool{false, true} {
			s.calls, s.deadline = 0, time.Time{}
			if lookup {
				var got model.Receipt
				got, err = c.Lookup(ctx, catalog.LookupArgs{Key: "pending"})
				if !reflect.DeepEqual(got, s.receipt) {
					t.Error(test.name, "lost lookup receipt", got)
				}
			} else {
				var got model.TransactionResult
				got, err = c.Resolve(ctx, "pending")
				if !reflect.DeepEqual(got, s.outcome) {
					t.Error(test.name, "lost resolution outcome", got)
				}
			}
			earliest, latest := start.Add(a.ResolutionTimeout), time.Now().Add(a.ResolutionTimeout)
			if stop.Before(earliest) {
				earliest, latest = stop, stop
			}
			if !errors.Is(err, wantErr) || ctx.Err() != nil || s.calls != 1 || s.deadline.Before(earliest) || s.deadline.After(latest) {
				cancel()
				t.Fatal(test.name, lookup, s.deadline, err)
			}
		}
		cancel()
	}
}

// heldResolution holds two independent observations across shutdown until the test releases each one's I/O.
type heldResolution struct {
	catalog.Repository
	entered, canceled, release   chan struct{}
	lookupEntered, lookupRelease chan struct{}
	receipt                      model.Receipt
}

// Lookup returns the fixture receipt alongside cancellation only after the test releases the lookup.
func (s *heldResolution) Lookup(ctx context.Context, _ catalog.LookupArgs) (model.Receipt, error) {
	close(s.lookupEntered)
	<-ctx.Done()
	<-s.lookupRelease
	return s.receipt, ctx.Err()
}

// ResolveTransaction stays admitted after observing cancellation until its simulated I/O has actually joined.
func (s *heldResolution) ResolveTransaction(ctx context.Context, _ model.TransactionID) (model.TransactionResult, error) {
	close(s.entered)
	<-ctx.Done()
	close(s.canceled)
	<-s.release
	var outcome model.TransactionResult
	outcome.SetIndeterminate(model.Indeterminate{Evidence: model.ObjectRef{Location: "unsettled"}})
	return outcome, ctx.Err()
}

// TestCoordinatorShutdown releases two evidence reads in both orders and requires shutdown on either copy
// to join both without losing the indeterminate outcome or pending receipt.
func TestCoordinatorShutdown(t *testing.T) {
	t.Parallel()
	for _, lookupFirst := range []bool{false, true} {
		checkShutdownJoin(t, lookupFirst)
	}
}

// checkShutdownJoin keeps the second read held after the first caller returns and checks admission stays closed.
func checkShutdownJoin(t *testing.T, lookupFirst bool) {
	t.Helper()
	s := &heldResolution{entered: make(chan struct{}), canceled: make(chan struct{}), release: make(chan struct{}),
		lookupEntered: make(chan struct{}), lookupRelease: make(chan struct{}), receipt: model.Receipt{Transaction: "pending", Attempt: 2}}
	s.receipt.State.SetPending(model.Pending{})
	c := newCoordinator(t, s, &countingExecutor{})
	other := *c
	ctx := t.Context()
	jobs := context.Pool(ctx).Default().Group()
	resolved, lookedUp := make(chan struct{}), make(chan struct{})
	jobs.Go(ctx, func(ctx context.Context) error {
		defer close(resolved)
		result, err := c.Resolve(ctx, "pending")
		if !errors.Is(err, context.Canceled) || result.Type() != model.TransactionResultTypeIndeterminate ||
			result.Indeterminate().Evidence.Location != "unsettled" {
			return errors.New("shutdown changed catalog resolution evidence")
		}
		return nil
	})
	<-s.entered
	jobs.Go(ctx, func(ctx context.Context) error {
		defer close(lookedUp)
		receipt, err := other.Lookup(ctx, catalog.LookupArgs{Key: "pending"})
		if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(receipt, s.receipt) {
			return errors.New("shutdown changed catalog lookup evidence")
		}
		return nil
	})
	<-s.lookupEntered
	wait, cancel := context.WithCancel(ctx)
	cancel()
	if err := other.Shutdown(wait); !errors.Is(err, context.Canceled) {
		t.Errorf("shutdown wait: %v", err)
	}
	<-s.canceled
	first, returned, last := s.release, resolved, s.lookupRelease
	if lookupFirst {
		first, returned, last = s.lookupRelease, lookedUp, s.release
	}
	close(first)
	<-returned
	deadline, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if err := c.Shutdown(deadline); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("shutdown failed to wait for second read (lookup first=%t): %v", lookupFirst, err)
	}
	for _, test := range []struct {
		name string
		call func() error
	}{
		{"Error: wire preparation after shutdown precedes missing principal", func() error { _, err := c.FreezeRequest(ctx, nil); return err }},
		{"Error: execute after shutdown", func() error { _, err := c.Execute(ctx, auth.Credential{}, model.Request{}); return err }},
		{"Error: lookup after shutdown", func() error { _, err := c.Lookup(ctx, catalog.LookupArgs{}); return err }},
		{"Error: resolve after shutdown", func() error { _, err := c.Resolve(ctx, "pending"); return err }},
		{"Error: grants after shutdown", func() error { _, err := c.ReplaceGrants(ctx, auth.Credential{}, nil); return err }},
		{"Error: maintenance after shutdown", func() error { _, err := c.Maintain(ctx, MaintenanceCommand{}); return err }},
	} {
		// Closed admission is retryable elsewhere; a malformed request cannot take precedence over it.
		kind, ok := errors.AsType[errors.Error](test.call())
		if !ok || kind.Type != errors.TypeTemporaryUnavailable {
			t.Error(test.name, kind)
		}
	}
	close(last)
	if err := errors.Join(c.Shutdown(ctx), jobs.Wait(ctx)); err != nil {
		t.Fatal(err)
	}
}
