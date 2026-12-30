package catalog_test

import (
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/transaction"
)

// singleTableWire binds both fixture queries to the sole declared read source.
func singleTableWire(req *pb.ExecuteTransactionRequest, name *pb.TableIdentifier) {
	req.ReadSet = []*pb.TableIdentifier{name}
	from := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: name}}}
	req.Operations[0].GetQuery().From, req.Results[0].Query.From = from, from
}

// TestPinTableReadExact changes the head after the planning read has taken its bytes but before it returns.
// The table keeps the same name, UUID and metadata: only the exact-base check can refuse this silent rebase.
func TestPinTableReadExact(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	s, _, _ := cursorProvider(t, e, 8)
	ctx := t.Context()
	p := newTestPrincipal()
	e.access.policy.allow(p, "read", model.KindExecute)
	now := e.fb.clock.Now()
	command := rtQuery(t, p, now.Add(9*time.Minute)).Command()
	req := command.Request().Wire()
	name := &pb.TableIdentifier{Namespace: e.tables.Items.Namespace, Name: e.tables.Items.Table}
	singleTableWire(req, name)
	request, err := model.FreezeRequest(ctx, p, req)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := model.FreezeExecute(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	a := catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(p), Deadline: now.Add(5 * time.Minute)}
	id, err := s.Identify(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	a.Deadline = id.Deadline
	held := e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rbCurrent), Hold: true})
	g := context.Pool(ctx).Group()
	var pin catalog.Pinned
	var refusal error
	g.Go(ctx, func(ctx context.Context) error {
		pin, refusal = s.PinTableRead(ctx, id, a)
		return nil
	})
	held.InFlight()
	held.Apply()
	next := e.publish(now, ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV2))
	e.fb.seed(next.Rel, next.Raw)
	held.Respond(fakeAnswered)
	if err := g.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if kind, regs := fakeTypeOf(refusal), len(ggRegistry(t, e).Registrations); kind != errors.TypePreconditionFailed || !pin.Registration.ID.IsZero() || regs != 0 {
		t.Fatalf("changed base: error type %v, registration %v, registry size %d, cause %v", kind, pin.Registration.ID, regs, refusal)
	}
	if _, ok := e.fb.object(rtTxRel(id.Transaction, "attempts/1/intent.pb")); ok {
		t.Fatal("refused base produced an intent")
	}
}

// TestTableProjectionDelivery checks the exact admitted scan binding and the current grant needed to return its batch.
// Withholding rows after evaluation must not change the durable result into a failed or pending attempt. A pin
// already past its evaluator deadline must instead be released before dispatch. Rows beyond the result plan's
// limit must fail before completion; an independent limit on the discarded operation is not a result limit.
func TestTableProjectionDelivery(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name          string
		wantErr       bool
		expired       bool
		limitedResult bool
	}{
		{"Success: the operation limit does not truncate the result query", false, false, false},
		{"Error: grant withdrawn after the table scan", true, false, false},
		{"Error: evaluator deadline elapsed before dispatch", true, true, false},
		{"Error: two table rows exceed the result query limit", true, false, true},
	} {
		epoch := time.Now().UTC()
		if test.expired {
			// Admission uses the catalog's fixture clock; compute uses the returned deadline on the wall clock.
			epoch = epoch.Add(-time.Hour)
		}
		e := newGGEnv(t, ggOptions{epoch: epoch})
		s, _, _ := cursorProvider(t, e, 8)
		ctx, p, now := t.Context(), newTestPrincipal(), e.fb.clock.Now()
		base := rtQuery(t, p, now.Add(9*time.Minute)).Command()
		wire := base.Request().Wire()
		name := &pb.TableIdentifier{Namespace: e.tables.Items.Namespace, Name: e.tables.Items.Table}
		singleTableWire(wire, name)
		wire.Operations[0].GetQuery().Limit = new(uint64)
		if test.limitedResult {
			wire.Results[0].Query.Limit = new(uint64(1))
		}
		req, err := model.FreezeRequest(ctx, p, wire)
		if err != nil {
			t.Fatal(err)
		}
		items := ggTable(e, e.tables.Items)
		items.Acl = []*pb.Grant{{Principal: testPBPrincipal(p), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
		head := e.publish(now, items)
		e.fb.seed(head.Rel, head.Raw)
		e.access.use(ckAccess(t, e.access))
		view, err := s.Current(ctx)
		if err != nil {
			t.Fatal(err)
		}
		call := transaction.ProjectionRead{Store: s, Request: req, Credential: e.access.credential(p),
			Deadline: now.Add(5 * time.Minute), Cleanup: time.Second}
		call.EvaluateTable = func(_ context.Context, in transaction.TableInput, _, _ model.Query) (model.Batch, error) {
			if test.expired {
				t.Fatal("table evaluator dispatched past the pin deadline")
			}
			ref := view.Pointer.Snapshot
			if in.Table.GetID() != e.tables.Items.TableID || in.Snapshot != view.Snapshot.GetID() ||
				in.Record != model.NewObjectKey(ref.Location, ref.Digest) || in.Credential != call.Credential {
				t.Fatal("wrong admitted table, catalog record or credential")
			}
			if test.wantErr && !test.limitedResult {
				items.Acl = nil
				next := e.publish(now, items)
				e.fb.seed(next.Rel, next.Raw)
			}
			return pcBatch(t, 2), nil
		}
		got, err := transaction.RunProjectionRead(ctx, call)
		if test.limitedResult {
			if fakeTypeOf(err) != errors.TypeInternal || got.Transaction != "" || got.Results.Len() != 0 || len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatalf("%s: unexpected receipt, error or retained registration: %v, %v", test.name, got, err)
			}
			outcome, err := s.ReadOutcome(ctx, call.Credential, wire.IdempotencyKey)
			if fakeTypeOf(err) != errors.TypeInternal || outcome.Results.Len() != 0 {
				t.Fatalf("%s: expected stored evaluator failure, got %v, %v", test.name, outcome, err)
			}
			continue
		}
		if test.expired {
			if !errors.Is(err, context.DeadlineExceeded) || got.Transaction != "" || got.Results.Len() != 0 || len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatalf("%s: wrong refusal or retained registration: %v, %v", test.name, got, err)
			}
			outcome, err := s.ReadOutcome(ctx, call.Credential, wire.IdempotencyKey)
			if fakeTypeOf(err) != errors.TypeDeadlineExceeded || outcome.Results.Len() != 0 {
				t.Fatalf("%s: expected stored deadline failure, got %v, %v", test.name, outcome, err)
			}
			continue
		}
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeUnauthorized || got.Transaction != "" || got.Results.Len() != 0 {
				t.Fatalf("%s: wrong delivery outcome: %v, %v", test.name, got, err)
			}
		} else if err != nil || got.Results.Len() != 1 || got.Results.Get(0).NumRows() != 2 {
			t.Fatalf("%s: missing completed rows: %v", test.name, err)
		}
		outcome, err := s.ReadOutcome(ctx, call.Credential, wire.IdempotencyKey)
		if err != nil || outcome.State.Type() != model.ExecutionResultTypeReadComplete || outcome.Results.Len() != 0 {
			t.Fatalf("%s: expected durable read completion without rows: %v", test.name, err)
		}
	}
}

// replayCaller supplies two fresh authentication observations for one synchronous duplicate-command call.
type replayCaller struct {
	catalog.AccessChecker
	first, next model.Principal
	calls       int
}

// Authenticate returns the command owner for Identify, then the fixture's selected principal for result lookup.
func (a *replayCaller) Authenticate(context.Context, auth.Credential) (model.Principal, error) {
	a.calls++
	if a.calls == 1 {
		return a.first, nil
	}
	return a.next, nil
}

// TestProjectionReplayCaller binds an existing command to its original owner across fresh authentications.
// Both principals own a pending identity with the same key; neither schedule should enter the evaluator.
func TestProjectionReplayCaller(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		wantErr bool
	}{
		{"Success: same caller retrieves its pending identity", false},
		{"Error: changed caller cannot retrieve the other pending identity", true},
	} {
		e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
		s := e.open().s
		ctx, owner, other := t.Context(), newTestPrincipal(), newTestPrincipal()
		stop := e.fb.clock.Now().Add(time.Minute)
		original := rtQuery(t, owner, stop)
		request := original.Command()
		key := original.Key()
		var ids []catalog.Identity
		for _, principal := range []model.Principal{owner, other} {
			r, err := model.FreezeRequest(ctx, principal, request.Request().Wire())
			if err != nil {
				t.Fatal(err)
			}
			cmd, err := model.FreezeExecute(ctx, r)
			if err != nil || cmd.Key() != key {
				t.Fatal("seed duplicate key", err)
			}
			id, err := s.Identify(ctx, catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(principal), Deadline: stop})
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		access := &replayCaller{first: owner, next: owner}
		if test.wantErr {
			access.next = other
		}
		e.access.use(access)
		call := transaction.ProjectionRead{Store: s, Request: request.Request(), Credential: e.access.credential(owner),
			Deadline: stop, Cleanup: time.Second, Evaluate: func(context.Context, model.Query) (model.Batch, error) {
				t.Fatal("replayed an existing command")
				return model.Batch{}, nil
			}}
		got, err := transaction.RunProjectionRead(ctx, call)
		if access.calls != 2 || ids[0].Transaction == ids[1].Transaction {
			t.Fatal(test.name, "did not exercise two distinct identities and fresh authentication")
		}
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeUnauthorized || got.Transaction != "" || got.Results.Len() != 0 {
				t.Fatal(test.name, got, err)
			}
		} else if err != nil || got.Transaction != ids[0].Transaction || got.State.Type() != model.ExecutionResultTypePending {
			t.Fatal(test.name, got, err)
		}
	}
}

// TestProjectionReadStore distinguishes pre-admission refusal, stopped computation, and uncertain completion.
// A negative or impossible source-free COUNT or a mismatched schema must fail before any result upload.
// The native smoke target separately runs the two queries.
func TestProjectionReadStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault string
		evals       int
	}{
		{"Error: declared dependency is not source-free", "table", 0},
		{"Error: missing source-free evaluator before identity creation", "no-evaluator", 0},
		{"Error: foreign credential cannot create an identity", "credential", 0},
		{"Error: stopped operation is durably failed", "operation", 1},
		{"Error: recorded missing input is not a missing command identity", "missing-input", 1},
		{"Error: empty evaluator output fails before completion", "invalid", 1},
		{"Error: LIMIT zero on the operation prevents result evaluation", "operation-limit", 1},
		{"Error: result OFFSET excludes the returned source-free row", "result-offset", 2},
		{"Error: negative count is not a completed read", "negative-count", 2},
		{"Error: source-free count cannot exceed one", "excess-count", 2},
		{"Error: unfiltered source-free count cannot be zero", "zero-count", 2},
		{"Error: renamed column in empty result cannot complete", "result-label", 2},
		{"Error: wrong literal type in empty operation stops result evaluation", "operation-type", 1},
		{"Error: oversized source-free result is durably refused before upload", "oversize", 2},
		{"Error: source-free caller credential withdrawn during evaluation", "withdraw", 2},
		{"Error: canceled caller stops before result projection", "cancel", 1},
		{"Error: cancellation during result projection is not a malformed batch", "cancel-result", 2},
		{"Error: missing completion status never becomes a compensating failure", "terminal", 2},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		if test.fault == "oversize" {
			e.resultBytes = 1 // The otherwise valid one-row result cannot fit.
		}
		s, observe, balance := cursorProvider(t, e, 8)
		now, principal := e.fb.clock.Now(), newTestPrincipal()
		e.access.policy.allow(principal, "read", model.KindExecute)
		cmd := rtQuery(t, principal, now.Add(9*time.Minute))
		frozen := cmd.Command()
		req := frozen.Request()
		countFault := test.fault == "negative-count" || test.fault == "excess-count" || test.fault == "zero-count"
		if test.fault == "table" || test.fault == "operation-limit" || test.fault == "result-offset" || countFault {
			wire := req.Wire()
			switch test.fault {
			case "table":
				wire.ReadSet = []*pb.TableIdentifier{{Namespace: "sales", Name: "items"}}
			case "operation-limit":
				wire.Operations[0].GetQuery().Limit = new(uint64)
			case "result-offset":
				wire.Results[0].Query.Offset = 1
			case "negative-count", "excess-count", "zero-count":
				wire.Results[0].Query.Select[0].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
			}
			var err error
			req, err = model.FreezeRequest(ctx, principal, wire)
			if err != nil {
				t.Fatal(err)
			}
		}
		call := transaction.ProjectionRead{Store: s, Request: req, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute), Cleanup: time.Second}
		if test.fault == "credential" {
			call.Credential = e.access.credential(newTestPrincipal())
		}
		count := 0
		var writes int
		status := func(r fakeRequest) bool {
			return r.Client == "borrow" && r.Op == fakePut && strings.HasSuffix(r.Name, "/status.pb")
		}
		call.Evaluate = func(run context.Context, _ model.Query) (model.Batch, error) {
			count++
			if _, ok := run.Deadline(); !ok || run.Err() != nil {
				t.Fatal("compute lacks a live registration deadline")
			}
			switch test.fault {
			case "operation":
				return model.Batch{}, errors.ErrInvalidArgument(run, errors.New("fixture execution failure"))
			case "missing-input":
				return model.Batch{}, errors.E(run, errors.CatCatalog, errors.TypeNotFound, errors.New("fixture input is absent"))
			case "invalid":
				return model.Batch{}, nil
			case "result-label":
				if count == 2 {
					wire := pcBatch(t, 0).Wire()
					wire.Schema.Columns[0].Label = "ONE"
					return model.FreezeBatch(run, wire)
				}
			case "operation-type":
				wire := pcBatch(t, 0).Wire()
				wire.Schema.Columns[0].Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
				return model.FreezeBatch(run, wire)
			case "negative-count", "excess-count", "zero-count":
				if count == 2 {
					wire := pcBatch(t, 1).Wire()
					wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
					wire.Schema.Columns[0].Type = wide
					value := int64(-1)
					if test.fault == "excess-count" {
						value = 2
					} else if test.fault == "zero-count" {
						value = 0
					}
					wire.Rows[0].Values[0] = &pb.Scalar{Type: wide, Value: &pb.Scalar_Integer{Integer: value}}
					return model.FreezeBatch(run, wire)
				}
			case "cancel":
				cancel()
			case "cancel-result":
				if count == 2 {
					cancel()
					return model.Batch{}, nil
				}
			case "withdraw":
				if count == 2 {
					e.access.forget(call.Credential)
				}
			case "terminal":
				if count == 2 {
					writes = len(e.fb.journal(fakeSent, status))
					e.fb.arm(fakeFault{Match: status, Reply: fakeDropped})
				}
			}
			return pcBatch(t, 1), nil
		}
		if test.fault == "no-evaluator" {
			call.Evaluate = nil
		}
		got, err := transaction.RunProjectionRead(ctx, call)
		if err == nil || count != test.evals || got.Results.Len() != 0 || got.Transaction != "" {
			t.Fatalf("%s: %d evaluations, receipt %v, error %v", test.name, count, got, err)
		}
		if test.evals == 0 {
			if len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "borrow" && r.Op == fakePut })) != 0 {
				t.Fatalf("%s: refusal mutated the catalog", test.name)
			}
			continue
		}
		if test.fault == "withdraw" {
			call.Credential = e.access.credential(principal)
		}
		if (countFault || test.fault == "result-label" || test.fault == "operation-type") && len(e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Op == fakePut && strings.HasSuffix(r.Name, "/result.pb")
		})) != 0 {
			t.Fatalf("%s: invalid result payload was sent", test.name)
		}
		lookup := catalog.LookupArgs{Credential: call.Credential, Key: cmd.Key(), OutcomeOnly: true}
		outcome, lookupErr := s.Lookup(t.Context(), lookup)
		recoveryErr := observe()
		regs := ggRegistry(t, e).Registrations
		if test.fault == "terminal" {
			if recoveryErr == nil || len(regs) != 1 || balance()[2] == 0 || len(e.fb.journal(fakeSent, status)) != writes+1 ||
				lookupErr != nil || outcome.State.Type() != model.ExecutionResultTypePending {
				t.Fatalf("%s: uncertain write was settled: %v, lookup %v, %v", test.name, recoveryErr, outcome.State, lookupErr)
			}
			continue
		}
		// Lookup must recover the caller-visible reason, not just any error or a pending result.
		want := errors.TypeInvalidArgument
		if test.fault == "cancel" || test.fault == "cancel-result" {
			want = errors.TypeCanceled
		} else if test.fault == "invalid" || test.fault == "operation-limit" || test.fault == "result-offset" || countFault ||
			test.fault == "result-label" || test.fault == "operation-type" {
			want = errors.TypeInternal
		} else if test.fault == "oversize" {
			want = errors.TypeResourceExhausted
		} else if test.fault == "withdraw" {
			want = errors.TypeUnauthenticated
		} else if test.fault == "missing-input" {
			want = errors.TypeNotFound
			got, found, err := s.Replay(ctx, call.Credential, cmd)
			if !found || fakeTypeOf(err) != want || got.Transaction != "" {
				t.Fatalf("%s: recorded failure mistaken for missing identity: found %t, receipt %v, error %v", test.name, found, got, err)
			}
		}
		if recoveryErr != nil || fakeTypeOf(lookupErr) != want || len(regs) != 0 || balance()[2] != 0 {
			t.Fatalf("%s: stopped read: recovery %v, lookup %v, regs %d", test.name, recoveryErr, lookupErr, len(regs))
		}
	}
}
