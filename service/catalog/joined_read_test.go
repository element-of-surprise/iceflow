package catalog_test

import (
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/transaction"
)

// joinedWire binds both fixture plans to the same direct equality join, in reverse declaration order.
func joinedWire(wire *pb.ExecuteTransactionRequest) {
	items := &pb.TableIdentifier{Namespace: "sales", Name: "items"}
	orders := &pb.TableIdentifier{Namespace: "sales", Name: "orders"}
	scan := func(n *pb.TableIdentifier) *pb.Relation {
		return &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: n}}}
	}
	key := func(binding string) *pb.Expression {
		c := &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_FieldId{FieldId: 1}}
		return &pb.Expression{Node: &pb.Expression_Column{Column: c}}
	}
	eq := &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{key("orders"), key("items")}}
	from := &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: pb.JoinKind_JOIN_KIND_INNER, Left: scan(orders),
		Right: scan(items), Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: eq}}}}}
	wire.ReadSet = []*pb.TableIdentifier{items, orders}
	wire.Operations[0].GetQuery().From, wire.Results[0].Query.From = from, from
}

// TestPinJoinedRead requires one exact snapshot for two UUIDs in one ordinary durable registration.
// Neither a mismatched request, a different principal nor a moved head may leave an attempt intent.
func TestPinJoinedRead(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault string
		wantErr     bool
	}{
		{"Success: both sources in one exact pin", "", false},
		{"Success: LEFT join protects both sources", "outer", false},
		{"Success: stopped first attempt cannot be replaced with stale admission", "stale", false},
		{"Success: pin remains historical after a grant is withdrawn", "revoked", false},
		{"Error: wrong credential", "credential", true},
		{"Error: no read grant on left source", "left", true},
		{"Error: no read grant on right source", "right", true},
		{"Error: LEFT join requires the right read grant", "outer-denied", true},
		{"Error: absent declared table also denies access", "missing", true},
		{"Error: result only scans one source", "result", true},
		{"Error: declared set names a different second table", "declared", true},
		{"Error: same tables on a moved head", "advanced", true},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		s, _, _ := cursorProvider(t, e, 8)
		ctx, p, now := t.Context(), newTestPrincipal(), e.fb.clock.Now()
		e.access.policy.allow(p, "read", model.KindExecute)
		base := rtQuery(t, p, now.Add(9*time.Minute)).Command()
		wire := base.Request().Wire()
		joinedWire(wire)
		switch test.fault {
		case "outer", "outer-denied":
			wire.Operations[0].GetQuery().From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_LEFT
		case "result":
			wire.Results[0].Query.From = wire.Operations[0].GetQuery().From.GetJoin().Right
		case "declared":
			wire.ReadSet[1] = &pb.TableIdentifier{Namespace: "sales", Name: "elsewhere"}
		}

		request, err := model.FreezeRequest(ctx, p, wire)
		if err != nil {
			t.Fatalf("%s: freeze: %v", test.name, err)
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
		itemTable, orderTable := ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV2)
		read := &pb.Grant{Principal: testPBPrincipal(p), Permission: pb.TablePermission_TABLE_PERMISSION_READ}
		if test.fault != "right" && test.fault != "outer-denied" {
			itemTable.Acl = []*pb.Grant{read}
		}
		if test.fault != "left" {
			orderTable.Acl = []*pb.Grant{read}
		}
		entries := []*storage.CatalogTable{itemTable, orderTable}
		if test.fault == "missing" {
			entries = entries[:1]
		}
		head := e.publish(now, entries...)
		e.fb.seed(head.Rel, head.Raw)
		e.access.use(ckAccess(t, e.access))
		before, calls := len(e.fb.events()), len(e.access.calls())
		var pin catalog.Pinned
		if test.fault == "advanced" {
			held := e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rbCurrent), Hold: true})
			g := context.Pool(ctx).Group()
			g.Go(ctx, func(ctx context.Context) error {
				pin, err = s.PinJoinedRead(ctx, id, a)
				return nil
			})
			held.InFlight()
			held.Apply()
			next := e.publish(now, itemTable, orderTable)
			e.fb.seed(next.Rel, next.Raw)
			held.Respond(fakeAnswered)
			if cause := g.Wait(ctx); cause != nil {
				t.Fatal(cause)
			}
		} else {
			if test.fault == "credential" {
				a.Credential = e.access.credential(newTestPrincipal())
			}
			pin, err = s.PinJoinedRead(ctx, id, a)
		}
		_, intent := e.fb.object(rtTxRel(id.Transaction, "attempts/1/intent.pb"))
		if (err != nil) != test.wantErr || intent == test.wantErr || pin.Registration.ID.IsZero() != test.wantErr {
			t.Fatalf("%s: intent=%t, registration=%s, err=%v", test.name, intent, pin.Registration.ID, err)
		}
		if test.wantErr {
			switch test.fault {
			case "left", "right", "outer-denied", "missing":
				if fakeTypeOf(err) != errors.TypeUnauthorized {
					t.Fatalf("%s: wrong grant refusal: %v", test.name, err)
				}
			case "advanced":
				if fakeTypeOf(err) != errors.TypePreconditionFailed {
					t.Fatalf("%s: wrong moved-head refusal: %v", test.name, err)
				}
			case "credential", "result", "declared":
				if len(e.fb.events()) != before {
					t.Fatalf("%s: refused request touched storage", test.name)
				}
			}
			if len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatalf("%s: unexpected live registration", test.name)
			}
			if test.fault == "advanced" {
				got, err := s.ReadOutcome(ctx, a.Credential, cmd.Key())
				if err != nil || got.Attempt != 0 || got.State.Type() != model.ExecutionResultTypePending {
					t.Fatalf("%s: moved head alone decided admission: %v", test.name, err)
				}
				e.fb.clock.Advance(id.Deadline.Sub(now) + time.Second)
				if err := s.RetireUnstartedRead(ctx, cmd, a.Credential); err != nil {
					t.Fatalf("%s: expired key could not be retired: %v", test.name, err)
				}
				if _, err := s.ReadOutcome(ctx, a.Credential, cmd.Key()); fakeTypeOf(err) != errors.TypeDeadlineExceeded {
					t.Fatalf("%s: lost durable admission failure: %v", test.name, err)
				}
			}
			continue
		}
		want := []model.TableID{e.tables.Items.TableID, e.tables.OrdersV2.TableID}
		slices.SortFunc(want, model.TableID.Compare)
		grantChecks := 0
		for _, call := range e.access.calls()[calls:] {
			if call.Op == "read" {
				if !slices.Equal(call.Sources, want) || call.Principal != p || call.Current.GetID() != pin.View.Snapshot.GetID() {
					t.Fatalf("%s: incomplete grant check", test.name)
				}
				grantChecks++
			}
		}
		if grantChecks < 2 {
			t.Fatalf("%s: missing planning or admission grant check", test.name)
		}
		reads := pin.Registration.Dependencies.Reads
		if reads.Len() != 2 || reads.Get(0) != want[0] || reads.Get(1) != want[1] || len(ggRegistry(t, e).Registrations) != 1 {
			t.Fatalf("%s: incomplete common registration", test.name)
		}
		var stored storage.IntentRecord
		ocDecode(t, e.rcEnv, rtTxRel(id.Transaction, "attempts/1/intent.pb"), &stored)
		if len(stored.EffectiveReads) != 2 || len(stored.EffectiveWrites) != 0 || len(stored.DefinitionDigests) != 2 ||
			stored.GetBase().GetSnapshotId() != pin.View.Snapshot.GetID().String() {
			t.Fatalf("%s: stored intent does not bind the two-source read", test.name)
		}
		for i, id := range want {
			if stored.EffectiveReads[i].TableUuid != id.String() || stored.DefinitionDigests[i].TableUuid != id.String() {
				t.Fatalf("%s: stored intent omits source or definition %s", test.name, id)
			}
		}
		if test.fault == "stale" {
			if err := s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration, Cause: errors.New("fixture evaluator stopped")}); err != nil {
				t.Fatal(err)
			}
			again, err := s.PinJoinedRead(ctx, id, a)
			if fakeTypeOf(err) != errors.TypeAlreadyExists || !again.Registration.ID.IsZero() {
				t.Fatalf("%s: replaced a stopped attempt: %v", test.name, err)
			}
			if _, ok := e.fb.object(rtTxRel(id.Transaction, "attempts/2/intent.pb")); ok {
				t.Fatal("stale handle produced a second intent")
			}
			continue
		}
		if test.fault == "revoked" {
			itemTable.Acl = nil
			next := e.publish(now, itemTable, orderTable)
			e.fb.seed(next.Rel, next.Raw)
		}
		args := catalog.CompleteReadArgs{Pin: pin, Identity: id, Command: cmd, Result: pcResult(t, 2)}
		done, started, err := s.CompleteReadForCaller(ctx, args, a.Credential)
		if !started {
			t.Fatalf("%s: did not reach completion: %v", test.name, err)
		}
		if test.fault == "revoked" {
			if fakeTypeOf(err) != errors.TypeUnauthorized || done.Transaction != "" || done.Results.Len() != 0 {
				t.Fatalf("%s: denied delivery exposed a receipt or wrong classification: %v", test.name, err)
			}
			done, err = s.ReadOutcome(ctx, a.Credential, cmd.Key())
			if err != nil || done.State.Type() != model.ExecutionResultTypeReadComplete || done.Results.Len() != 0 {
				t.Fatalf("%s: withheld rows are not an aborted read: %v", test.name, err)
			}
		} else if err != nil || done.State.Type() != model.ExecutionResultTypeReadComplete || done.Results.Len() != args.Result.Len() {
			t.Fatalf("%s: no completed result: %v", test.name, err)
		}
	}
}

// TestJoinedProjectionStore checks coordinator dispatch, source order and record identity. The evaluator is
// a fixture, not native compute. An impossible inner join cannot complete with rows. An existing identity
// never evaluates again, even if delivery was denied.
func TestJoinedProjectionStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault string
		wantErr     bool
	}{
		{"Success: both bindings passed to one evaluation", "", false},
		{"Error: no join evaluator", "disabled", true},
		{"Error: mismatched query sources", "mismatch", true},
		{"Error: left source loses read grant during evaluation", "withdraw", true},
		{"Error: caller credential withdrawn before completion", "token", true},
		{"Error: evaluator failure closes the durable attempt", "evaluate", true},
		{"Error: oversized result refused before completion writes", "oversize", true},
		{"Error: evaluator returns rows for an inner join on false", "unmatched", true},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
		s, _, _ := cursorProvider(t, e, 8)
		ctx, p, now := t.Context(), newTestPrincipal(), e.fb.clock.Now()
		base := rtQuery(t, p, now.Add(9*time.Minute)).Command()
		wire := base.Request().Wire()
		joinedWire(wire)
		if test.fault == "mismatch" {
			wire.Results[0].Query.From = wire.Operations[0].GetQuery().From.GetJoin().Left
		} else if test.fault == "unmatched" {
			wire.Results[0].Query.From.GetJoin().Predicate = &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
				Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{},
			}}}
		}
		req, err := model.FreezeRequest(ctx, p, wire)
		if err != nil {
			t.Fatal(err)
		}
		items, orders := ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV2)
		read := &pb.Grant{Principal: testPBPrincipal(p), Permission: pb.TablePermission_TABLE_PERMISSION_READ}
		items.Acl, orders.Acl = []*pb.Grant{read}, []*pb.Grant{read}
		head := e.publish(now, items, orders)
		e.fb.seed(head.Rel, head.Raw)
		e.access.use(ckAccess(t, e.access))
		call := transaction.ProjectionRead{Store: s, Request: req, Credential: e.access.credential(p),
			Deadline: now.Add(5 * time.Minute), Cleanup: time.Second}
		evals := 0
		if test.fault != "disabled" {
			call.EvaluateJoin = func(run context.Context, input transaction.JoinedInput, op, result model.Query) (model.Batch, error) {
				evals++
				view, err := s.Current(run)
				if err != nil {
					t.Fatal(err)
				}
				ref := view.Pointer.Snapshot
				if input.Tables[0].GetID() != e.tables.OrdersV2.TableID || input.Tables[1].GetID() != e.tables.Items.TableID ||
					input.Snapshot != view.Snapshot.GetID() || input.Record != model.NewObjectKey(ref.Location, ref.Digest) ||
					input.Credential != call.Credential ||
					op.Wire().GetFrom().GetJoin() == nil || result.Wire().GetFrom().GetJoin() == nil {
					t.Fatalf("%s: wrong join binding", test.name)
				}
				if test.fault == "withdraw" {
					orders.Acl = nil
					next := e.publish(now, items, orders)
					e.fb.seed(next.Rel, next.Raw)
				}
				if test.fault == "token" {
					e.access.forget(input.Credential)
				}
				if test.fault == "evaluate" {
					return model.Batch{}, errors.ErrInvalidArgument(run, errors.New("fixture evaluator refusal"))
				}
				if test.fault == "oversize" {
					return pcBatch(t, 1001), nil
				}
				return pcBatch(t, 2), nil
			}
		}
		before := len(e.fb.events())
		got, err := transaction.RunProjectionRead(ctx, call)
		if (err != nil) != test.wantErr || test.wantErr && (got.Results.Len() != 0 || got.Transaction != "") {
			t.Fatalf("%s: receipt %v, error %v", test.name, got, err)
		}
		if test.fault == "disabled" || test.fault == "mismatch" {
			if evals != 0 || len(e.fb.events()) != before {
				t.Fatalf("%s: rejected shape touched catalog or evaluator", test.name)
			}
			continue
		}
		if test.fault == "withdraw" && fakeTypeOf(err) != errors.TypeUnauthorized || !test.wantErr && got.Results.Len() != 1 {
			t.Fatalf("%s: unexpected delivery branch: %v", test.name, err)
		}
		if test.fault == "token" || test.fault == "evaluate" || test.fault == "oversize" || test.fault == "unmatched" {
			want := errors.TypeInvalidArgument
			if test.fault == "token" {
				want = errors.TypeUnauthenticated
				call.Credential = e.access.credential(p)
			} else if test.fault == "oversize" {
				want = errors.TypeResourceExhausted
			} else if test.fault == "unmatched" {
				want = errors.TypeInternal
			}
			if fakeTypeOf(err) != want || len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatalf("%s: wrong cause or surviving registration: %v", test.name, err)
			}
			outcome, err := s.ReadOutcome(ctx, call.Credential, wire.IdempotencyKey)
			if fakeTypeOf(err) != want || outcome.Results.Len() != 0 {
				t.Fatalf("%s: failed read was not durably stopped: %v", test.name, err)
			}
		}
		replay, err := transaction.RunProjectionRead(ctx, call)
		if err == nil || replay.Results.Len() != 0 || evals != 1 {
			t.Fatalf("%s: existing identity replayed or returned rows: %v", test.name, err)
		}
	}
}
