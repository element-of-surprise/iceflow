package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// deleteWriter constructs a real prospective plan, identity and held reservation for one fixture DELETE.
// The caller chooses when and against which base to attempt its writer registration.
func (c *ccCase) deleteWriter() (*integrity.DeletePlan, catalog.PinArgs) {
	c.t.Helper()
	ctx := auth.WithPrincipal(c.t.Context(), c.principal)
	cmd := c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders))
	command := cmd.Command()
	cred := c.e.access.credential(c.principal)
	plan, err := integrity.PlanSingleDelete(ctx, integrity.DeletePlanArgs{Store: c.p.s, Credential: cred, Request: command.Request(),
		Limits: integrity.DeleteSelectionLimits{Tables: 2, Participants: 2, Definitions: 2}})
	if err != nil {
		c.t.Fatal(err)
	}
	c.e.access.policy.allow(c.principal, "read", "administer", cmd.Kind())
	now := c.e.fb.clock.Now()
	x := pcTx{t: c.t, e: c.e, p: c.p, principal: c.principal, cmd: cmd}
	x.identify(now)
	ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		c.t.Fatal(err)
	}
	return plan, catalog.PinArgs{Kind: catalog.PinWriter, Command: cmd, Identity: &x.id,
		Credential: cred, Reservation: &ticket, Deadline: now.Add(3 * time.Minute)}
}

// deleteAdmission selects only the external facts required to pin the plan, never a caller-selected command or base.
func deleteAdmission(pin catalog.PinArgs) integrity.DeleteWriterArgs {
	return integrity.DeleteWriterArgs{Identity: *pin.Identity, Reservation: *pin.Reservation, Credential: pin.Credential, Deadline: pin.Deadline}
}

// TestDeleteWriterBindings keeps a genuine ticket and substitutes a DELETE with the same principal, key and target
// but a different predicate. Neither matching participant sets nor a retained plan substitutes for fresh credentials.
func TestDeleteWriterBindings(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	ctx := auth.WithPrincipal(t.Context(), c.principal)
	original, pin := c.deleteWriter()
	command := pin.Command.Command()
	w := command.Request().Wire()
	w.Operations[0].GetDelete().Predicate = &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN), Value: &pb.Scalar_Boolean{Boolean: false},
	}}}
	req, err := model.FreezeRequest(ctx, c.principal, w)
	if err != nil {
		t.Fatal(err)
	}
	other, err := integrity.PlanSingleDelete(ctx, integrity.DeletePlanArgs{Store: c.p.s, Request: req, Credential: pin.Credential,
		Limits: integrity.DeleteSelectionLimits{Tables: 2, Participants: 2, Definitions: 2}})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		plan *integrity.DeletePlan
		cred auth.Credential
		want pb.ErrorKind
	}{
		{"Error: changed predicate under the reserved key", other, pin.Credential, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: no credential retained from planning", original, auth.Credential{}, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED},
		{"Error: credential identifies another principal", original, c.e.access.credential(newTestPrincipal()), pb.ErrorKind_ERROR_KIND_UNAUTHORIZED},
	}
	for _, test := range tests {
		a := deleteAdmission(pin)
		a.Credential = test.cred
		mark := len(c.e.fb.events())
		got, err := test.plan.PinWriter(ctx, a)
		if got.Registration.Attempt != 0 || errors.Details(err).GetKind() != test.want || len(c.e.fb.events()) != mark {
			t.Fatalf("%s: wrong refusal or catalog I/O: %v", test.name, err)
		}
	}
	mark, calls := len(c.e.fb.events()), len(c.e.access.calls())
	mismatch := auth.WithPrincipal(t.Context(), newTestPrincipal())
	if got, err := original.PinWriter(mismatch, deleteAdmission(pin)); got.Registration.Attempt != 0 ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || len(c.e.fb.events()) != mark || len(c.e.access.calls()) != calls {
		t.Fatalf("mismatched context reached credential authentication or catalog storage: %v", err)
	}
	got, err := original.PinWriter(ctx, deleteAdmission(pin))
	if err != nil || got.Registration.Transaction != pin.Identity.Transaction || got.Registration.Attempt != pin.Reservation.Attempt {
		t.Fatalf("refused substitutions consumed the valid admission: %v", err)
	}
	if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: got.Registration, Cause: errors.New("fixture ends before upload")}); err != nil {
		t.Fatal(err)
	}
	if err := c.p.s.ReleaseReservation(ctx, *pin.Reservation); err != nil {
		t.Fatal(err)
	}
}

// TestDeletePlanInterrupted leaves the admitted writer idle before Prepare, with no output, or after a fixture
// payload PUT whose answer was lost. Payload presence, silence and expiry alone must not decide the outcome.
func TestDeletePlanInterrupted(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		reply   fakeReply
		present bool
	}{
		{"Success: interruption before recording an output", fakeAnswered, false},
		{"Success: unanswered output was dropped", fakeDropped, false},
		{"Success: unanswered output was stored", fakeLost, true},
	}
	for _, test := range tests {
		t.Log(test.name)
		c := newCCCase(t, ccTables)
		ctx := auth.WithPrincipal(t.Context(), c.principal)
		plan, pin := c.deleteWriter()
		pinned, err := plan.PinWriter(ctx, deleteAdmission(pin))
		if err != nil {
			t.Fatal(err)
		}
		var rel string
		if test.reply != fakeAnswered {
			x := pcTx{e: c.e, id: *pin.Identity, pinned: pinned}
			rel = ruTableDir(&x, "orders", x.n()) + "data/fixture.parquet"
			loc := genesisLocation(c.e.genesis.Scope, rel)
			data := []byte("opaque output; not a native Parquet fixture")
			obj := catalog.ClosureObject{Role: catalog.RoleData, Ref: model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}}
			if err := c.p.s.RecordUpload(ctx, catalog.UploadArgs{Registration: pinned.Registration, Object: obj}); err != nil {
				t.Fatal(err)
			}
			payload := c.e.fb.client("bounded-fixture-payload", 1)
			c.e.fb.arm(fakeFault{Match: c.e.fb.on(fakePut, rel), Reply: test.reply})
			put := fakePutArgs(loc, data)
			put.IfNoneMatch = true
			if _, err := payload.Put(ctx, put); err == nil {
				t.Fatal("fixture unexpectedly acknowledged payload")
			}
			attempt, err := c.e.scope.IcebergAttempt(ctx, model.NewAttemptKey(pin.Identity.Transaction, x.n()))
			if err != nil {
				t.Fatal(err)
			}
			err = attempt.CheckOutput(ctx, catalog.IcebergReadbackArgs{Get: payload.Get, Bytes: data, Table: ccOrders, Object: obj})
			if test.present && err != nil || !test.present && !blob.MissingObject(err) {
				t.Fatalf("wrong pre-fence readback: %v", err)
			}
		}
		c.checkDeleteFence(pin, pinned)
		if rel != "" {
			if _, ok := c.e.fb.object(rel); ok != test.present {
				t.Fatal("transaction resolution changed fixture payload presence")
			}
		}
	}
}

// checkDeleteFence observes a pending attempt, fails one pointer fence after expiry, then resolves through a
// fresh lease and verifies the uncommitted outcome by key without releasing the original registration or ticket.
func (c *ccCase) checkDeleteFence(pin catalog.PinArgs, pinned catalog.Pinned) {
	c.t.Helper()
	c.checkColdDeleteFence(pin, pinned)
	ctx := auth.WithPrincipal(c.t.Context(), c.principal)
	if _, err := c.p.s.RenewReservation(ctx, *pin.Reservation); rcCheckErr(err, true, errors.TypePreconditionFailed, rcPermanent) != "" {
		c.t.Fatalf("old holder did not refuse renewal of its lapsed ticket before its hard deadline: %v", err)
	}
}

// checkColdDeleteFence drives and independently verifies the same fence without calling the original Store.
func (c *ccCase) checkColdDeleteFence(pin catalog.PinArgs, pinned catalog.Pinned) {
	t := c.t
	t.Helper()
	ctx := auth.WithPrincipal(t.Context(), c.principal)
	tx, n := pin.Identity.Transaction, pinned.Registration.Attempt
	old, _ := c.e.fb.object(currentRel)
	lookup := catalog.LookupArgs{Credential: pin.Credential, Key: pin.Command.Key(), OutcomeOnly: true}
	cold := c.e.open()
	mark := len(c.e.fb.events())
	pending, err := cold.s.Lookup(ctx, lookup)
	if err != nil || pending.Transaction != tx || pending.Attempt != n || pending.State.Type() != model.ExecutionResultTypePending ||
		cwReadsOnly(c.e.fb.events()[mark:]) != nil {
		t.Fatalf("idle holder should still be pending: %v", err)
	}
	var life storage.LifetimesRecord
	ocDecode(t, c.e, rtGate, &life)
	expiry := life.GetReservation().GetExpiresAt().AsTime()
	now := c.e.fb.clock.Now()
	after := expiry.Add(2 * time.Second)
	if !now.Before(expiry) || !after.Before(pin.Deadline) || !after.Before(pin.Reservation.Deadline) {
		t.Fatal("fixture cannot isolate reservation expiry from hard deadlines")
	}
	takePointer := c.e.fb.on(fakeAcquire, currentRel)
	c.e.fb.clock.Advance(expiry.Sub(now))
	mark = len(c.e.fb.events())
	atExpiry, err := cold.s.ResolveTransaction(ctx, tx)
	if rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" || atExpiry.Type() != model.TransactionResultTypeIndeterminate {
		t.Fatalf("reservation not certainly expired yielded a terminal verdict: %+v, %v", atExpiry, err)
	}
	var tookPointer bool
	for _, ev := range c.e.fb.events()[mark:] {
		if ev.Kind == fakeApplied && ev.Status == 201 && ev.Request.Client == cold.client && takePointer(ev.Request) {
			tookPointer = true
		}
		if ev.Kind == fakeSent && (ev.Request.Op == fakePut || ev.Request.Op == fakeDelete) {
			t.Fatal("uncertain expiry changed persistent records")
		}
	}
	if !tookPointer {
		t.Fatalf("uncertain-expiry control did not reach the in-section reservation recheck: %v", err)
	}
	c.e.fb.clock.Advance(after.Sub(c.e.fb.clock.Now()))
	fault := c.e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Client == cold.client && takePointer(r) }, Unsent: fakeNoConnection})
	mark = len(c.e.fb.events())
	unresolved, err := cold.s.ResolveTransaction(ctx, tx)
	if fault.Returned() == nil || rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" ||
		unresolved.Type() != model.TransactionResultTypeIndeterminate {
		t.Fatalf("expiry without a pointer fence yielded a verdict: %+v, %v", unresolved, err)
	}
	for _, ev := range c.e.fb.events()[mark:] {
		if ev.Kind == fakeSent && (ev.Request.Op == fakePut || ev.Request.Op == fakeDelete) {
			t.Fatalf("failed fence sent %v to %s", ev.Request.Op, ev.Request.Name)
		}
	}
	mark = len(c.e.fb.events())
	out, err := cold.s.ResolveTransaction(ctx, tx)
	if err != nil || out.Type() != model.TransactionResultTypeUncommitted || out.Uncommitted().Reason != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE {
		t.Fatalf("fenced attempt without publication: %+v, %v", out, err)
	}
	x := pcTx{t: t, e: c.e, id: *pin.Identity, pinned: pinned}
	proof := x.attempt().GetFenceEvidence()
	if proof.GetPointerEtag() != string(pinned.View.ETag) || !bytes.Equal(proof.GetPointerBytes(), old.Data) ||
		proof.GetPointerSha256() != sha(old.Data) || len(proof.GetAncestry()) != 1 ||
		proof.Ancestry[0].GetSnapshotId() != pinned.View.Pointer.SnapshotID.String() ||
		proof.Ancestry[0].GetSha256() != c.snapshotRef(pinned.View).Sha256 {
		t.Fatal("terminal evidence does not bind the pointer observation to the exact pinned record")
	}
	take, save, release := -1, -1, -1
	statusName := c.e.fb.name(rtTxRel(tx, "status.pb"))
	for _, ev := range c.e.fb.events()[mark:] {
		if ev.Kind != fakeApplied || ev.Request.Client != cold.client || ev.Status < 200 || ev.Status >= 300 {
			continue
		}
		switch {
		case takePointer(ev.Request) && ev.Status == 201 && uuid.UUID(ev.Request.Lease).String() == proof.GetLeaseId():
			take = ev.Seq
		case ev.Request.Op == fakePut && ev.Request.Name == statusName && ev.Request.IfMatch.Valid():
			save = ev.Seq
		case ev.Request.Op == fakeRelease && ev.Request.Name == c.e.fb.name(currentRel) &&
			uuid.UUID(ev.Request.Lease).String() == proof.GetLeaseId():
			release = ev.Seq
		}
	}
	reg := x.registration()
	if take < 0 || save <= take || release <= save ||
		reg != storage.RegistrationState_REGISTRATION_STATE_CLOSED && reg != storage.RegistrationState_REGISTRATION_STATE_UNSPECIFIED {
		t.Fatalf("terminal CAS was not bracketed by the stored lease or registration remained open: %d %d %d %s", take, save, release, reg)
	}
	mark = len(c.e.fb.events())
	got, err := c.e.open().s.Lookup(ctx, lookup)
	if err != nil || got.Transaction != tx || got.Attempt != n || got.State.Type() != model.ExecutionResultTypePublicationComplete {
		t.Fatalf("fresh Store could not verify the fenced outcome: %v", err)
	}
	confirmed := got.State.PublicationComplete().Outcome
	head, _ := c.e.fb.object(currentRel)
	if confirmed.Type() != model.TransactionResultTypeUncommitted || confirmed.Uncommitted() != out.Uncommitted() ||
		head.ETag != old.ETag || cwReadsOnly(c.e.fb.events()[mark:]) != nil {
		t.Fatal("resolution changed the pointer or fresh lookup did not reproduce the fenced outcome")
	}
}

// TestDeletePlanWriterPin changes the pointer between a planned DELETE's admission and registration. Replacing
// only the pointer ETag is safe; an actual successor with unchanged tables must not admit the old plan.
// Neither path uploads. A fresh Store resolves the released attempt by key, not from local admission state.
func TestDeletePlanWriterPin(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		wantErr bool
	}{
		{"Success: same record under a fresh ETag", false},
		{"Error: successor record with unchanged tables", true},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		c := &ccCase{t: t, e: e.rcEnv, p: e.open(), principal: newTestPrincipal()}
		ctx := auth.WithPrincipal(t.Context(), c.principal)
		plan, pin := c.deleteWriter()
		ticket, tx := *pin.Reservation, pin.Identity.Transaction
		c.base = plan.Base()
		ptr, _ := e.fb.object(currentRel)
		replacement := ptr.Data
		if test.wantErr {
			replacement = e.publish(e.fb.clock.Now(), ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV2)).Raw
		}
		gate := e.fb.on(fakeAcquire, rtGate)
		held := e.fb.arm(fakeFault{Hold: true, Match: func(r fakeRequest) bool { return r.Client == c.p.client && gate(r) }})
		registry, _ := e.fb.object(rtGate)
		mark := len(e.fb.events())
		var pinned catalog.Pinned
		call := chGo(ctx, func() error {
			var err error
			pinned, err = plan.PinWriter(ctx, deleteAdmission(pin))
			return err
		})
		held.InFlight()
		tag := e.fb.seed(currentRel, replacement)
		held.Apply()
		held.Respond(fakeAnswered)
		err := call.wait(t)
		gates, puts := 0, 0
		for _, ev := range e.fb.events()[mark:] {
			if ev.Kind != fakeSent || ev.Request.Client != c.p.client {
				continue
			}
			if gate(ev.Request) {
				gates++
			}
			if ev.Request.Op == fakePut {
				puts++
			}
		}
		path := "transactions/" + string(tx) + "/attempts/1/intent.pb"
		lookup := catalog.LookupArgs{Credential: pin.Credential, Key: pin.Command.Key(), OutcomeOnly: true}
		if test.wantErr {
			_, wrote := c.e.fb.object(path)
			after, _ := e.fb.object(rtGate)
			if rcCheckErr(err, true, errors.TypePreconditionFailed, rcPermanent) != "" || wrote || after.ETag != registry.ETag ||
				pinned.Registration.Attempt != 0 || gates != 1 || puts != 0 {
				t.Fatalf("%s: stale pin returned an attempt, persisted intent or wrong refusal: %v", test.name, err)
			}
			ticket, err = c.p.s.RenewReservation(ctx, ticket)
			if err != nil {
				t.Fatalf("%s: stale refusal lost the caller's reservation: %v", test.name, err)
			}
			pending, err := e.open().s.Lookup(ctx, lookup)
			if err != nil || pending.Transaction != tx || pending.Attempt != ticket.Attempt ||
				pending.State.Type() != model.ExecutionResultTypePending {
				t.Fatalf("%s: a refused pin is not a terminal outcome: %v", test.name, err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			var intent storage.IntentRecord
			ocDecode(t, c.e, path, &intent)
			id := c.id(ccOrders)
			want := ckStates(t, c.base.Snapshot.GetTables())
			if gates != 2 || pinned.View.ETag != tag || pinned.Registration.Attempt != 1 || intent.GetBase().GetSha256() != c.snapshotRef(plan.Base()).Sha256 ||
				intent.ConstraintGraphSha256 != want.graph || len(intent.EffectiveReads) != 1 || len(intent.EffectiveWrites) != 1 ||
				intent.EffectiveReads[0].TableUuid != id.String() || intent.EffectiveWrites[0].TableUuid != id.String() ||
				len(intent.DefinitionDigests) != 1 || intent.DefinitionDigests[0].TableUuid != id.String() ||
				ckDigest(t, intent.DefinitionDigests[0].Sha256) != want.sets[id] {
				t.Fatalf("%s: intent does not bind planned participants and base", test.name)
			}
			if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: pinned.Registration, Cause: errors.ErrInvalidArgument(ctx, errors.New("fixture ends before upload"))}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
		receipt, err := e.open().s.Lookup(ctx, lookup)
		if err != nil || receipt.Transaction != tx || receipt.Attempt != ticket.Attempt || receipt.Principal != c.principal ||
			receipt.State.Type() != model.ExecutionResultTypePublicationComplete {
			t.Fatalf("%s: fresh catalog could not resolve the released attempt by key: %v", test.name, err)
		}
		outcome := receipt.State.PublicationComplete().Outcome
		reason := pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
		if test.wantErr {
			reason = pb.ErrorKind_ERROR_KIND_CANCELED
		}
		if outcome.Type() != model.TransactionResultTypeUncommitted || outcome.Uncommitted().Reason != reason {
			t.Fatalf("%s: expected a verified uncommitted outcome with reason %s, got %+v", test.name, reason, outcome)
		}
	}
}

// TestDeletePlanHeadAdvance moves the pointer while the planner's second pointer read is parked. The plan must
// retain the first record and its definitions, not borrow the new head's constraints or claim to keep the head current.
func TestDeletePlanHeadAdvance(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	table := e.tables.Items
	item := ggTable(e, table)
	ptr := e.publish(e.fb.clock.Now(), item)
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	pin := e.cursor(2, table.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	base, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	old := ckStates(t, base.Snapshot.GetTables())
	name := model.NewTableName(table.Namespace, table.Table)
	req, err := model.FreezeRequest(ctx, pin.Principal, &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "advance",
		Deadline: timestamppb.New(pin.Deadline), WriteSet: []*pb.TableIdentifier{ccIdent(name)}, Operations: []*pb.Operation{ccDelete(name)}})
	if err != nil {
		t.Fatal(err)
	}
	item.Constraints = []*pb.Constraint{ckPK(uuid.New().String(), "pk", 1)}
	next := e.publish(e.fb.clock.Now(), item)
	nextDigest := sha256.Sum256(e.snaps[len(e.snaps)-1].Raw)
	pointer, reads := e.fb.name(currentRel), 0
	held := e.fb.arm(fakeFault{Stall: true, Match: func(r fakeRequest) bool {
		if r.Client != p.client || r.Op != fakeGet || r.Name != pointer {
			return false
		}
		reads++
		return reads == 2
	}})
	var plan *integrity.DeletePlan
	call := chGo(ctx, func() error {
		var err error
		// Only the first head fits the zero-definition discovery budget.
		plan, err = integrity.PlanSingleDelete(ctx, integrity.DeletePlanArgs{Store: p.s, Request: req, Credential: pin.Credential,
			Limits: integrity.DeleteSelectionLimits{Tables: 1, Participants: 1}})
		return err
	})
	held.Stalled()
	e.fb.seed(next.Rel, next.Raw)
	held.Send()
	if err := call.wait(t); err != nil || plan == nil {
		t.Fatalf("historical planning failed: %v", err)
	}
	head, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	now := ckStates(t, head.Snapshot.GetTables())
	execution, observed := plan.Execution(), plan.Base()
	set, ok := execution.Sets.Definitions.Get(table.TableID)
	if head.Pointer.Snapshot.Digest != nextDigest || base.Pointer.SnapshotID == head.Pointer.SnapshotID ||
		old.graph == now.graph || old.sets[table.TableID] == now.sets[table.TableID] {
		t.Fatal("pointer did not advance to the fixture's changed definition")
	}
	if observed.Pointer != base.Pointer || observed.ETag != base.ETag || observed.Snapshot.GetID() != base.Snapshot.GetID() ||
		execution.ConstraintGraph != ckDigest(t, old.graph) || !ok || set != old.sets[table.TableID] {
		t.Fatal("planning rebased or mixed definitions between committed records")
	}
}

// TestDeleteTableGrants checks the ACL component of a single-DELETE plan over committed fixture definitions.
// A check-only child needs no caller grant for this execute check, but every potential cascade writer needs WRITE.
func TestDeleteTableGrants(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	parent, child := e.tables.Items, e.tables.OrdersV1
	leaf := child
	leaf.Table, leaf.TableID = "check_only", model.TableID(uuid.New())
	leaf.Metadata.Location = strings.Replace(child.Metadata.Location, "/"+child.Table+"/", "/"+leaf.Table+"/", 1)
	target, cascade, check := ggTable(e, parent), ggTable(e, child), ggTable(e, leaf)
	pin := e.cursor(2, parent.TableID)
	grant := &pb.Grant{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_WRITE}
	target.Acl, cascade.Acl, check.Acl = []*pb.Grant{grant}, nil, nil
	pk, ck := ckPK(uuid.New().String(), "pk", 1), ckPK(uuid.New().String(), "ck", 1)
	target.Constraints = []*pb.Constraint{pk}
	cascade.Constraints = []*pb.Constraint{ck, ckFK(uuid.New().String(), "fk", parent.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_CASCADE)}
	slices.SortFunc(cascade.Constraints, func(a, b *pb.Constraint) int { return strings.Compare(a.Id, b.Id) })
	check.Constraints = []*pb.Constraint{ckFK(uuid.New().String(), "fk", child.TableID, ck.Id, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT)}
	name := model.NewTableName(parent.Namespace, parent.Table)
	req, err := model.FreezeRequest(ctx, pin.Principal, &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "cascade-grant",
		Deadline: timestamppb.New(pin.Deadline), WriteSet: []*pb.TableIdentifier{ccIdent(name)}, Operations: []*pb.Operation{ccDelete(name)}})
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := model.FreezeExecute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	s := attachTableResolver(t, e).s
	access := ckAccess(t, e.access)
	ctx = auth.WithPrincipal(ctx, pin.Principal)
	a := integrity.DeletePlanArgs{Store: s, Request: req, Credential: pin.Credential,
		Limits: integrity.DeleteSelectionLimits{Tables: 4, Definitions: 4, Participants: 3, TableDepth: 1}}
	extra := parent
	extra.Table, extra.TableID = "unrelated", model.TableID(uuid.New())
	extra.Metadata.Location = strings.Replace(parent.Metadata.Location, "/"+parent.Table+"/", "/"+extra.Table+"/", 1)
	command := rtQuery(t, pin.Principal, pin.Deadline).Command()
	query := command.Request().Wire()
	shapes := []struct {
		name string
		edit func(*pb.ExecuteTransactionRequest)
	}{
		{"Error: additional operation", func(w *pb.ExecuteTransactionRequest) { w.Operations = append(w.Operations, ccDelete(name)) }},
		{"Error: projection", func(w *pb.ExecuteTransactionRequest) { w.Results = query.Results }},
		{"Error: query instead of delete", func(w *pb.ExecuteTransactionRequest) { w.Operations = query.Operations }},
		{"Error: additional declared writer", func(w *pb.ExecuteTransactionRequest) {
			w.WriteSet = append(w.WriteSet, ccIdent(model.NewTableName("sales", "extra")))
		}},
		{"Error: declared reader", func(w *pb.ExecuteTransactionRequest) {
			w.ReadSet = []*pb.TableIdentifier{ccIdent(model.NewTableName("sales", "extra"))}
		}},
	}
	for _, shape := range shapes {
		w := req.Wire()
		shape.edit(w)
		rejected := a
		rejected.Request, err = model.FreezeRequest(ctx, pin.Principal, w)
		if err != nil {
			t.Fatalf("%s: malformed fixture: %v", shape.name, err)
		}
		mark, calls := len(e.fb.events()), len(e.access.calls())
		if partial, err := integrity.PlanSingleDelete(ctx, rejected); partial != nil || len(e.fb.events()) != mark || len(e.access.calls()) != calls ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Fatalf("%s: request must not be partially planned: %v", shape.name, err)
		}
	}
	invalid := a
	invalid.Limits.TableDepth = -1
	mark, calls := len(e.fb.events()), len(e.access.calls())
	if partial, err := integrity.PlanSingleDelete(ctx, invalid); partial != nil || len(e.fb.events()) != mark || len(e.access.calls()) != calls ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("invalid traversal limits must fail before authentication or catalog reads: %v", err)
	}
	wantReads := []model.TableID{parent.TableID, child.TableID, leaf.TableID}
	wantWrites := []model.TableID{parent.TableID, child.TableID}
	slices.SortFunc(wantReads, model.TableID.Compare)
	slices.SortFunc(wantWrites, model.TableID.Compare)
	tests := []struct {
		name    string
		acl     []*pb.Grant
		wantErr bool
	}{
		{"Error: target WRITE cannot cover cascade child", nil, true},
		{"Success: both potential writers granted without check-only access", []*pb.Grant{grant}, false},
	}
	for _, test := range tests {
		cascade.Acl = test.acl
		ptr := e.publish(e.fb.clock.Now(), check, target, cascade, ggTable(e, extra))
		e.fb.seed(ptr.Rel, ptr.Raw)
		built, err := integrity.PlanSingleDelete(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		v, plan := built.Base(), built.Execution()
		if !slices.Equal(plan.Sets.Reads.Copy(), wantReads) || !slices.Equal(plan.Sets.Writes.Copy(), wantWrites) {
			t.Fatalf("%s: wrong dependencies from committed FK definitions", test.name)
		}
		want := ckStates(t, v.Snapshot.GetTables())
		if plan.ConstraintGraph != ckDigest(t, want.graph) || plan.Sets.Definitions.Len() != len(wantReads) ||
			plan.Bindings.Len() != len(wantReads) {
			t.Fatalf("%s: incorrect DELETE graph or number of table commitments", test.name)
		}
		for _, tb := range []testBinding{parent, child, leaf} {
			id, ok := plan.Bindings.Get(model.NewTableName(tb.Namespace, tb.Table))
			set, bound := plan.Sets.Definitions.Get(tb.TableID)
			if !ok || id != tb.TableID || !bound || set != want.sets[tb.TableID] {
				t.Fatalf("%s: incorrect name or definition binding for %s", test.name, tb.TableID)
			}
		}
		err = access.CheckExecute(ctx, catalog.ExecuteCheck{Principal: pin.Principal, Command: cmd, Plan: plan, Current: v.Snapshot})
		if (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
}
