//go:build iceflow_duckdb_interop

package catalog_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"testing"
	"time"
	"uuid"

	iceberg "github.com/apache/iceberg-go"
	_ "github.com/duckdb/duckdb-go/v2"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// TestNativeDeletePlanPreview keeps the planned base pinned while the head advances to unreadable native metadata
// and then revokes READ. Preview must still read the old table, but may never use the old grant.
func TestNativeDeletePlanPreview(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	var list bytes.Buffer
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	tb, _ := seedManifestTable(t, e, e.tables.Items, list.Bytes())
	pin := e.cursor(2, tb.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	entry := ggTable(e, tb)
	entry.Acl = []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	ptr := e.publish(e.fb.clock.Now(), entry)
	e.fb.seed(ptr.Rel, ptr.Raw)
	pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[3])
	e.access.use(ckAccess(t, e.access))
	p := attachTableResolver(t, e)
	root := ptProtect(t, p, pin, 8, 1)
	defer func() {
		if err := root.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	c := ccCase{t: t, e: e.rcEnv, p: p, principal: pin.Principal}
	name := model.NewTableName(tb.Namespace, tb.Table)
	command := c.execute([]model.TableName{name}, ccDelete(name)).Command()
	limits := integrity.DeleteSelectionLimits{Tables: 1, Participants: 1, InputRows: 1, Rows: 1, Edges: 1, Work: 1}
	plan, err := integrity.PlanSingleDelete(ctx, integrity.DeletePlanArgs{Store: p.s, Credential: pin.Credential, Request: command.Request(), Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	a := nativePreviewArgs(t, e, pin, crClient)
	broken, _ := seedManifestTable(t, e, tb, []byte("not an Avro manifest list"))
	entry = ggTable(e, broken)
	entry.Acl = []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	ptr = e.publish(e.fb.clock.Now(), entry)
	e.fb.seed(ptr.Rel, ptr.Raw)
	got, err := plan.Preview(ctx, a)
	if err != nil || got == nil || got.Preview.Changed().Len() != 0 {
		t.Fatalf("historical empty table was not readable after head advance: %v", err)
	}
	entry.Acl = nil
	ptr = e.publish(e.fb.clock.Now(), entry)
	e.fb.seed(ptr.Rel, ptr.Raw)
	rev, reads := ptRevision(t, e), crGets(e)
	got, err = plan.Preview(ctx, a)
	if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED || ptRevision(t, e) != rev || crGets(e) != reads {
		t.Fatalf("revoked planned read reused an old grant or reached registration/payload I/O: %v", err)
	}
}

// nativePreviewArgs allocates a test-owned isolated engine and protected native reader with its own named client.
func nativePreviewArgs(t *testing.T, e *ggEnv, pin catalog.PinArgs, client string) integrity.DeletePreviewArgs {
	t.Helper()
	ctx := t.Context()
	store := e.fb.client(client, 1)
	tables, err := tableio.New(ctx, tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 4), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sqldb.Open("duckdb", "?threads=1&enable_external_access=false&memory_limit=32MiB&max_temp_directory_size=0B",
		sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 4, Depth: 3})
	if err != nil {
		t.Fatal(err)
	}
	return integrity.DeletePreviewArgs{Tables: tables, Database: db, Compiler: compiler, Credential: pin.Credential,
		Deadline: pin.Deadline, CloseTimeout: time.Second, Bytes: sizes.MiB}
}

// TestNativeDeleteBeforePrepare leaves an exact-base writer idle after an empty build or after an unanswered
// create of its last native output. Neither complete nor incomplete payload readback decides the durable outcome.
func TestNativeDeleteBeforePrepare(t *testing.T) {
	t.Parallel()
	for _, reply := range []fakeReply{fakeAnswered, fakeDropped, fakeLost} {
		nativeDeleteInterruption(t, reply, nativeBeforePrepare)
	}
}

// TestNativeDeleteDeclaration holds one upload-intent create until after the call returns. Only a late final
// declaration completes the observed set. Neither another descriptor nor a payload can be sent by observation.
func TestNativeDeleteDeclaration(t *testing.T) {
	t.Parallel()
	for _, cut := range []nativeCut{nativeLateDeclaration, nativeFinalDeclaration} {
		nativeDeleteInterruption(t, fakeLost, cut)
	}
}

// TestNativeDeletePrepared leaves the writer idle after real Prepare, without calling Commit. Its fixture
// installs the exact locally validated inventory and receipt in fake storage, not through a production uploader.
func TestNativeDeletePrepared(t *testing.T) {
	t.Parallel()
	for _, reply := range []fakeReply{fakeAnswered, fakeLost} {
		nativeDeleteInterruption(t, reply, nativePreparedIdle)
	}
}

// TestNativeDeleteRenewedPrepare maintains the registration and lane past the original handle's conservative
// expiry. The bound prepare operation must renew the same live registration and use its new expiry.
func TestNativeDeleteRenewedPrepare(t *testing.T) {
	t.Parallel()
	nativeDeleteInterruption(t, fakeLost, nativeRenewedPrepare)
}

// TestNativeDeletePublisherDenied withdraws the fixture publisher's publication-stage grant after Prepare.
// Neither the real Commit nor a fresh Store may treat the validated survivor as installed.
func TestNativeDeletePublisherDenied(t *testing.T) {
	t.Parallel()
	nativeDeleteInterruption(t, fakeLost, nativePublisherDenied)
}

// TestNativeDeletePointerReplyLost loses the reply to the single applied pointer PUT under fixture policy.
// Fresh Stores must verify the committed outcome and read both original rows at the predecessor, but only the
// survivor at the DELETE head, without rolling back the pointer.
func TestNativeDeletePointerReplyLost(t *testing.T) {
	t.Parallel()
	nativeDeleteInterruption(t, fakeLost, nativePointerLost)
}

// TestNativeDeletePointerDropped drops the one dispatched pointer PUT without installation. A lost answer
// alone must not determine either terminal outcome; only the later cold expiry and pointer fence may decide.
func TestNativeDeletePointerDropped(t *testing.T) {
	t.Parallel()
	nativeDeleteInterruption(t, fakeLost, nativePointerDropped)
}

// TestNativeDeleteLateReceipt delivers a previously dispatched receipt create only after a cold resolver
// has fenced the idle attempt. Observing both original control bodies cannot revive the spent writer.
func TestNativeDeleteLateReceipt(t *testing.T) {
	t.Parallel()
	nativeDeleteInterruption(t, fakeLost, nativeLateReceipt)
}

// TestNativeDeleteLatePointer delivers the same qualified pointer request after Commit has returned Indeterminate.
// One schedule still owns the lease; the other delivers only after a fresh fence recorded Uncommitted.
func TestNativeDeleteLatePointer(t *testing.T) {
	t.Parallel()
	for _, cut := range []nativeCut{nativeBeforeFence, nativeAfterFence} {
		nativeDeleteInterruption(t, fakeLost, cut)
	}
}

// nativeCut selects the point where a fixture stops its native writer.
type nativeCut uint8

const (
	nativeBeforePrepare nativeCut = iota
	nativePreparedIdle
	nativePublisherDenied
	nativePointerLost
	nativePointerDropped
	nativeLateReceipt
	nativeBeforeFence
	nativeAfterFence
	nativeProcessCommitted
	nativeProcessFenced
	nativeProcessHead
	nativeProcessLateFence
	nativeRenewedPrepare
	nativeLateDeclaration
	nativeFinalDeclaration
)

// nativeDeleteInterruption runs one isolated fixture with a single frozen predicate and a cold resolver.
func nativeDeleteInterruption(t *testing.T, reply fakeReply, cut nativeCut) {
	t.Helper()
	changed := reply != fakeAnswered
	var e *ggEnv
	var trust ed25519.PublicKey
	if cut == nativeProcessCommitted || cut == nativeProcessFenced || cut == nativeProcessHead || cut == nativeProcessLateFence {
		e, trust, _ = signedMetadata(t)
	} else {
		e = newGGEnv(t, ggOptions{})
	}
	var list bytes.Buffer
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	listBytes := list.Bytes()
	if changed {
		listBytes = nativeDeleteList(t, e)
	}
	tb, manifest := seedManifestTable(t, e, e.tables.OrdersV1, listBytes)
	caller := newTestPrincipal()
	entry := ggTable(e, tb)
	entry.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}}
	now := e.fb.clock.Now()
	ptr := e.publish(now, ggTable(e, e.tables.Items), entry)
	e.fb.seed(ptr.Rel, ptr.Raw)
	e.access.use(ckAccess(t, e.access))
	c := ccCase{t: t, e: e.rcEnv, p: attachTableResolver(t, e), principal: caller}
	ctx := auth.WithPrincipal(t.Context(), caller)
	op := ccDelete(ccOrders)
	typ := primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
	column := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	value := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 1}}}}
	op.GetDelete().Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{column, value}}}}
	cmd := c.execute([]model.TableName{ccOrders}, op)
	command := cmd.Command()
	cred := e.access.credential(caller)
	plan, err := integrity.PlanSingleDelete(ctx, integrity.DeletePlanArgs{Store: c.p.s, Credential: cred, Request: command.Request(),
		Limits: integrity.DeleteSelectionLimits{Tables: 2, Participants: 1, InputRows: 2, Rows: 1, Edges: 1, Work: 1}})
	if err != nil {
		t.Fatal(err)
	}
	x := pcTx{t: t, e: c.e, p: c.p, principal: caller, cmd: cmd}
	x.identify(now)
	ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	pin := catalog.PinArgs{Command: cmd, Identity: &x.id, Reservation: &ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)}
	writer, err := plan.AdmitWriter(ctx, deleteAdmission(pin))
	if err != nil {
		t.Fatal(err)
	}
	pinned, base := writer.Pinned(), plan.Base()
	x.pinned, x.ticket, x.plan = pinned, ticket, plan.Execution()
	c.base = base
	*plan = integrity.DeletePlan{} // The caller's plan is not the admitted writer's retained copy.
	if pinned.View.Pointer.Snapshot != base.Pointer.Snapshot || pinned.Registration.Snapshot != base.Snapshot.GetID() {
		t.Fatal("writer admission did not pin the planned native base")
	}
	mark := len(e.fb.events())
	read := nativePreviewArgs(t, e, pin, crClient)
	reg := pinned.Registration
	args := integrity.DeleteBuildArgs{Objects: 4, Bytes: sizes.MiB}
	args.Attempt = model.NewAttemptKey(reg.Transaction, reg.Attempt+1)
	if out, err := writer.Build(ctx, read, args); out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || len(e.fb.events()) != mark {
		t.Fatalf("caller-selected attempt reached preview or build: %v", err)
	}
	args.Attempt = model.AttemptKey{}
	late := read
	late.Deadline = reg.Deadline.Add(time.Nanosecond)
	if out, err := writer.Build(ctx, late, args); out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || len(e.fb.events()) != mark {
		t.Fatalf("read registration could outlast writer hard deadline: %v", err)
	}
	if changed {
		args.Staging, args.FileBytes = nativeMutationStage(t, 1), 32*sizes.KiB
		args.Snapshots, args.TimestampMS = map[model.TableID]int64{tb.TableID: 8}, 20
	}
	build, err := writer.Build(ctx, read, args)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []model.ObjectRef{tb.Metadata, manifest} {
		if crWrites(e.fb.events()[mark:], crGetOf(e, e.rel(ref.Location))) != 1 {
			t.Fatalf("native preview did not fetch %s through the protected cache", ref.Location)
		}
	}
	if changed {
		if len(build.Outputs) != 4 || len(build.Pairs) != 1 {
			t.Fatal("expected replacement metadata, list, manifest and survivor Parquet")
		}
		attempt, err := e.scope.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range build.Outputs {
			if !attempt.Matches(o.Ref.Location, ccOrders, o.Role) {
				t.Fatal("replacement escaped the admitted attempt")
			}
		}
		rows, err := tableio.ReadFlatImage(ctx, build.Pairs[tb.TableID].Child)
		if err != nil || rows.Batch.NumRows() != 1 || rows.Batch.Wire().Rows[0].Values[0].GetInteger() != 2 {
			t.Fatalf("replacement did not retain only row 2: %v", err)
		}
	} else if len(build.Outputs) != 0 || len(build.Pairs) != 0 {
		t.Fatal("no-match native build produced outputs")
	}
	args.Scope = e.scope
	args.Scope.Account += "-another"
	if got, err := writer.Build(ctx, read, args); got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("accepted substituted account with the same container and prefix: %v", err)
	}
	var head model.ObjectRef
	var childBytes []byte
	if cut == nativeLateDeclaration || cut == nativeFinalDeclaration {
		index := 1
		if cut == nativeFinalDeclaration {
			index = len(build.Outputs) - 1
		}
		x.lateNativeDeclaration(ctx, build, cred, index)
		c.checkDeleteFence(pin, pinned)
		return
	}
	if changed {
		child := build.Pairs[tb.TableID].Child
		mark := len(e.fb.events())
		bad := child.Objects[len(child.Objects)-1].Bytes
		bad[0] ^= 1
		err := build.DeclareOutputs(ctx, cred, 16*sizes.KiB)
		bad[0] ^= 1
		if rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" || len(e.fb.events()) != mark {
			t.Fatalf("invalid local file reached declaration I/O: %v", err)
		}
	}
	declarationMark := len(e.fb.events())
	if err := build.DeclareOutputs(ctx, cred, 16*sizes.KiB); err != nil {
		t.Fatal(err)
	}
	if !changed && cwReadsOnly(e.fb.events()[declarationMark:]) != nil {
		t.Fatal("declaring an empty build wrote to storage")
	}
	if changed {
		child := build.Pairs[tb.TableID].Child.Table
		head = child.GetMetadata()
		childBytes = build.Pairs[tb.TableID].Child.Objects[0].Bytes
		c.nativeDeleteTransfer(e, reg, build, reply)
	} else {
		mark := len(e.fb.events())
		candidate, err := build.ReadbackCandidate(ctx, 1024)
		if err != nil {
			t.Fatal(err)
		}
		c.checkNativeCandidate(candidate, model.ObjectRef{})
		ref, raw := candidate.Inventory, candidate.InventoryBytes
		var inv storage.InventoryRecord
		ops := ocSince(e.rcEnv, mark)
		if len(raw) == 0 || inv.UnmarshalVT(raw) != nil || ref.Digest != sha256.Sum256(raw) || inv.TransactionId != string(reg.Transaction) ||
			inv.AttemptId != uint64(reg.Attempt) || len(inv.Objects) != 0 || cwReadsOnly(e.fb.events()[mark:]) != nil ||
			ops.count(fakeGet, e.fb.on(fakeGet, rtTxRel(reg.Transaction, "status.pb"))) != 1 ||
			ops.count(fakeGet, e.fb.on(fakeGet, e.rel(reg.Intent.Location))) != 1 ||
			ops.count(fakeGet, func(r fakeRequest) bool { return true }) != 2 {
			t.Fatal("no-match candidate requires the writer's status and intent, but no payload reads")
		}
	}
	mark = len(e.fb.events())
	noCred := read
	noCred.Credential = auth.Credential{}
	if got, err := build.Validate(ctx, noCred, 16*sizes.KiB); got != nil ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED || len(e.fb.events()) != mark {
		t.Fatalf("recheck reused an earlier credential or read before authenticating: %v", err)
	}
	tight := read
	tight.Compiler, err = compile.New(ctx, compile.Limits{Nodes: 1, Depth: 3})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := build.Validate(ctx, tight, 16*sizes.KiB); got != nil ||
		rcCheckErr(err, true, errors.TypeResourceExhausted, rcPermanent) != "" {
		t.Fatalf("recheck reused the old selection instead of compiling the predicate under the new bound: %v", err)
	}
	if changed {
		childBytes[0] ^= 1
		got, err := build.Validate(ctx, read, 16*sizes.KiB)
		childBytes[0] ^= 1
		// Native reopen classifies the malformed image as corrupt; inventory preflight alone
		// would instead classify the caller's mismatched bytes as an invalid argument.
		if got != nil || rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" {
			t.Fatalf("recheck failed to reopen the changed local child before remote confirmation: %v", err)
		}
	}
	const replayClient = "delete-replay"
	fresh := nativePreviewArgs(t, e, pin, replayClient)
	mark = len(e.fb.events())
	got, err := build.Validate(ctx, fresh, 16*sizes.KiB)
	controlDir := (&pcTx{id: x.id, pinned: pinned}).dir()
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind == fakeSent && (ev.Request.Name == e.fb.name(controlDir+"objects.pb") ||
			ev.Request.Name == e.fb.name(controlDir+"validation.pb")) {
			t.Fatalf("local receipt generation touched a persisted inventory or receipt: %v", ev.Request)
		}
	}
	for _, ref := range []model.ObjectRef{tb.Metadata, manifest} {
		on := e.fb.on(fakeGet, e.rel(ref.Location))
		if crWrites(e.fb.events()[mark:], func(r fakeRequest) bool { return r.Client == replayClient && on(r) }) != 1 {
			t.Fatalf("recheck failed to capture the original %s through its fresh reader", ref.Location)
		}
	}
	if reply == fakeDropped {
		if got != nil || !blob.MissingObject(err) {
			t.Fatalf("recheck with a missing final native object returned a candidate or wrong error: %v", err)
		}
	} else {
		if err != nil || got == nil {
			t.Fatalf("recheck with complete outputs returned no candidate: %v", err)
		}
		c.checkNativeCandidate(got.Candidate, head)
		wantTarget := &storage.TableID{TableUuid: tb.TableID.String(), Table: ccIdent(ccOrders)}
		before, bs, bg := ccStates(t, c.base.Snapshot.GetTables())
		after, as, ag := ccStates(t, got.Candidate.State.Tables)
		var receipt storage.ValidationRecord
		if err := receipt.UnmarshalVT(got.Receipt); err != nil || receipt.ValidatedAt == nil || receipt.ValidatedAt.CheckValid() != nil ||
			checkFixtureMessage(&receipt) != nil || bg != ag || (bs != as) != changed {
			t.Fatalf("invalid data-validation receipt or inconsistent fixture transition: %v", err)
		}
		want := &storage.ValidationRecord{
			FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID, Mode: storage.ValidationMode_VALIDATION_MODE_DATA,
			TransactionId: string(reg.Transaction), AttemptId: uint64(reg.Attempt), RequestDigest: hex.EncodeToString(x.id.Digest[:]),
			Base: c.snapshotRef(c.base), BaseTableStateSha256: bs, FinalTableStateSha256: as, ConstraintGraphSha256: bg,
			EffectiveReads: []*storage.TableID{wantTarget}, EffectiveWrites: []*storage.TableID{wantTarget},
			ValidatedTables: []*storage.ValidatedTable{{TableUuid: tb.TableID.String(), Before: before[tb.TableID], After: after[tb.TableID]}},
			ValidatedAt:     receipt.ValidatedAt,
		}
		if !proto.Equal(&receipt, want) {
			t.Fatal("DELETE validation receipt differs from independent execution, participant or table-state evidence")
		}
		if !changed {
			if partial, err := build.Validate(ctx, read, len(got.Candidate.InventoryBytes)); partial != nil ||
				rcCheckErr(err, true, errors.TypeResourceExhausted, rcPermanent) != "" {
				t.Fatalf("a budget fitting only the empty inventory returned a partial validation: %v", err)
			}
		}
		if cut == nativeLateReceipt {
			late := x.holdNativeReceipt(ctx, receiptProbe{got.Candidate.Inventory, got.Candidate.InventoryBytes, got.Receipt, got.ConfirmStored})
			c.checkDeleteFence(pin, pinned)
			base, _ := e.fb.object(currentRel)
			if ev := late.Apply(); ev.Status != 201 {
				t.Fatalf("previously dispatched create did not apply after fencing: %v", ev)
			}
			mark := len(e.fb.events())
			refs, err := got.ConfirmStored(ctx)
			if err != nil || refs.Inventory != x.inventory || refs.Validation != x.validation || cwReadsOnly(e.fb.events()[mark:]) != nil {
				t.Fatalf("late controls should now be observable without writing: %+v, %v", refs, err)
			}
			if pp, err := got.PrepareStored(ctx, cred); pp != (model.PreparedProposal{}) || rcCheckErr(err, true, errors.TypePreconditionFailed, rcPermanent) != "" {
				t.Fatalf("historical controls revived a closed registration: %v", err)
			}
			a := x.prepareArgs(immutable.Slice[model.Batch]{})
			a.Inventory, a.Validation, a.Candidate = refs.Inventory, refs.Validation, got.Candidate.State
			mark = len(e.fb.events())
			pp, err := c.p.s.Prepare(ctx, a)
			current, _ := e.fb.object(currentRel)
			if rcCheckErr(err, true, errors.TypePreconditionFailed, rcPermanent) != "" || pp != (model.PreparedProposal{}) ||
				current.ETag != base.ETag || !bytes.Equal(current.Data, base.Data) || cwReadsOnly(e.fb.events()[mark:]) != nil {
				t.Fatalf("matching late evidence revived a spent writer or caused a write: %v", err)
			}
			cold := e.open()
			mark = len(e.fb.events())
			out, err := cold.s.Lookup(ctx, catalog.LookupArgs{Credential: cred, Key: cmd.Key(), OutcomeOnly: true})
			if err != nil || out.Transaction != x.id.Transaction || out.Attempt != x.n() || out.State.Type() != model.ExecutionResultTypePublicationComplete {
				t.Fatalf("late receipt obscured the terminal outcome: %v", err)
			}
			terminal := out.State.PublicationComplete().Outcome
			if terminal.Type() != model.TransactionResultTypeUncommitted ||
				terminal.Uncommitted().Reason != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || cwReadsOnly(e.fb.events()[mark:]) != nil {
				t.Fatal("late receipt changed the independently verified fenced outcome")
			}
			return
		}
		if cut != nativeBeforePrepare {
			if cut == nativeRenewedPrepare {
				x.maintainNativeWriter(ctx)
			}
			proposal := x.prepareNative(ctx, got)
			switch cut {
			case nativeProcessHead, nativeProcessLateFence:
				h := x.holdNativePointer(proposal)
				if err := x.p.s.Close(ctx); err != nil {
					t.Fatal(err)
				}
				x.processNativeOutcome(e, trust, model.TransactionResult{}, errors.TypeUnsupportedOperation)
				if cut == nativeProcessLateFence {
					c.checkColdDeleteFence(pin, pinned)
					var want model.TransactionResult
					want.SetUncommitted(model.Uncommitted{Reason: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE})
					x.processNativeOutcome(e, trust, want, 0)
					child := e.publish(e.fb.clock.Now(), ggTable(e, e.tables.Items), entry)
					e.fb.seed(child.Rel, child.Raw)
					before, _ := e.fb.object(currentRel)
					if ev := h.Apply(); ev.Status != 412 {
						t.Fatalf("original pointer PUT after cold fence: %v, want 412", ev)
					}
					after, ok := e.fb.object(currentRel)
					if !ok || before.ETag != after.ETag || !bytes.Equal(after.Data, child.Raw) {
						t.Fatal("late DELETE replaced or rewrote the signed successor")
					}
					x.processNativeOutcome(e, trust, want, 0)
					reader := e.open().s
					current, err := reader.Current(ctx)
					if err != nil || current.Pointer.Sequence != base.Pointer.Sequence+1 || current.Pointer.SnapshotID == proposal.Pointer.SnapshotID {
						t.Fatalf("expected a distinct successor at the proposed DELETE sequence: %v", err)
					}
					if _, ok := e.fb.object(e.rel(proposal.Pointer.Snapshot.Location)); !ok {
						t.Fatal("fixture lost the unpublished DELETE snapshot")
					}
					snap, key, err := reader.AtRecord(ctx, proposal.Pointer.SnapshotID)
					if rcCheckErr(err, true, errors.TypeNotFound, rcPermanent) != "" || !snap.GetID().IsZero() || key != (model.ObjectKey{}) {
						t.Fatalf("unpublished DELETE resolved through the competing head: %v, %v, %v", snap.GetID(), key, err)
					}
					checkNativeRows(ctx, e, pin, current.Pointer, current.Pointer, 1, 2)
					return
				}
				if ev := h.Apply(); ev.Status/100 != 2 || x.attempt().GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING {
					t.Fatalf("late installation after writer Close did not leave an unacknowledged publication: %v", ev)
				}
				var want model.TransactionResult
				want.SetCommitted(model.Committed{Snapshot: proposal.Pointer.SnapshotID, Sequence: proposal.Pointer.Sequence, Result: proposal.Result})
				x.processNativeOutcome(e, trust, want, errors.TypeUnsupportedOperation)
				e.seedNativeSuccessor(proposal.Pointer)
				x.processNativeOutcome(e, trust, model.TransactionResult{}, errors.TypeUnsupportedOperation)
				return
			case nativeProcessCommitted, nativeProcessFenced:
				var want model.TransactionResult
				if cut == nativeProcessCommitted {
					want = x.interruptNativePointer(proposal, fakeLost)
					x.checkNativeCommit(ctx, proposal, want)
				} else {
					x.interruptNativePointer(proposal, fakeDropped)
					if x.attempt().GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING {
						t.Fatal("dropped pointer did not leave the attempt committing")
					}
				}
				if err := x.p.s.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if cut == nativeProcessFenced {
					x.processNativeOutcome(e, trust, model.TransactionResult{}, errors.TypeUnsupportedOperation)
					c.checkColdDeleteFence(pin, pinned)
					want.SetUncommitted(model.Uncommitted{Reason: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE})
				}
				x.processNativeOutcome(e, trust, want, 0)
				if cut == nativeProcessCommitted {
					e.seedNativeSuccessor(proposal.Pointer)
					x.processNativeOutcome(e, trust, want, 0)
					middle := e.snaps[len(e.snaps)-1]
					tables := middle.Msg.(*storage.SnapshotRecord).GetPublished().GetBody().GetTables()
					head := e.publish(e.fb.clock.Now(), tables...)
					e.fb.seed(head.Rel, head.Raw)
					e.fb.remove(middle.Rel)
					x.processNativeOutcome(e, trust, model.TransactionResult{}, errors.TypeCorruptMetadata)
					e.fb.seed(middle.Rel, middle.Raw)
					x.processNativeOutcome(e, trust, want, 0)
				}
				return
			case nativePreparedIdle, nativeRenewedPrepare:
			case nativePublisherDenied:
				x.denyNativePublication(proposal)
			case nativePointerDropped:
				x.interruptNativePointer(proposal, fakeDropped)
			case nativePointerLost:
				out := x.interruptNativePointer(proposal, fakeLost)
				x.checkNativeCommit(ctx, proposal, out)
				checkNativeRows(ctx, e, pin, proposal.Pointer, base.Pointer, 1, 2)
				checkNativeRows(ctx, e, pin, proposal.Pointer, proposal.Pointer, 2)
				return
			case nativeBeforeFence, nativeAfterFence:
				h := x.holdNativePointer(proposal)
				if cut == nativeAfterFence {
					c.checkDeleteFence(pin, pinned)
					if ev := h.Apply(); ev.Status != 412 {
						t.Fatalf("late original pointer CAS escaped the fence: %v", ev)
					}
					checkNativeRows(ctx, e, pin, base.Pointer, base.Pointer, 1, 2)
				} else {
					if ev := h.Apply(); ev.Status/100 != 2 {
						t.Fatalf("late original pointer CAS under its unexpired lease: %v", ev)
					}
					cold := e.open()
					out, err := cold.s.ResolveTransaction(ctx, x.id.Transaction)
					if err != nil || out.Type() != model.TransactionResultTypeCommitted {
						t.Fatalf("cold resolution after late pointer installation: %v, %v", out.Type(), err)
					}
					x.checkNativeCommit(ctx, proposal, out)
					// The unanswered mutation retains both leases until expiry. Outcome lookup
					// only reads; fresh cursor admission needs to acquire the control leases.
					gate, ok := e.fb.object(rtGate)
					holder, found := e.fb.object(currentRel)
					if !ok || !found || !gate.Leased || !holder.Leased {
						t.Fatal("late installation lost the ambiguous section's leases")
					}
					now := e.fb.clock.Now()
					e.fb.clock.Advance(max(gate.LeaseUntil.Sub(now), holder.LeaseUntil.Sub(now)) + time.Second)
					checkNativeRows(ctx, e, pin, proposal.Pointer, proposal.Pointer, 2)
				}
				return
			default:
				t.Fatalf("unknown native interruption %d", cut)
			}
		}
	}
	c.checkDeleteFence(pin, pinned)
}

// maintainNativeWriter renews both original holds while live and moves the fixture clock past the old
// registration expiry, still within both refreshed holds. It does not replace the validator's copy of either.
func (x *pcTx) maintainNativeWriter(ctx context.Context) {
	x.t.Helper()
	old := x.pinned.Registration
	now := x.e.fb.clock.Now()
	step := min(old.ExpiresAt.Sub(now), x.ticket.ExpiresAt.Sub(now)) / 2
	if step < 5*time.Second {
		x.t.Fatal("fixture cannot isolate the expiry of the admission-time handle")
	}
	x.e.fb.clock.Advance(step)
	ticket, err := x.p.s.RenewReservation(ctx, x.ticket)
	if err != nil {
		x.t.Fatal(err)
	}
	fresh, err := x.p.s.Renew(ctx, old)
	if err != nil {
		x.t.Fatal(err)
	}
	at := old.ExpiresAt.Add(time.Second)
	if !at.Add(3*time.Second).Before(fresh.ExpiresAt) || !at.Add(3*time.Second).Before(ticket.ExpiresAt) {
		x.t.Fatal("renewed registration or lane cannot cover the delayed prepare")
	}
	x.e.fb.clock.Advance(at.Sub(x.e.fb.clock.Now()))
}

// checkNativeRows verifies the current head and reads the selected snapshot's orders through a fresh Store and protected cache.
// The fixture stores distinct integers in one column, and the row bag is compared without depending on scan order.
func checkNativeRows(ctx context.Context, e *ggEnv, pin catalog.PinArgs, head, selected model.CurrentPointer, want ...int64) {
	e.t.Helper()
	cold := attachTableResolver(e.t, e)
	current, err := cold.s.Current(ctx)
	if err != nil || current.Pointer != head {
		e.t.Fatalf("fresh Store did not observe expected pointer: %v", err)
	}
	snapshot, key, err := cold.s.AtRecord(ctx, selected.SnapshotID)
	if err != nil || key != model.NewObjectKey(selected.Snapshot.Location, selected.Snapshot.Digest) {
		e.t.Fatalf("fresh Store did not resolve the selected record at sequence %d: %v", selected.Sequence, err)
	}
	target, ok := snapshot.GetTables().Get(ccOrders)
	if !ok {
		e.t.Fatal("snapshot lacks orders")
	}
	source := nativePreviewArgs(e.t, e, pin, "native-after-pointer-"+selected.SnapshotID.String())
	table, err := source.Tables.ReadFlatTable(ctx, cold.s, tableio.MetadataRead{Table: target,
		Snapshot: selected.SnapshotID, Record: key,
		Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
	if err != nil {
		e.t.Fatalf("protected orders read at sequence %d: %v", selected.Sequence, err)
	}
	var got []int64
	for _, row := range table.Batch.Wire().GetRows() {
		if len(row.GetValues()) != 1 {
			e.t.Fatalf("wrong orders row width: %v", row)
		}
		got = append(got, row.Values[0].GetInteger())
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		e.t.Fatalf("orders rows = %v, want %v", got, want)
	}
}

// holdNativePointer returns the original conditional PUT, still unapplied after Commit has lost its reply.
func (x *pcTx) holdNativePointer(proposal model.PreparedProposal) *fakeArmed {
	x.t.Helper()
	on := x.e.fb.on(fakePut, currentRel)
	lease := x.attempt().GetCapability().GetPublicationLeaseId()
	var stored storage.ProposalRecord
	ocDecode(x.t, x.e, x.dir()+"proposal.pb", &stored)
	base, _ := x.e.fb.object(currentRel)
	mark := len(x.e.fb.events())
	h := x.e.fb.arm(fakeFault{Match: on, Hold: true})
	var out model.TransactionResult
	call := chGo(x.t.Context(), func() error {
		var err error
		out, err = x.commit(proposal)
		return err
	})
	req := h.InFlight()
	h.Respond(fakeLost)
	err := call.wait(x.t)
	head, _ := x.e.fb.object(currentRel)
	if req.Client != x.p.client || req.IfMatch != base.ETag || uuid.UUID(req.Lease).String() != lease ||
		!bytes.Equal(req.body, stored.GetPointerBytes()) || out.Type() != model.TransactionResultTypeIndeterminate ||
		rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" || head.ETag != base.ETag || !bytes.Equal(head.Data, base.Data) {
		x.t.Fatalf("held native pointer must be qualified, unapplied and unresolved: %v", err)
	}
	sent := 0
	for _, ev := range x.e.fb.events()[mark:] {
		if ev.Kind == fakeSent && on(ev.Request) {
			sent++
		}
	}
	if sent != 1 || x.acquires(mark, lease) != 1 {
		x.t.Fatal("ambiguous native pointer request was retried")
	}
	return h
}

// receiptProbe supplies the original control bodies and the validated operation's own confirmation method.
type receiptProbe struct {
	inventory    model.ObjectRef
	raw, receipt []byte
	confirm      func(context.Context) (catalog.WriterEvidence, error)
}

// holdNativeReceipt stores the inventory and loses the reply to its exact receipt create before storage applies it.
// The caller owns the held operation and must explicitly deliver it.
func (x *pcTx) holdNativeReceipt(ctx context.Context, v receiptProbe) *fakeArmed {
	x.t.Helper()
	store := x.e.fb.client("native-late-controls-"+string(x.id.Transaction), 1)
	i := v.inventory
	args := fakePutArgs(i.Location, v.raw)
	args.IfNoneMatch = true
	if _, err := store.Put(ctx, args); err != nil {
		x.t.Fatal(err)
	}
	x.inventory = i
	name := x.dir() + "validation.pb"
	args = fakePutArgs(genesisLocation(x.e.genesis.Scope, name), v.receipt)
	args.IfNoneMatch = true
	x.validation = model.ObjectRef{Location: args.Location, Digest: args.SHA256, Size: args.Size}
	h := x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, name), Hold: true})
	send := chGo(ctx, func() error { _, err := store.Put(ctx, args); return err })
	req := h.InFlight()
	h.Respond(fakeLost)
	if rcCheckErr(send.wait(x.t), true, errors.TypeIndeterminateCommit, rcRetryable) != "" ||
		!req.IfNoneMatch || !bytes.Equal(req.body, v.receipt) {
		x.t.Fatal("expected an unanswered create-only send of the original receipt")
	}
	mark := len(x.e.fb.events())
	if got, err := v.confirm(ctx); !blob.MissingObject(err) || got != (catalog.WriterEvidence{}) ||
		cwReadsOnly(x.e.fb.events()[mark:]) != nil {
		x.t.Fatalf("absence while an earlier create is pending yielded references or resent the create: %+v, %v", got, err)
	}
	return h
}

// interruptNativePointer checks that a missing pointer reply causes no replay, whether or not storage applied it.
func (x *pcTx) interruptNativePointer(proposal model.PreparedProposal, reply fakeReply) model.TransactionResult {
	x.t.Helper()
	on := x.e.fb.on(fakePut, currentRel)
	fault := x.e.fb.arm(fakeFault{Match: on, Reply: reply})
	base, ok := x.e.fb.object(currentRel)
	if !ok {
		x.t.Fatal("no current pointer before publication")
	}
	lease := x.attempt().GetCapability().GetPublicationLeaseId()
	mark := len(x.e.fb.events())
	out, err := x.commit(proposal)
	switch reply {
	case fakeLost:
		if err != nil || out.Type() != model.TransactionResultTypeCommitted {
			x.t.Fatalf("applied native pointer PUT without reply: %v, %v", out.Type(), err)
		}
	case fakeDropped:
		head, ok := x.e.fb.object(currentRel)
		if rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" || out.Type() != model.TransactionResultTypeIndeterminate ||
			!ok || head.ETag != base.ETag || !bytes.Equal(head.Data, base.Data) {
			x.t.Fatalf("unapplied pointer PUT changed the head or yielded a verdict: %v, %v", out.Type(), err)
		}
	default:
		x.t.Fatal("unsupported pointer fault")
	}
	sent := 0
	for _, ev := range x.e.fb.events()[mark:] {
		if ev.Kind == fakeSent && on(ev.Request) {
			sent++
			if ev.Request.Client != x.p.client || string(ev.Request.IfMatch) != string(x.pinned.View.ETag) ||
				uuid.UUID(ev.Request.Lease).String() != lease {
				x.t.Fatal("pointer PUT was not conditioned on the prepared lease and base ETag")
			}
		}
	}
	if sent != 1 || fault.Returned() == nil || x.acquires(mark, lease) != 1 {
		x.t.Fatalf("expected one publication lease and one unanswered pointer CAS; sent %d", sent)
	}
	return out
}

// checkNativeCommit verifies that an independent read-only lookup returns the installed proposal's outcome.
func (x *pcTx) checkNativeCommit(ctx context.Context, proposal model.PreparedProposal, out model.TransactionResult) {
	x.t.Helper()
	cold := x.e.open()
	mark := len(x.e.fb.events())
	got, err := cold.s.Lookup(ctx, catalog.LookupArgs{Credential: x.e.access.credential(x.principal), Key: x.cmd.Key(), OutcomeOnly: true})
	if err != nil || got.Transaction != x.id.Transaction || got.Attempt != x.n() ||
		got.State.Type() != model.ExecutionResultTypePublicationComplete || cwReadsOnly(x.e.fb.events()[mark:]) != nil {
		x.t.Fatalf("fresh read-only lookup of published attempt: %v", err)
	}
	c := got.State.PublicationComplete().Outcome
	if c.Type() != model.TransactionResultTypeCommitted || c.Committed() != out.Committed() ||
		c.Committed().Snapshot != proposal.Pointer.SnapshotID || c.Committed().Sequence != proposal.Pointer.Sequence {
		x.t.Fatal("fresh Store did not verify the installed native snapshot")
	}
}

// denyNativePublication checks that withdrawal of fixture publisher policy prevents any pointer dispatch,
// even though the transaction already has a verified receipt and a durable publication capability.
func (x *pcTx) denyNativePublication(proposal model.PreparedProposal) {
	x.t.Helper()
	pubs := x.e.pubs
	pubs.policy.deny(pubs.process(x.p.incarnation), rcStage(catalog.StagePublication))
	checks := len(pubs.checks())
	mark := len(x.e.fb.events())
	out, err := x.commit(proposal)
	if rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" || out.Type() != model.TransactionResultTypeIndeterminate {
		x.t.Fatalf("withdrawn publisher at publication: %v, %v", out.Type(), err)
	}
	var checked bool
	for _, check := range pubs.checks()[checks:] {
		if check.Stage == catalog.StagePublication && check.Incarnation == x.p.incarnation {
			checked = true
		}
	}
	if !checked {
		x.t.Fatal("Commit did not reach the withdrawn publication check")
	}
	on := x.e.fb.on(fakePut, currentRel)
	for _, ev := range x.e.fb.events()[mark:] {
		if ev.Kind == fakeSent && on(ev.Request) {
			x.t.Fatal("withdrawn publisher dispatched a pointer PUT")
		}
	}
}

// prepareNative installs the exact control bytes once in the private fixture, then checks that Prepare records
// their references without changing the catalog pointer. A fixture PUT establishes no deployed write authority.
func (x *pcTx) prepareNative(ctx context.Context, v *integrity.ValidatedDelete) model.PreparedProposal {
	x.t.Helper()
	store := x.e.fb.client("native-prepare-controls", 1)
	put := func(name string, data []byte, lost bool) model.ObjectRef {
		loc := genesisLocation(x.e.genesis.Scope, x.dir()+name)
		args := fakePutArgs(loc, data)
		args.IfNoneMatch = true
		if lost {
			x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakePut, x.dir()+name), Reply: fakeLost})
		}
		if _, err := store.Put(ctx, args); (err != nil) != lost || lost && fakeTypeOf(err) != errors.TypeIndeterminateCommit {
			x.t.Fatalf("fixture create of %s: %v", name, err)
		}
		return model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}
	}
	x.inventory = put("objects.pb", v.Candidate.InventoryBytes, false)
	if x.inventory != v.Candidate.Inventory {
		x.t.Fatal("stored inventory differs from the validated reference")
	}
	if got, err := v.ConfirmStored(ctx); !blob.MissingObject(err) || got != (catalog.WriterEvidence{}) {
		x.t.Fatalf("missing receipt returned partial evidence: %+v, %v", got, err)
	}
	before := len(x.e.fb.events())
	if pp, err := v.PrepareStored(ctx, x.e.access.credential(x.principal)); !blob.MissingObject(err) ||
		pp != (model.PreparedProposal{}) || cwReadsOnly(x.e.fb.events()[before:]) != nil {
		x.t.Fatalf("missing receipt advanced preparation: %v", err)
	}
	x.validation = put("validation.pb", v.Receipt, true)
	v.Receipt[0] ^= 1
	v.Candidate.InventoryBytes[0] ^= 1
	v.Candidate.State = catalog.CatalogState{}
	v.Candidate = nil
	mark := len(x.e.fb.events())
	if got, err := v.PrepareStored(ctx, auth.Credential{}); got != (model.PreparedProposal{}) || fakeTypeOf(err) != errors.TypeUnauthenticated || len(x.e.fb.events()) != mark {
		x.t.Fatalf("uncredentialed preparation returned a proposal or consulted storage: %v", err)
	}
	if got, err := v.PrepareStored(ctx, x.e.access.credential(newTestPrincipal())); got != (model.PreparedProposal{}) ||
		fakeTypeOf(err) != errors.TypeUnauthorized || len(x.e.fb.events()) != mark {
		x.t.Fatalf("another principal prepared a proposal or consulted storage: %v", err)
	}
	x.e.fb.clock.Advance(2 * time.Second)
	// The holder maintains the lane separately, so the dropped-pointer schedule can take a fresh
	// pointer lease at reservation expiry and isolate the resolver's in-section time check.
	renewed, err := x.p.s.RenewReservation(ctx, x.ticket)
	if err != nil || !renewed.ExpiresAt.After(x.ticket.ExpiresAt) {
		x.t.Fatalf("holder failed to maintain its independent reservation: %v", err)
	}
	x.ticket = renewed
	ptr, exists := x.e.fb.object(currentRel)
	proposal, err := v.PrepareStored(ctx, x.e.access.credential(x.principal))
	if err != nil {
		x.t.Fatal(err)
	}
	after, ok := x.e.fb.object(currentRel)
	a := x.attempt()
	cap := a.GetCapability()
	record := &storage.ProposalRecord{}
	rel := x.dir() + "proposal.pb"
	ocDecode(x.t, x.e, rel, record)
	raw, found := x.e.fb.object(rel)
	if !exists || !ok || after.ETag != ptr.ETag || !bytes.Equal(after.Data, ptr.Data) ||
		proposal.Transaction != x.id.Transaction || proposal.Attempt != x.n() ||
		a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED || !a.GetMayPublish() ||
		!found || cap.GetProposal().GetLocation() != genesisLocation(x.e.genesis.Scope, rel) ||
		cap.GetProposal().GetSha256() != sha(raw.Data) || record.GetProposalDigest() != cap.GetProposalDigest() ||
		cap.GetProposalDigest() != hex.EncodeToString(proposal.Proposal[:]) ||
		!proto.Equal(record.GetInventory(), ccStoredRef(x.inventory)) ||
		!proto.Equal(record.GetPreimage().GetValidation(), ccStoredRef(x.validation)) {
		x.t.Fatal("Prepare did not bind the exact evidence or changed the catalog pointer")
	}
	return proposal
}

// nativeProjectionApp composes the actual authorization, catalog control protocol, native closure resolver,
// cache and isolated DuckDB over fixture storage. Only the optional flat profile permits table execution.
func nativeProjectionApp(t *testing.T, e *ggEnv, pub ed25519.PublicKey, flat, joined bool) (*service.Application, func() error) {
	t.Helper()
	return nativeReadApp(t, e, pub, flat, joined, false, 0)
}

// nativeReadApp optionally enables a materialized or demand-driven stream with the given per-page row ceiling.
func nativeReadApp(t *testing.T, e *ggEnv, pub ed25519.PublicKey, flat, joined, win bool, rows int) (*service.Application, func() error) {
	t.Helper()
	deps := e.args("").Dependencies
	var err error
	deps.Access, err = authorize.NewAccess(t.Context(), authorize.AccessArgs{Authenticator: e.access})
	if err != nil {
		t.Fatal(err)
	}
	deps.Signatures, err = signature.New(t.Context(), immutable.NewSlice([]ed25519.PublicKey{pub}))
	if err != nil {
		t.Fatal(err)
	}
	closureBytes, memory := int64(4*sizes.MiB), int64(sizes.MiB)
	if joined {
		// Keep the fixture resolver and cache large enough to isolate the pair scanner's own smaller limit.
		closureBytes, memory = 12*sizes.MiB, 8*sizes.MiB
	}
	deps.Closure, err = tableio.NewClosureResolver(t.Context(), e.fb.client("native-closure", 1), e.scope,
		tableio.WithClosureBudget(64, closureBytes))
	if err != nil {
		t.Fatal(err)
	}
	leaseIDs := 8
	if flat || rows > 0 {
		// Each role-bound cache borrow durably renews under a fresh lease acquisition, hits included.
		leaseIDs = 32
	}
	if joined || rows > 0 {
		leaseIDs = 64
	}
	if win && rows == 2 {
		leaseIDs = 80 // The failed CSV export opens, renews and releases another windowed registration.
	}
	if rows == 2 {
		leaseIDs += 16 // The EOF send refusal exercises another complete two-page read, including release.
	}
	store, observe, _, _ := providerWithDeps(t, e, leaseIDs, deps)
	blobs := e.fb.client(crClient, 1)
	c, err := cache.New(t.Context(), cache.Args{Store: blobs, MemoryBytes: memory, Entries: 64,
		Handles: 4, Flights: 2, Waiters: 3, FetchTimeout: fakeGuard})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	tables, err := tableio.New(t.Context(), tableio.NewArgs{Store: blobs, Cache: c, UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sqldb.Open("duckdb", "?threads=1&memory_limit=32MiB&max_temp_directory_size=0B&enable_external_access=false",
		sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	app, err := service.NewProjectionFrontend(t.Context(), service.ProjectionFrontendArgs{Store: store, Database: db, Tables: tables,
		FlatReads: flat, JoinedReads: joined, StreamRows: rows, WindowedStream: win, Limits: compile.Limits{Depth: 8, Nodes: 16},
		Concurrent: 1, Lifetime: time.Minute, Cleanup: time.Second, RequestBytes: 64 * sizes.KiB, Bytes: 256})
	if err != nil {
		t.Fatal(err)
	}
	return app, observe
}

// TestNativeProjectionRPC executes a source-free read over authenticated TLS, observes its receipt without rows,
// and reads one granted Iceberg schema under a separate registration. It refuses saturation, table execution,
// unauthorized metadata and row replay. Tokens, storage, provisioning and the clock are local fixtures.
func TestNativeProjectionRPC(t *testing.T) {
	t.Parallel()
	e, pub, _ := signedMetadataEnv(t, ggOptions{epoch: time.Now().UTC()})
	p := newTestPrincipal()
	var list bytes.Buffer
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	binding, _ := seedManifestTable(t, e, e.tables.Items, list.Bytes())
	entry := ggTable(e, binding)
	entry.Acl = []*pb.Grant{{Principal: testPBPrincipal(p), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	head := e.publish(e.fb.clock.Now(), entry)
	e.fb.seed(head.Rel, head.Raw)
	app, observe := nativeProjectionApp(t, e, pub, false, false)
	ctx, api := loopbackAPI(t, app)
	as := func(p model.Principal) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+e.access.credential(p).Token)
	}
	cmd := rtQuery(t, p, e.fb.clock.Now().Add(10*time.Second)).Command()
	req := cmd.Request().Wire()
	if got, err := api.ExecuteTransaction(ctx, req); got != nil || fakeTypeOf(err) != errors.TypeUnauthenticated {
		t.Fatalf("uncredentialed request: %v, %v", got, err)
	}
	tab := req.CloneVT()
	large := req.CloneVT()
	large.Operations[0].GetQuery().Select[0].Label = string(bytes.Repeat([]byte{'a'}, 64*sizes.KiB))
	mark := len(e.fb.events())
	if got, err := api.ExecuteTransaction(as(p), large); got != nil || fakeTypeOf(err) != errors.TypeResourceExhausted ||
		!errors.Is(err, errors.ErrPermanent) || len(e.fb.events()) != mark {
		t.Fatalf("oversized request reached storage or lacked permanent refusal: %v, %v", got, err)
	}
	tab.ReadSet = []*pb.TableIdentifier{{Namespace: "sales", Name: "items"}}
	if got, err := api.ExecuteTransaction(as(p), tab); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("table request: %v, %v", got, err)
	}
	held := e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rbCurrent), Hold: true})
	var got *pb.ExecuteTransactionResponse
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		var err error
		got, err = api.ExecuteTransaction(as(p), req)
		return err
	})
	held.InFlight()
	second := req.CloneVT()
	second.IdempotencyKey += "-second"
	denied, busy := api.ExecuteTransaction(as(p), second)
	describe := &pb.DescribeTableRequest{Table: entry.Table}
	noSchema, schemaBusy := api.DescribeTable(as(p), describe)
	held.Apply()
	held.Respond(fakeAnswered)
	err := g.Wait(ctx)
	if denied != nil || noSchema != nil || fakeTypeOf(busy) != errors.TypeResourceExhausted || fakeTypeOf(schemaBusy) != errors.TypeResourceExhausted {
		t.Fatalf("saturated execute/describe: %v, %v; %v, %v", denied, busy, noSchema, schemaBusy)
	}
	r := got.GetResult()
	if err != nil || r.GetReadComplete() == nil || len(r.GetResults()) != 1 || len(r.Results[0].Rows) != 1 ||
		len(r.Results[0].Rows[0].Values) != 1 || !r.Results[0].Rows[0].Values[0].GetBoolean() {
		t.Fatalf("first execute: %v, %v", got, err)
	}
	if err := observe(); err != nil {
		t.Fatal(err)
	}
	lookup := &pb.GetTransactionResultRequest{IdempotencyKey: req.IdempotencyKey, OutcomeOnly: true}
	again, err := api.GetTransactionResult(as(p), lookup)
	a := again.GetResult()
	if err != nil || a.GetTransactionId() != r.TransactionId || a.GetAttemptId() != r.AttemptId ||
		!proto.Equal(a.GetReadComplete(), r.GetReadComplete()) || len(a.Results) != 0 {
		t.Fatalf("outcome lookup: %v, %v", again, err)
	}
	if v, err := api.GetTransactionResult(as(newTestPrincipal()), lookup); v != nil || fakeTypeOf(err) != errors.TypeNotFound {
		t.Fatalf("other principal: %v, %v", v, err)
	}
	if v, err := api.ExecuteTransaction(as(p), req); v != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("duplicate execute: %v, %v", v, err)
	}
	info, err := api.DescribeTable(as(p), describe)
	fields := info.GetTable().GetSchema().GetFields()
	if err != nil || info.GetTable().GetUuid() != binding.TableID.String() || len(fields) != 1 ||
		fields[0].Id != 1 || fields[0].Name != "id" || fields[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
		t.Fatalf("protected schema: %v, %v", info, err)
	}
	gets := crGets(e)
	if v, err := api.DescribeTable(as(newTestPrincipal()), describe); v != nil || fakeTypeOf(err) != errors.TypeUnauthorized ||
		gets != 1 || crGets(e) != gets || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatalf("ungranted warm schema: %v, %v, cache reads %d -> %d", v, err, gets, crGets(e))
	}
}

// TestNativeDurableRead runs the admitted command's exact source-free query and result projection on DuckDB.
// Its Store uses the limited dispatcher over fixture storage and policy. No daemon or general engine is used.
func TestNativeDurableRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	s, observe, balance, restart := restartableProvider(t, e, 8)
	principal := newTestPrincipal()
	e.access.policy.allow(principal, "read", model.KindExecute)
	now := e.fb.clock.Now()
	cmd := rtQuery(t, principal, now.Add(9*time.Minute))
	db, err := sqldb.Open("duckdb", "?threads=1&enable_external_access=false", sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 16})
	if err != nil {
		t.Fatal(err)
	}
	frozen := cmd.Command()
	evals := 0
	call := transaction.ProjectionRead{Store: s, Request: frozen.Request(), Credential: e.access.credential(principal),
		Deadline: now.Add(5 * time.Minute), Cleanup: time.Second, Evaluate: func(ctx context.Context, q model.Query) (model.Batch, error) {
			evals++
			return duckdb.Project(ctx, duckdb.ProjectArgs{Database: db, Compiler: c, Plan: q, Bytes: 256})
		}}
	receipt, err := transaction.RunProjectionRead(ctx, call)
	if err != nil || receipt.State.Type() != model.ExecutionResultTypeReadComplete || receipt.Results.Len() != 1 || evals != 2 {
		t.Fatalf("complete: %v, %v", receipt.State, err)
	}
	done := receipt.State.ReadComplete()
	batch := receipt.Results.Get(0).Wire()
	if len(batch.Rows) != 1 || len(batch.Rows[0].Values) != 1 || !batch.Rows[0].Values[0].GetBoolean() ||
		batch.Schema.Columns[0].GetLabel() != "one" {
		t.Fatalf("unexpected native projection: %v", batch)
	}
	path := rtTxRel(receipt.Transaction, "attempts/1/result.pb")
	file, ok := e.fb.object(path)
	var stored storage.ResultPayload
	if !ok || sha256.Sum256(file.Data) != done.Result.Digest || done.Snapshot.String() != e.ids[len(e.ids)-1] {
		t.Fatal("receipt does not bind the stored bytes and pinned snapshot")
	}
	ocDecode(t, e.rcEnv, path, &stored)
	if len(stored.Results) != 1 || !proto.Equal(stored.Results[0], batch) {
		t.Fatalf("native row differs from durable result: %v", stored.Results)
	}
	if err := observe(); err != nil {
		t.Fatal(err)
	}
	if b := balance(); b[1] != 0 || b[2] != 0 || b[3] != 0 || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatalf("completion did not settle the registration and its funding: %v", b)
	}
	cold, err := restart()
	if err != nil {
		t.Fatal(err)
	}
	call.Store = cold
	if replay, err := transaction.RunProjectionRead(ctx, call); fakeTypeOf(err) != errors.TypeUnsupportedOperation || replay.Results.Len() != 0 || evals != 2 {
		t.Fatalf("duplicate executed or replayed rows: %v, %v; evaluations %d", replay, err, evals)
	}
	again, err := cold.Lookup(ctx, catalog.LookupArgs{Credential: call.Credential, Key: cmd.Key(), OutcomeOnly: true})
	if err != nil || again.State.Type() != model.ExecutionResultTypeReadComplete || again.State.ReadComplete() != done || again.Results.Len() != 0 {
		t.Fatalf("cold outcome: %v, %v", again, err)
	}
	t.Logf("admitted typed projection produced one native Boolean row, durably stored at snapshot %s; cold outcome agreed", done.Snapshot)
}
