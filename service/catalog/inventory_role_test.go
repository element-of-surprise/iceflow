package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestInventoryExecution distinguishes a caller's substituted registration from a stored intent that no longer
// matches its recorded execution. Neither can be used to check even an empty inventory.
func TestInventoryExecution(t *testing.T) {
	t.Parallel()
	x := ruWriter(t)
	reg := x.pinned.Registration
	a, err := x.e.scope.IcebergAttempt(t.Context(), model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		t.Fatal(err)
	}
	ref, raw, err := a.Inventory(t.Context(), nil, 1024)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		edit func(*model.Registration)
	}{
		{"Error: wrong intent digest", func(r *model.Registration) { r.Intent.Digest[0] ^= 1 }},
		{"Error: another registration ID", func(r *model.Registration) { r.ID[0] ^= 1 }},
	} {
		wrong := reg
		test.edit(&wrong)
		mark := len(x.e.fb.events())
		got, err := x.p.s.CheckUploadInventory(t.Context(), wrong, raw)
		if got != (model.ObjectRef{}) || rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" ||
			ocSince(x.e, mark).count(fakeGet, x.e.fb.on(fakeGet, x.dir()+"intent.pb")) != 0 || cwReadsOnly(x.e.fb.events()[mark:]) != nil {
			t.Fatalf("%s: wrong classification or intent read: %v", test.name, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	mark := len(x.e.fb.events())
	if got, err := x.p.s.CheckUploadInventory(ctx, model.Registration{}, nil); got != (model.ObjectRef{}) ||
		!errors.Is(err, context.Canceled) || len(x.e.fb.events()) != mark {
		t.Fatalf("cancellation lost precedence: %v", err)
	}
	path := x.dir() + "intent.pb"
	stored, ok := x.e.fb.object(path)
	if !ok {
		t.Fatal("missing fixture intent")
	}
	x.e.fb.seed(path, []byte("different stored bytes"))
	if got, err := x.p.s.CheckUploadInventory(t.Context(), reg, raw); got != (model.ObjectRef{}) ||
		rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" {
		t.Fatalf("stored evidence mismatch treated as a caller error: %v", err)
	}
	x.e.fb.seed(path, stored.Data)
	statusPath := rtTxRel(reg.Transaction, "status.pb")
	var st storage.StatusRecord
	ocDecode(t, x.e, statusPath, &st)
	original, ok := x.e.fb.object(statusPath)
	if !ok {
		t.Fatal("missing fixture status")
	}
	// Both records still decode, and the status still references the exact stored intent bytes.
	ocAttempt(&st, reg.Attempt).Execution.BaseEtag = `"another-base"`
	altered := x.e.genesis.encode(t, statusPath, &st, true)
	x.e.fb.seed(statusPath, altered.Raw)
	if got, err := x.p.s.CheckUploadInventory(t.Context(), reg, raw); got != (model.ObjectRef{}) ||
		rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" {
		t.Fatalf("contradictory status and intent base ETags were not detected: %v", err)
	}
	st.ActiveAttempt, st.Attempts = nil, nil
	absent := x.e.genesis.encode(t, statusPath, &st, true)
	x.e.fb.seed(statusPath, absent.Raw)
	if got, err := x.p.s.CheckUploadInventory(t.Context(), reg, raw); got != (model.ObjectRef{}) ||
		rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" {
		t.Fatalf("inventory intent without an enrolled execution was accepted: %v", err)
	}
	x.e.fb.seed(statusPath, original.Data)
	if got, err := x.p.s.CheckUploadInventory(t.Context(), reg, raw); err != nil || got != ref {
		t.Fatalf("restored execution intent did not verify: %v", err)
	}
}

// TestInventoryRole changes only the declared role of an in-prefix data filename. Prepare must refuse it, accept
// the repaired inventory, and Commit must recheck the role even when the stored proposal consistently names the
// altered inventory. An otherwise valid filename without its intent cannot commit. Only restoring the inventoried
// descriptor with its matching intent permits the fixture commit. Fixture records
// include one locally encoded Iceberg inventory installed in the fake backend after RecordUpload; this does not
// confirm the listed file exists. A separate worker readback observes its absence.
func TestInventoryRole(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccGenesis)
	x, args := c.admit(c.create())
	loc := genesisLocation(x.e.genesis.Scope, ruTableDir(x, "orders", x.n())+"data/part.parquet")
	inventory := func(role storage.ObjectRole) model.ObjectRef {
		return x.seed("objects.pb", &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(x.id.Transaction),
			AttemptId: uint64(x.n()), Objects: []*storage.Object{{Location: loc, Sha256: sha([]byte("fixture")), ByteLength: 7, Role: role}}})
	}
	pointer, ok := x.e.fb.object("catalog/current.pb")
	if !ok {
		t.Fatal("missing initial pointer")
	}
	args.Inventory = inventory(storage.ObjectRole_OBJECT_ROLE_INDEX_RUN)
	if _, err := x.p.s.Prepare(t.Context(), args); rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" {
		t.Fatalf("Prepare accepted or misclassified a mislabeled inventory: %v", err)
	}
	reg := x.pinned.Registration
	obj := catalog.ClosureObject{Role: catalog.RoleData, Ref: model.ObjectRef{Location: loc, Size: 7, Digest: sha256.Sum256([]byte("fixture"))}}
	if err := x.p.s.RecordUpload(t.Context(), catalog.UploadArgs{Registration: reg, Object: obj}); err != nil {
		t.Fatal(err)
	}
	a, err := x.e.scope.IcebergAttempt(t.Context(), model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		t.Fatal(err)
	}
	readback := catalog.IcebergReadbackArgs{Get: x.e.fb.client("output-readback", 1).Get, Table: model.NewTableName("sales", "orders"),
		Object: obj, Bytes: []byte("fixture")}
	if err := a.CheckOutput(t.Context(), readback); !blob.MissingObject(err) {
		t.Fatalf("recorded intent with missing payload: %v", err)
	}
	for _, test := range []struct {
		name string
		edit func(*model.ObjectRef)
	}{
		{"Error: correct role and prefix without an intent", func(r *model.ObjectRef) { r.Location += ".parquet" }},
		{"Error: upload intent records other bytes", func(r *model.ObjectRef) { r.Digest[0] ^= 1 }},
		{"Error: upload intent records another size", func(r *model.ObjectRef) { r.Size++ }},
	} {
		changed := obj
		test.edit(&changed.Ref)
		ref, raw, err := a.Inventory(t.Context(), []catalog.ClosureObject{changed}, 1024)
		if err != nil {
			t.Fatal(err)
		}
		x.e.fb.seed(x.dir()+"objects.pb", raw)
		args.Inventory = ref
		mark := len(x.e.fb.events())
		checked, err := x.p.s.CheckUploadInventory(t.Context(), reg, raw)
		want, perm := errors.TypeInvalidArgument, rcPermanent
		if changed.Ref.Location != obj.Ref.Location {
			want, perm = errors.TypeTemporaryUnavailable, rcRetryable
		}
		if checked != (model.ObjectRef{}) || rcCheckErr(err, true, want, perm) != "" ||
			cwReadsOnly(x.e.fb.events()[mark:]) != nil {
			t.Fatalf("%s: wrong prospective inventory observation: %v", test.name, err)
		}
		mark = len(x.e.fb.events())
		if _, err := x.p.s.Prepare(t.Context(), args); rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" {
			t.Fatalf("%s: wrong Prepare refusal: %v", test.name, err)
		}
		if ocSince(x.e, mark).count(fakeGet, x.e.fb.on(fakeGet, ruIntent(x, changed.Ref.Location))) != 1 {
			t.Fatalf("%s: did not read the individual upload intent exactly once", test.name)
		}
	}
	ref, raw, err := a.Inventory(t.Context(), []catalog.ClosureObject{obj}, 1024)
	if err != nil || ref.Location != genesisLocation(x.e.genesis.Scope, x.dir()+"objects.pb") {
		t.Fatalf("inventory not bound to admitted attempt: %v, %v", ref, err)
	}
	mark := len(x.e.fb.events())
	checked, err := x.p.s.CheckUploadInventory(t.Context(), reg, raw)
	if err != nil || checked != ref || cwReadsOnly(x.e.fb.events()[mark:]) != nil ||
		ocSince(x.e, mark).count(fakeGet, x.e.fb.on(fakeGet, x.dir()+"objects.pb")) != 0 ||
		ocSince(x.e, mark).count(fakeGet, x.e.fb.on(fakeGet, ruIntent(x, loc))) != 1 {
		t.Fatalf("prospective inventory depended on stored objects.pb or failed to check the individual intent: %v", err)
	}
	wrong := storage.InventoryRecord{FormatVersion: 1, TransactionId: string(reg.Transaction), AttemptId: uint64(reg.Attempt) + 1}
	wrongRaw, err := wrong.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range [][]byte{nil, {0xff}, wrongRaw} {
		mark := len(x.e.fb.events())
		got, err := x.p.s.CheckUploadInventory(t.Context(), reg, invalid)
		if got != (model.ObjectRef{}) || rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" || len(x.e.fb.events()) != mark {
			t.Fatalf("invalid inventory reached storage: %v", err)
		}
	}
	x.e.fb.seed(x.dir()+"objects.pb", raw)
	args.Inventory = ref
	intentPath := ruIntent(x, loc)
	original, ok := x.e.fb.object(intentPath)
	if !ok {
		t.Fatal("RecordUpload did not store the object intent")
	}
	bad := &storage.UploadIntentRecord{}
	if err := bad.UnmarshalVT(original.Data); err != nil {
		t.Fatal(err)
	}
	bad.AttemptId++
	altered, err := bad.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	x.e.fb.seed(intentPath, altered)
	if _, err := x.p.s.Prepare(t.Context(), args); rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" {
		t.Fatalf("misbound stored upload intent was not corrupt: %v", err)
	}
	x.e.fb.seed(intentPath, original.Data)
	pp, err := x.p.s.Prepare(t.Context(), args)
	if err != nil {
		t.Fatalf("Prepare refused the same filename with its actual role: %v", err)
	}
	mark = len(x.e.fb.events())
	lease := x.attempt().GetCapability().GetPublicationLeaseId()
	x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakeGet, intentPath), Unsent: fakeNoConnection})
	if _, err := x.commit(pp); rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" {
		t.Fatalf("unavailable intent evidence on commit was misclassified: %v", err)
	}
	if x.acquires(mark, lease) != 0 || x.attempt().GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
		t.Fatal("unavailable upload intent consumed the prepared capability")
	}
	pp.Inventory = inventory(storage.ObjectRole_OBJECT_ROLE_INDEX_RUN)
	x.restore(func(p *storage.ProposalRecord) { p.Inventory = pcStoredRef(pp.Inventory) })
	if _, err := x.commit(pp); rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" {
		t.Fatalf("Commit accepted or misclassified the relabeled inventory: %v", err)
	}
	current, ok := x.e.fb.object("catalog/current.pb")
	if !ok || current.ETag != pointer.ETag || !bytes.Equal(current.Data, pointer.Data) {
		t.Fatal("the refused commit changed the current pointer")
	}
	loc = genesisLocation(x.e.genesis.Scope, ruTableDir(x, "orders", x.n())+"data/other.parquet")
	pp.Inventory = inventory(storage.ObjectRole_OBJECT_ROLE_DATA)
	x.restore(func(p *storage.ProposalRecord) { p.Inventory = pcStoredRef(pp.Inventory) })
	if _, err := x.commit(pp); rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" {
		t.Fatalf("Commit accepted an otherwise valid location without an upload intent: %v", err)
	}
	current, ok = x.e.fb.object("catalog/current.pb")
	if !ok || current.ETag != pointer.ETag || !bytes.Equal(current.Data, pointer.Data) {
		t.Fatal("the missing upload intent changed the current pointer")
	}
	x.e.fb.seed(x.dir()+"objects.pb", raw)
	pp.Inventory = ref
	x.restore(func(p *storage.ProposalRecord) { p.Inventory = pcStoredRef(pp.Inventory) })
	if result, err := x.commit(pp); err != nil || result.Type() != model.TransactionResultTypeCommitted {
		t.Fatalf("the restored inventory with the original upload intent did not commit: %v %v", result.Type(), err)
	}
	current, ok = x.e.fb.object("catalog/current.pb")
	if !ok || current.ETag == pointer.ETag || bytes.Equal(current.Data, pointer.Data) {
		t.Fatal("the control commit did not advance the pointer")
	}
}
