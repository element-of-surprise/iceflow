//go:build iceflow_duckdb_interop

package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"strings"
	"testing"
	"uuid"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	ice "github.com/apache/iceberg-go"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// nativeDeleteList seeds one real two-row Parquet file and an Avro manifest in their fixture namespace, and returns
// the corresponding list. The one required long field matches seedManifestTable's Iceberg schema.
func nativeDeleteList(t *testing.T, e *ggEnv) []byte {
	t.Helper()
	ctx := t.Context()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64,
		Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"1"})}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	record := b.NewRecordBatch()
	defer record.Release()
	var data, manifest, list bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &data, nil, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(writer.Write(record), writer.Close()); err != nil {
		t.Fatal(err)
	}
	name := func(role catalog.ObjectRole) string {
		path, err := e.scope.IcebergOutput(ctx, ccOrders, model.NewAttemptKey(model.TransactionID(sha([]byte("fixture parent"))), 1), uuid.New(), role)
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	file := name(catalog.RoleData)
	e.fb.seed(e.rel(file), data.Bytes())
	df, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, file, ice.ParquetFile, nil, nil, nil, 2, int64(data.Len()))
	if err != nil {
		t.Fatal(err)
	}
	path := name(catalog.RoleIcebergManifest)
	sc := ice.NewSchema(0, ice.NestedField{ID: 1, Name: "id", Required: true, Type: ice.Int64Type{}})
	m, err := ice.WriteManifest(path, &manifest, 2, *ice.UnpartitionedSpec, sc, 7,
		[]ice.ManifestEntry{ice.NewManifestEntry(ice.EntryStatusADDED, nil, nil, nil, df.Build())})
	if err != nil {
		t.Fatal(err)
	}
	e.fb.seed(e.rel(path), manifest.Bytes())
	seq := int64(1)
	if err := ice.WriteManifestList(2, &list, 7, nil, &seq, 0, []ice.ManifestFile{m}); err != nil {
		t.Fatal(err)
	}
	return list.Bytes()
}

// nativeDeleteTransfer records every native output before its single create-only fixture PUT. The last response
// is lost whether or not its bytes arrive. Candidate confirmation must read the recorded execution and every
// upload intent through the admitting Store before that Store reads the payloads, without retrying any PUT.
func (c *ccCase) nativeDeleteTransfer(e *ggEnv, reg model.Registration, b *integrity.DeleteBuild, reply fakeReply) {
	t := c.t
	t.Helper()
	ctx := t.Context()
	payload := e.fb.client("native-delete-payload", 1)
	child := b.Pairs[e.tables.OrdersV1.TableID].Child
	files := child.Objects
	x := pcTx{e: c.e, id: catalog.Identity{Transaction: reg.Transaction}, pinned: catalog.Pinned{Registration: reg}}
	roles := map[catalog.ObjectRole]storage.ObjectRole{
		catalog.RoleData: storage.ObjectRole_OBJECT_ROLE_DATA, catalog.RoleIcebergMetadata: storage.ObjectRole_OBJECT_ROLE_ICEBERG_METADATA,
		catalog.RoleIcebergManifest: storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST, catalog.RoleIcebergManifestList: storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST_LIST,
	}
	expected := make([]*storage.Object, 0, len(b.Outputs))
	for i, obj := range b.Outputs {
		var body []byte
		for _, file := range files {
			if file.Object == obj {
				body = file.Bytes
				break
			}
		}
		if body == nil {
			t.Fatal("descriptor has no native output bytes")
		}
		role, ok := roles[obj.Role]
		if !ok {
			t.Fatalf("unexpected or repeated native output role %v", obj.Role)
		}

		delete(roles, obj.Role)
		want := &storage.Object{Location: obj.Ref.Location, ByteLength: uint64(len(body)), Sha256: sha(body), Role: role}
		var intent storage.UploadIntentRecord
		ocDecode(t, c.e, ruIntent(&x, obj.Ref.Location), &intent)
		if !intent.Object.EqualVT(want) || intent.TransactionId != string(reg.Transaction) || intent.AttemptId != uint64(reg.Attempt) {
			t.Fatalf("durable upload intent does not bind native file %d before PUT", i)
		}
		expected = append(expected, want)
		last := i == len(b.Outputs)-1
		if last {
			e.fb.arm(fakeFault{Match: e.fb.on(fakePut, e.rel(obj.Ref.Location)), Reply: reply})
		}
		put := fakePutArgs(obj.Ref.Location, body)
		put.IfNoneMatch = true
		if _, err := payload.Put(ctx, put); (err != nil) != last {
			t.Fatalf("unexpected native PUT result at %d: %v", i, err)
		}
	}
	if len(roles) != 0 {
		t.Fatalf("missing native output roles: %v", roles)
	}
	reader := e.fb.client("native-delete-readback", 1)
	mark := len(e.fb.events())
	for _, file := range files {
		if file.Object == b.Outputs[len(b.Outputs)-1] {
			file.Bytes[0] ^= 1
			got, err := b.ReadbackCandidate(ctx, 16*sizes.KiB)
			file.Bytes[0] ^= 1
			if got != nil || rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" || len(e.fb.events()) != mark {
				t.Fatalf("changed local bytes at the last descriptor did not refuse confirmation before I/O: %v", err)
			}
			break
		}
	}
	for _, file := range files {
		if file.Object == b.Outputs[0] {
			file.Bytes[0] ^= 1
			ref, raw, err := b.ReadbackInventory(ctx, reader.Get, 16*sizes.KiB)
			file.Bytes[0] ^= 1
			if ref != (model.ObjectRef{}) || raw != nil || rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" || len(e.fb.events()) != mark {
				t.Fatalf("changed local bytes at the first descriptor reached remote readback: %v", err)
			}
			break
		}
	}
	// A lookalike with identical public fields has no admission-bound record.
	other := &integrity.DeleteBuild{Outputs: b.Outputs, Pairs: b.Pairs}
	if ref, raw, err := other.ReadbackInventory(ctx, reader.Get, 16*sizes.KiB); ref != (model.ObjectRef{}) || raw != nil ||
		rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" || len(e.fb.events()) != mark {
		t.Fatalf("unbound build produced an inventory or read a payload: %v", err)
	}
	// Editing the caller's descriptors in place and clearing the exposed pairs cannot substitute the saved set.
	for i := range b.Outputs {
		b.Outputs[i] = catalog.ClosureObject{}
	}
	clear(b.Pairs)
	canceled, cancel := context.WithCancel(ctx)
	stopAfterGet := func(ctx context.Context, loc string) (blob.Object, error) {
		o, err := reader.Get(ctx, loc)
		cancel()
		return o, err
	}
	ref, raw, err := b.ReadbackInventory(canceled, stopAfterGet, 16*sizes.KiB)
	cancel()
	if ref != (model.ObjectRef{}) || raw != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled readback yielded inventory or lost cancellation: %v", err)
	}
	mark = len(e.fb.events())
	candidate, err := b.ReadbackCandidate(ctx, 16*sizes.KiB)
	prefix := e.fb.name("tables") + "/"
	payloadGet := func(r fakeRequest) bool {
		return r.Op == fakeGet && strings.HasPrefix(r.Name, prefix)
	}
	names := []string{e.fb.name(rtTxRel(reg.Transaction, "status.pb")), e.fb.name(e.rel(reg.Intent.Location))}
	for _, obj := range expected {
		names = append(names, e.fb.name(ruIntent(&x, obj.Location)))
	}
	for _, obj := range expected {
		names = append(names, e.fb.name(e.rel(obj.Location)))
	}
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind != fakeSent {
			continue
		}
		if len(names) == 0 || ev.Request.Op != fakeGet || ev.Request.Client != c.p.client || ev.Request.Name != names[0] {
			t.Fatalf("unexpected confirmation request: %+v; remaining GETs: %v", ev.Request, names)
		}
		names = names[1:]
	}
	if len(names) != 0 {
		t.Fatalf("confirmation omitted GETs: %v", names)
	}
	n := 0
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind != fakeApplied || !payloadGet(ev.Request) {
			continue
		}
		status := 200
		if n == len(expected)-1 && reply == fakeDropped {
			status = 404
		}
		if n >= len(expected) || ev.Request.Client != c.p.client || ev.Request.Name != e.fb.name(e.rel(expected[n].Location)) || ev.Status != status {
			t.Fatalf("unexpected readback at position %d: %s (%d)", n, ev.Request.Name, ev.Status)
		}
		n++
	}
	if n != len(expected) {
		t.Fatalf("readback reached %d of %d outputs", n, len(expected))
	}
	if reply == fakeDropped {
		if !blob.MissingObject(err) || candidate != nil || ocSince(c.e, mark).count(fakeGet, e.fb.on(fakeGet, rtTxRel(reg.Transaction, "status.pb"))) != 1 {
			t.Fatalf("missing final output returned inventory or wrong error: %v", err)
		}
		return
	}
	if err != nil || candidate == nil {
		t.Fatalf("complete readback returned no candidate: %v", err)
	}
	c.checkNativeCandidate(candidate, child.Table.GetMetadata())
	ref, raw = candidate.Inventory, candidate.InventoryBytes
	var inv storage.InventoryRecord
	if err != nil || sha256.Sum256(raw) != ref.Digest || inv.UnmarshalVT(raw) != nil || inv.TransactionId != string(reg.Transaction) ||
		inv.AttemptId != uint64(reg.Attempt) || len(inv.Objects) != len(b.Outputs) {
		t.Fatalf("readback after lost reply did not return this attempt's complete inventory: %v", err)
	}
	for i, o := range inv.Objects {
		if !o.EqualVT(expected[i]) {
			t.Fatalf("readback inventory differs from generated file at %d", i)
		}
	}
	path := ruIntent(&x, expected[len(expected)-1].Location)
	original, ok := e.fb.object(path)
	if !ok {
		t.Fatal("missing intent before conflicting-intent control")
	}
	var changed storage.UploadIntentRecord
	ocDecode(t, c.e, path, &changed)
	changed.Object.ByteLength++
	conflict := c.e.genesis.encode(t, path, &changed, false)
	e.fb.seed(path, conflict.Raw)
	mark = len(e.fb.events())
	bad, err := b.ReadbackCandidate(ctx, 16*sizes.KiB)
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind == fakeSent && payloadGet(ev.Request) {
			t.Fatalf("conflicting upload intent allowed a payload GET: %s", ev.Request.Name)
		}
	}
	if bad != nil || rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" ||
		ocSince(c.e, mark).count(fakeGet, e.fb.on(fakeGet, path)) != 1 || cwReadsOnly(e.fb.events()[mark:]) != nil {
		t.Fatalf("conflicting durable intent produced a candidate or skipped an observation: %v", err)
	}
	e.fb.seed(path, original.Data)
}

// checkNativeCandidate compares every selected catalog table and grant to the pinned base, allowing exactly the
// expected orders metadata change (or none). The fixture's second table participates in neither read nor write.
func (c *ccCase) checkNativeCandidate(candidate *integrity.DeleteCandidate, head model.ObjectRef) {
	c.t.Helper()
	base := c.base.Snapshot
	state := candidate.State
	if state.Generation != base.GetGeneration() || state.GenerationProof != base.GetGenerationProof() ||
		!reflect.DeepEqual(state.CreateGrants, base.GetCreateGrants()) || state.Tables.Len() != 2 || base.GetTables().Len() != 2 {
		c.t.Fatal("candidate changed generation, namespace grants or table count")
	}
	for name, tb := range base.GetTables().All() {
		if name == ccOrders && head != (model.ObjectRef{}) {
			if head == tb.GetMetadata() {
				c.t.Fatal("replacement did not change orders metadata")
			}
			tb = tb.SetMetadata(head)
		}
		got, ok := state.Tables.Get(name)
		if !ok || !reflect.DeepEqual(got.Mutable(), tb.Mutable()) {
			c.t.Fatalf("candidate differs from expected table %v", name)
		}
	}
}

// nativeMutationStage owns the local builder's file-count-bounded disposable directory until the test finishes.
func nativeMutationStage(t *testing.T, files int) staging.Scope {
	t.Helper()
	ctx := t.Context()
	ledger, err := disk.New(ctx, disk.Args{QuotaBytes: sizes.MiB, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	stage, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: ledger, MaxFiles: files})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stage.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	return stage
}

// lateNativeDeclaration leaves one original intent create in flight past the call's indeterminate return.
// An independently checked prefix remains; a copy of the build cannot make another declaration.
func (x *pcTx) lateNativeDeclaration(ctx context.Context, b *integrity.DeleteBuild, cred auth.Credential, index int) {
	t := x.t
	t.Helper()
	if len(b.Outputs) != 4 {
		t.Fatalf("expected four native outputs, got %d", len(b.Outputs))
	}
	original := *b
	// Only the privately bound file set may select declaration targets.
	b.Pairs, b.Outputs = nil, nil
	x.lateIntent(ctx, cred, index, declarationProbe{b, &original, original.Outputs})
}

// nativeDeclarer declares and observes one privately bound set through the actual writer build.
type nativeDeclarer interface {
	DeclareOutputs(context.Context, auth.Credential, int) error
	CheckDeclarations(context.Context, auth.Credential, int) error
}

// declarationProbe keeps the build and its copy beside the independently expected location-ordered file set.
type declarationProbe struct {
	build, copy nativeDeclarer
	outputs     []catalog.ClosureObject
}

// lateIntent holds one declaration after its reply is lost and checks the observable prefix before and after
// late application. No later file may be declared, and the copy cannot spend the same send right again.
func (x *pcTx) lateIntent(ctx context.Context, cred auth.Credential, index int, probe declarationProbe) {
	t := x.t
	t.Helper()
	fb := x.e.fb
	b := probe.build
	names := make([]string, len(probe.outputs))
	for i, o := range probe.outputs {
		names[i] = ruIntent(x, o.Ref.Location)
	}
	mark := len(fb.events())
	if err := b.DeclareOutputs(ctx, auth.Credential{}, 16*sizes.KiB); fakeTypeOf(err) != errors.TypeUnauthenticated || len(fb.events()) != mark {
		t.Fatalf("uncredentialed declaration consulted storage: %v", err)
	}
	on := fb.on(fakePut, names[index])
	held := fb.arm(fakeFault{Match: on, Hold: true})
	call := chGo(ctx, func() error { return b.DeclareOutputs(ctx, cred, 16*sizes.KiB) })
	held.InFlight()
	held.Respond(fakeLost)
	if err := call.wait(t); rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" {
		t.Fatalf("absent intent after lost answer returned %v", err)
	}
	since := ocSince(x.e, mark)
	for i, name := range names {
		_, exists := fb.object(name)
		sends := since.count(fakePut, fb.on(fakePut, name))
		loc := probe.outputs[i].Ref.Location
		if exists != (i < index) || sends > 1 || (sends == 1) != (i <= index) || since.count(fakePut, func(r fakeRequest) bool { return fb.locate(r.Name) == loc }) != 0 {
			t.Fatalf("partial declaration %d: stored %t, sent %d, or payload unexpectedly sent", i, exists, sends)
		}
	}
	mark = len(fb.events())
	if err := probe.copy.DeclareOutputs(ctx, cred, 16*sizes.KiB); rcCheckErr(err, true, errors.TypePreconditionFailed, rcPermanent) != "" || len(fb.events()) != mark {
		t.Fatalf("copy repeated a spent declaration: %v", err)
	}
	check := func(observed int) {
		t.Helper()
		mark := len(fb.events())
		err := b.CheckDeclarations(ctx, cred, 16*sizes.KiB)
		complete := observed == len(names)
		if complete && err != nil || !complete && rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" {
			t.Fatalf("read-only observation with %d declarations present: %v", observed, err)
		}
		sent := ocSince(x.e, mark)
		for i, name := range names {
			n := sent.count(fakeGet, fb.on(fakeGet, name))
			if n > 1 || (n == 1) != (i <= observed) {
				t.Fatalf("observation with %d declarations present read intent %d %d times", observed, i, n)
			}
		}
		if cwReadsOnly(fb.events()[mark:]) != nil || sent.count(fakeGet, func(r fakeRequest) bool {
			return strings.HasPrefix(r.Name, fb.name("tables")+"/") || r.Name == fb.name(crRegistry)
		}) != 0 {
			t.Fatal("declaration observation sent a mutation or read registry or payloads")
		}
	}
	check(index)
	if ev := held.Apply(); ev.Status != 201 {
		t.Fatalf("unanswered declaration did not remain capable of landing: %v", ev)
	}
	var intent storage.UploadIntentRecord
	check(index + 1)
	ocDecode(t, x.e, names[index], &intent)
	o := probe.outputs[index]
	if intent.TransactionId != string(x.id.Transaction) || intent.AttemptId != uint64(x.n()) ||
		intent.Object.GetLocation() != o.Ref.Location || intent.Object.GetSha256() != hex.EncodeToString(o.Ref.Digest[:]) {
		t.Fatal("late upload intent differs from the original output")
	}
}
