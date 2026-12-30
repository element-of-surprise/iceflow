package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
	"uuid"

	iceberg "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// attachTableResolver opens a catalog process whose resolver reads native objects in its own scope under options.
func attachTableResolver(t *testing.T, e *ggEnv, options ...tableio.ClosureOption) rcProcess {
	t.Helper()
	p, err := ggAttach(e, func(args *catalog.NewArgs) {
		source := e.fb.client("native-closure-"+uuid.New().String(), 1)
		r, err := tableio.NewClosureResolver(t.Context(), source, args.Scope, options...)
		if err != nil {
			t.Fatal(err)
		}
		args.Dependencies.Closure = r
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// seedManifestTable writes v2 metadata referencing a native manifest list, returning both exact fixture references.
func seedManifestTable(t *testing.T, e *ggEnv, b testBinding, list []byte) (testBinding, model.ObjectRef) {
	t.Helper()
	dir := fmt.Sprintf("tables/%s/%s/attempts/%s/1/metadata/", b.Namespace, b.Table, sha([]byte(uuid.New().String())))
	seed := func(name string, data []byte) model.ObjectRef {
		e.fb.seed(dir+name, data)
		return model.ObjectRef{Location: genesisLocation(e.genesis.Scope, dir+name), Digest: sha256.Sum256(data), Size: int64(len(data))}
	}
	ref := seed("snap-7.avro", list)
	b.Metadata = seed("table.metadata.json", fmt.Appendf(nil, `{"format-version":2,"table-uuid":%q,"location":%q,
				"last-sequence-number":1,"last-updated-ms":10,"last-column-id":1,"current-schema-id":0,"schemas":[
				{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}],
				"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,
				"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],"current-snapshot-id":7,
				"snapshots":[{"snapshot-id":7,"sequence-number":1,"timestamp-ms":10,"manifest-list":%q}]}`,
		b.TableID.String(), genesisLocation(e.genesis.Scope, dir), ref.Location))
	return b, ref
}

// TestReadRootResolvedManifest checks transitive borrows from a historical two-table closure. A later snapshot's
// corrupt manifest list prevents Protect from registering anything, including the other table's valid closure.
func TestReadRootResolvedManifest(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	var list bytes.Buffer
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	items, il := seedManifestTable(t, e, e.tables.Items, list.Bytes())
	orders, ol := seedManifestTable(t, e, e.tables.OrdersV1, list.Bytes())
	bad, bl := seedManifestTable(t, e, orders, []byte("not an Avro manifest list"))
	for _, version := range []testBinding{orders, bad} {
		ptr := e.publish(e.fb.clock.Now(), ggTable(e, items), ggTable(e, version))
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := attachTableResolver(t, e)
	pin := e.cursor(3, items.TableID, orders.TableID)
	all, live := ptRegistrations(t, e)
	limited := attachTableResolver(t, e, tableio.WithClosureBudget(3, items.Metadata.Size+orders.Metadata.Size+il.Size+ol.Size))
	refused, err := limited.s.Protect(t.Context(), catalog.ProtectArgs{Pin: pin, Objects: 4, Borrows: 1})
	if n, l := ptRegistrations(t, e); n != all || l != live || refused != nil ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
		t.Fatalf("incomplete historical closure: root %v, registrations (%d,%d), error %v", refused, n, l, err)
	}
	root := ptProtect(t, p, pin, 4, 1)
	if n, l := ptRegistrations(t, e); n != all+1 || l != live+1 {
		t.Fatalf("Protect: registrations (%d,%d), started with (%d,%d)", n, l, all, live)
	}
	wrong := ol
	wrong.Digest[0] ^= 1
	tests := []struct {
		name    string
		ref     model.ObjectRef
		wantErr bool
	}{
		{"Success: items manifest list", il, false},
		{"Success: historical orders manifest list", ol, false},
		{"Error: successor manifest list", bl, true},
		{"Error: selected location with wrong digest", wrong, true},
	}
	for _, test := range tests {
		b, err := root.Borrow(t.Context(), ptKey(test.ref), pin.Credential)
		if b != nil {
			got := b.Object()
			b.Close()
			if got != test.ref {
				t.Fatalf("%s: borrowed %v, want %v", test.name, got, test.ref)
			}
		}
		if (err != nil) != test.wantErr || (b == nil) != test.wantErr {
			t.Fatalf("%s: borrow %v, error %v", test.name, b, err)
		}
	}
	blobs := e.fb.client(crClient, 1)
	files := crCache(t, blobs, crDir(t), 2)
	reads := []struct {
		name     string
		location string
		role     catalog.ObjectRole
		limit    int64
		cred     auth.Credential
		wantErr  pb.ErrorKind
	}{
		{"Error: unknown location checks credential first", bl.Location, catalog.RoleIcebergManifestList, il.Size, auth.Credential{}, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED},
		{"Error: successor is not captured", bl.Location, catalog.RoleIcebergManifestList, il.Size, pin.Credential, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: captured length exceeds budget", il.Location, catalog.RoleIcebergManifestList, il.Size - 1, pin.Credential, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Success: verified list by location and role", il.Location, catalog.RoleIcebergManifestList, il.Size, pin.Credential, 0},
		{"Error: wrong role on warmed bytes", il.Location, catalog.RoleIcebergManifest, il.Size, pin.Credential, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: wrong credential on warmed bytes", il.Location, catalog.RoleIcebergManifestList, il.Size, auth.Credential{}, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED},
	}
	for _, test := range reads {
		before := crGets(e)
		h, err := files.GetLocation(t.Context(), cache.LocationArgs{Root: root, Location: test.location,
			Credential: test.cred, Role: test.role, MaxBytes: test.limit})
		if test.wantErr != 0 {
			if h != nil || errors.Details(err).GetKind() != test.wantErr || crGets(e) != before {
				t.Fatalf("%s: handle, wrong error or Blob read: %v", test.name, err)
			}
			continue
		}
		if err != nil || h.Size() != il.Size {
			t.Fatalf("%s: %v", test.name, err)
		}
		got := make([]byte, h.Size())
		n, err := h.Reader().ReadAt(got, 0)
		if n != len(got) || err != nil && err != io.EOF || !bytes.Equal(got, list.Bytes()) {
			t.Fatalf("%s: wrong list: %v", test.name, err)
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := root.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	before, l := ptRegistrations(t, e)
	if l != live {
		t.Fatalf("Close: %d live registrations, initially %d", l, live)
	}
	pin = e.cursor(4, items.TableID, orders.TableID)
	r, err := p.s.Protect(t.Context(), catalog.ProtectArgs{Pin: pin, Objects: 4, Borrows: 1})
	if r != nil || err == nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
		t.Fatalf("corrupt successor: got root %v, error %v", r, err)
	}
	if n, l := ptRegistrations(t, e); n != before || l != live {
		t.Fatalf("failed Protect changed registrations from (%d,%d) to (%d,%d)", before, live, n, l)
	}
}

// canceledReadRelease parks the final registry update, cancels the reading caller, then lets independent
// cleanup finish. It requires cancellation and no live registration and returns the withheld result for inspection.
func canceledReadRelease[T any](t *testing.T, ctx context.Context, e *ggEnv, read func(context.Context) (T, error)) T {
	t.Helper()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	match := e.fb.on(fakePut, crRegistry)
	release := e.fb.arm(fakeFault{Stall: true, Match: func(req fakeRequest) bool {
		var state storage.LifetimesRecord
		return match(req) && len(req.body) > 0 && state.UnmarshalVT(req.body) == nil && len(state.Registrations) == 0
	}})
	g := context.Pool(ctx).Default().Group()
	var out T
	var cause error
	g.Go(ctx, func(context.Context) error {
		out, cause = read(call)
		return nil
	})
	release.Stalled()
	cancel()
	release.Send()
	if err := g.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, live := ptRegistrations(t, e); live != 0 || !errors.Is(cause, context.Canceled) {
		t.Fatalf("canceled read release: live=%d error=%v", live, cause)
	}
	return out
}

// TestProtectedMetadataRead reads exact immutable metadata files under actual Store registrations and cache
// borrows using the native closure resolver, including metadata-only types, head and byte-length mismatches, a revoked warm hit
// and corrupt metadata. Fixed binary and decimal have bounded scan profiles but no rewrite profile.
func TestProtectedMetadataRead(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	e.control.policy.Acquisitions = 128
	types := []string{"int", "long", "fixed[16]", "string", "string", "float", "double", "timestamp_ns", "fixed[0]", "decimal(38, 17)"}
	var firstSize int64
	for i, typ := range types {
		b := e.tables.OrdersV1
		rel := fmt.Sprintf("tables/sales/orders/attempts/%s/1/metadata/%05d-%s.metadata.json", sha([]byte(typ)), i, uuid.New())
		id := b.TableID.String()
		if i == 3 {
			id = uuid.New().String()
		}
		name := fmt.Sprintf("value%d", i)
		if i == 4 {
			name = ""
		}
		body := []byte(fmt.Sprintf(`{"format-version":2,"table-uuid":%q,"location":"file:///fixture","last-sequence-number":0,
			"last-updated-ms":10,"last-column-id":10,"schemas":[{"type":"struct","schema-id":%d,
			"fields":[{"id":7,"name":%q,"required":true,"type":%q}]},{"type":"struct","schema-id":17,
			"fields":[{"id":9,"name":"old","required":false,"type":"string"}]}],"current-schema-id":%d,
			"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
			"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0}`, id, i, name, typ, i))
		e.fb.seed(rel, body)
		if i == 0 {
			firstSize = int64(len(body))
		}
		b.Metadata = model.ObjectRef{Location: genesisLocation(e.genesis.Scope, rel), Digest: sha256.Sum256(body), Size: int64(len(body))}
		ptr := e.publish(e.fb.clock.Now(), ggTable(e, b))
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := attachTableResolver(t, e)
	store := e.fb.client(crClient, 1)
	m, err := tableio.New(t.Context(), tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 4), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	pin := e.cursor(3, e.tables.OrdersV1.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	unknown := modelID(t, model.ParseSnapshotID, uuid.New().String())
	missing, missingKey, err := p.s.AtRecord(ctx, unknown)
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_NOT_FOUND || !missing.GetID().IsZero() || missingKey != (model.ObjectKey{}) {
		t.Fatalf("unknown snapshot returned ID %v, key %v, error %v", missing.GetID(), missingKey, err)
	}
	snapshot, err := p.s.At(ctx, pin.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	base, ok := snapshot.GetTables().Get(model.NewTableName("sales", "orders"))
	if !ok {
		t.Fatal("missing historical orders table")
	}
	ref := base.GetMetadata()
	wrongDigest, wrongLocation := ref, ref
	wrongDigest.Digest[0] ^= 1
	wrongLocation.Location += ".alias"
	successor, err := p.s.At(ctx, modelID(t, model.ParseSnapshotID, e.ids[4]))
	if err != nil {
		t.Fatal(err)
	}
	next, ok := successor.GetTables().Get(base.GetName())
	if !ok || next.GetID() != base.GetID() || next.GetMetadata() == base.GetMetadata() {
		t.Fatal("fixture lacks distinct metadata heads of the same table")
	}
	resolverReads := func() int {
		return len(e.fb.journal(fakeReturned, func(r fakeRequest) bool { return strings.HasPrefix(r.Client, "native-closure-") && r.Op == fakeGet }))
	}
	stored := e.snaps[3]
	record := model.NewObjectKey(stored.Location, sha256.Sum256(stored.Raw))
	head := e.snaps[3+len(types)-1]
	headKey := model.NewObjectKey(head.Location, sha256.Sum256(head.Raw))
	if schema := canceledReadRelease(t, ctx, e, func(call context.Context) (model.Schema, error) {
		return m.ReadSchema(call, p.s, tableio.MetadataRead{Table: base, Snapshot: pin.Snapshot, Record: record,
			Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: fakeGuard})
	}); schema.Wire() != nil {
		t.Fatal("canceled release returned a schema")
	}
	for _, test := range []struct {
		name    string
		size    int64
		wantErr bool
	}{
		{"Success: accurate observed length", firstSize, false},
		{"Error: wrong length on warmed metadata", firstSize - 1, true},
	} {
		expected := ref
		expected.Size = test.size
		got, err := m.ReadSchema(ctx, p.s, tableio.MetadataRead{Table: base.SetMetadata(expected), Snapshot: pin.Snapshot,
			Record: record, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: fakeGuard})
		if (err != nil) != test.wantErr || (got.Wire() == nil) != test.wantErr || test.wantErr && fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatalf("%s: schema present %v, error %v", test.name, got.Wire() != nil, err)
		}
		if _, live := ptRegistrations(t, e); live != 0 {
			t.Fatalf("%s: leaked %d registrations", test.name, live)
		}
	}
	for _, test := range []struct {
		name   string
		table  model.ImTable
		record model.ObjectKey
	}{
		{"Error: same table from successor snapshot", next, record},
		{"Error: wrong logical name", base.SetName(model.NewTableName("other", "orders")), record},
		{"Error: wrong digest at the selected location", base.SetMetadata(wrongDigest), record},
		{"Error: selected digest at another location", base.SetMetadata(wrongLocation), record},
		{"Error: exact table but zero digest at the catalog location", base, model.NewObjectKey(stored.Location, model.Digest{})},
		{"Error: exact table but different catalog location", base, model.NewObjectKey(e.snaps[4].Location, sha256.Sum256(stored.Raw))},
		{"Error: current record supplied for historical cursor", base, headKey},
	} {
		all, live := ptRegistrations(t, e)
		before := resolverReads()
		got, err := m.ReadSchema(ctx, p.s, tableio.MetadataRead{Table: test.table, Snapshot: pin.Snapshot, Record: test.record, Credential: pin.Credential,
			Deadline: pin.Deadline, CloseTimeout: time.Second})
		if n, l := ptRegistrations(t, e); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT ||
			got.Wire() != nil || n != all || l != live || before != resolverReads() {
			t.Fatalf("%s: registrations (%d,%d), new resolver reads %d, error %v", test.name, n, l, resolverReads()-before, err)
		}
	}
	tests := []struct {
		name    string
		version int
		typ     *pb.DataType
		wantErr pb.ErrorKind
		revoke  bool
	}{
		{"Success: evolved metadata", 1, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), 0, false},
		{"Success: earlier schema after the evolved read", 0, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT32), 0, false},
		{"Success: fixed binary is not UUID", 2, &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}, 0, false},
		{"Error: metadata belongs to a different table UUID", 3, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, false},
		{"Error: invalid stored field is not a caller argument error", 4, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, false},
		{"Success: Iceberg float retains its width", 5, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32), 0, false},
		{"Success: Iceberg double retains its width", 6, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64), 0, false},
		{"Success: decimal retains precision and scale", 9, &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 17}}}, 0, false},
		{"Error: nanoseconds are not projected as microseconds", 7, nil, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, false},
		{"Error: zero fixed width is corrupt", 8, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, false},
		{"Error: revoked reader gets no bytes even on a hit", 0, nil, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, true},
	}
	for _, test := range tests {
		sid := modelID(t, model.ParseSnapshotID, e.ids[3+test.version])
		s, record, err := p.s.AtRecord(ctx, sid)
		stored := e.snaps[3+test.version]
		if err != nil || record != model.NewObjectKey(stored.Location, sha256.Sum256(stored.Raw)) {
			t.Fatalf("%s: wrong catalog record: %v", test.name, err)
		}
		table, _ := s.GetTables().Get(model.NewTableName("sales", "orders"))
		if test.revoke {
			e.access.policy.revoke(pin.Principal)
		}
		gets := crGets(e)
		got, err := m.ReadSchema(ctx, p.s, tableio.MetadataRead{Table: table, Snapshot: sid, Record: record, Credential: pin.Credential,
			Deadline: pin.Deadline, CloseTimeout: time.Second})
		if test.wantErr != 0 {
			if err == nil || got.Wire() != nil || errors.Details(err).GetKind() != test.wantErr {
				t.Fatalf("%s: got %v, %v", test.name, got.Wire(), err)
			}
		} else {
			wire := got.Wire()
			if err != nil || len(wire.GetFields()) != 1 || wire.Id != int32(test.version) {
				t.Fatalf("%s: got %v, %v", test.name, wire, err)
			}
			f := wire.Fields[0]
			if f.Id != 7 || !f.Required || f.Name != fmt.Sprintf("value%d", test.version) || !f.Type.EqualVT(test.typ) {
				t.Errorf("%s: got field %v", test.name, f)
			}
			if test.typ.GetFixedBytes() != 0 || test.typ.GetDecimal() != nil {
				r := tableio.MetadataRead{Table: table, Snapshot: sid, Record: record,
					Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
				image, err := m.ReadFlatTable(ctx, p.s, r)
				b := image.Batch.Wire()
				if err != nil || len(b.GetSchema().GetColumns()) != 1 || !b.Schema.Columns[0].Type.EqualVT(test.typ) || len(b.Rows) != 0 {
					t.Fatalf("%s: expected empty image with declared type: %v", test.name, err)
				}
				if w, err := m.ReadRewriteTable(ctx, p.s, r); w.Batch.Wire() != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
					t.Fatalf("%s: rewrite input admitted a read-only schema: %v", test.name, err)
				}
				if c, err := m.CaptureCompaction(ctx, p.s, r, 1024); c != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
					t.Fatalf("%s: compaction treated a read-only schema as eligible or idle: %v", test.name, err)
				}
			}
		}
		if _, live := ptRegistrations(t, e); live != 0 || test.revoke && crGets(e) != gets {
			t.Fatalf("%s: %d live registrations, %d new cache Blob reads", test.name, live, crGets(e)-gets)
		}
		if test.version == 0 {
			r := tableio.MetadataRead{Table: table, Snapshot: sid, Record: record, Credential: pin.Credential,
				Deadline: pin.Deadline, CloseTimeout: time.Second}
			checkAddColumn(t, ctx, m, p.s, r, test.revoke)
		}
	}

	got, err := m.ReadSchema(ctx, p.s, tableio.MetadataRead{Table: base.SetMetadata(wrongDigest), Snapshot: pin.Snapshot,
		Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
	if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
		t.Fatalf("revoked caller observed head mismatch: %v", err)
	}
	got, err = m.ReadSchema(ctx, p.s, tableio.MetadataRead{Table: base, Snapshot: pin.Snapshot, Record: headKey,
		Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
	if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
		t.Fatalf("revoked caller observed catalog record mismatch: %v", err)
	}
}

// checkAddColumn checks a selected nonlatest schema below a retired allocator gap and a higher retained schema ID.
func checkAddColumn(t *testing.T, ctx context.Context, m *tableio.Manager, s *catalog.Store, r tableio.MetadataRead, revoked bool) {
	t.Helper()
	field := &pb.Field{Id: 11, Name: "note", Documentation: "optional note", Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)}
	if revoked {
		got, err := m.PreviewAddColumn(ctx, s, r, field)
		if got.Wire() != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("cached metadata authorized an ADD preview: %v", err)
		}
		return
	}
	tests := []struct {
		name    string
		id      int32
		label   string
		typ     *pb.DataType
		wantErr bool
	}{
		{"Success: fresh allocation beyond retired gap", 11, "note", field.Type, false},
		{"Error: retired allocation not in any retained schema", 10, "note", field.Type, true},
		{"Error: new ID collides with existing name", 11, "value0", field.Type, true},
		{"Success: fresh optional single precision field", 11, "note", primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32), false},
		{"Success: fresh optional double precision field", 11, "note", primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64), false},
		{"Error: typed nil primitive cannot describe a field", 11, "note", &pb.DataType{Kind: (*pb.DataType_Primitive)(nil)}, true},
		{"Error: typed nil decimal cannot describe a field", 11, "note", &pb.DataType{Kind: (*pb.DataType_Decimal)(nil)}, true},
		{"Error: decimal scale exceeds precision", 11, "note", &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 2, Scale: 3}}}, true},
		{"Success: fixed field at the reader width limit", 11, "note", &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 4096}}, false},
		{"Error: fixed field beyond reader width", 11, "note", &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 4097}}, true},
		{"Error: zero fixed width", 11, "note", &pb.DataType{Kind: &pb.DataType_FixedBytes{}}, true},
		{"Error: typed nil fixed variant", 11, "note", &pb.DataType{Kind: (*pb.DataType_FixedBytes)(nil)}, true},
	}
	for _, test := range tests {
		field.Id, field.Name, field.Type = test.id, test.label, test.typ
		got, err := m.PreviewAddColumn(ctx, s, r, field)
		if (err != nil) != test.wantErr || test.wantErr && got.Wire() != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr {
			continue
		}
		expected := field.CloneVT()
		field.Documentation = "changed after preview"
		next := got.Wire()
		if next.GetId() != 18 || len(next.GetFields()) != 2 || next.Fields[0].Name != "value0" ||
			next.Fields[0].Id != 7 || !next.Fields[1].EqualVT(expected) {
			t.Fatalf("%s: incorrect selected schema or ownership: %v", test.name, next)
		}
	}
}
