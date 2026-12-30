package service

import (
	"fmt"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
)

// versions serves two immutable snapshots, rejecting historical lookups for any other ID.
type versions struct {
	listingCatalog
	past       model.ImCatalogSnapshot
	pastRecord model.ObjectKey
	afterPast  func()
}

// At returns the historical test snapshot only for its exact ID.
func (v *versions) At(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, error) {
	if id != v.past.GetID() {
		return model.ImCatalogSnapshot{}, errReleased
	}
	return v.past, nil
}

// AtRecord returns only the named fixture ancestor and its own record.
func (v *versions) AtRecord(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, model.ObjectKey, error) {
	snap, err := v.At(ctx, id)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectKey{}, err
	}
	if v.afterPast != nil {
		v.afterPast()
	}
	return snap, v.pastRecord, nil
}

// metadataApp constructs an admitted application over snapshots with distinct owners and schemas.
// The historical table grants READ; the current grant and identity are independent inputs.
func metadataApp(t testing.TB, perm pb.TablePermission, id byte, hydrated bool) (*Application, *versions) {
	t.Helper()
	makeSnap := func(n, tableID byte, grant pb.TablePermission, schema bool) model.ImCatalogSnapshot {
		name := model.NewTableName("ns", "one")
		table := model.Table{Name: name, ID: model.TableID{15: tableID}, ACL: []model.Grant{{Principal: caller, Permission: grant}},
			Owner: model.Owner{Node: "node", ReplicaID: uint64(n), Endpoint: "node:443", Generation: model.GenerationID{15: n}, Epoch: uint64(n)}}
		if schema {
			s, err := model.FreezeSchema(t.Context(), &pb.Schema{Id: int32(n)})
			if err != nil {
				t.Fatal(err)
			}
			table.Schema = s
		}
		snap := model.CatalogSnapshot{ID: model.SnapshotID{15: n}, ParentID: model.SnapshotID{15: n - 1}, Sequence: uint64(n - 1),
			CommittedAt: time.Unix(int64(n), 17).UTC(), Tables: map[model.TableName]model.ImTable{name: table.Immutable()}}
		return snap.Immutable()
	}
	v := &versions{past: makeSnap(1, 1, pb.TablePermission_TABLE_PERMISSION_READ, true)}
	v.view.Snapshot = makeSnap(2, id, perm, hydrated)
	v.pastRecord = model.NewObjectKey("past", model.Digest{1})
	v.view.Pointer.Snapshot = model.ObjectRef{Location: "current", Digest: model.Digest{2}}
	p, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: v})
	if err != nil {
		t.Fatal(err)
	}
	return &Application{policy: p, schemaLifetime: time.Minute, life: lifecycle{open: true}}, v
}

// TestHistoricalRenamedGrant checks the renamed UUID's grant rather than the grant of a table reusing its old name.
func TestHistoricalRenamedGrant(t *testing.T) {
	t.Parallel()
	const read, write = pb.TablePermission_TABLE_PERMISSION_READ, pb.TablePermission_TABLE_PERMISSION_WRITE
	for _, test := range []struct {
		name                 string
		renamed, replacement pb.TablePermission
		wantErr              bool
	}{
		{"Success: renamed table still grants READ", read, write, false},
		{"Error: replacement grant does not apply to renamed table", write, read, true},
	} {
		app, v := metadataApp(t, test.replacement, 2, false)
		tables := v.view.Snapshot.GetTables().Copy()
		key := model.NewTableName("ns", "renamed")
		peer := model.Table{Name: key, ID: model.TableID{15: 1}, ACL: []model.Grant{{Principal: caller, Permission: test.renamed}}}
		tables[key] = peer.Immutable()
		v.view.Snapshot = v.view.Snapshot.SetTables(immutable.NewMap(tables))
		req := &pb.DescribeTableRequest{Table: &pb.TableIdentifier{Namespace: "ns", Name: "one"},
			Snapshot: &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: v.past.GetID().String()}}}
		sel, err := app.policy.ReadTable(auth.WithPrincipal(t.Context(), caller), req)
		if v.reads != 1 || (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED ||
			!test.wantErr && (sel.Record != v.pastRecord || sel.Table.GetName().Name() != "one") {
			t.Errorf("%s: reads=%d, selected %v, error %v", test.name, v.reads, sel.Table.GetName(), err)
		}
	}
}

// BenchmarkHistoricalGrant checks the current grant for a historical table whose name and UUID still match.
// It measures policy evaluation over two already loaded snapshots, not catalog or schema I/O.
func BenchmarkHistoricalGrant(b *testing.B) {
	app, v := metadataApp(b, pb.TablePermission_TABLE_PERMISSION_READ, 1, false)
	tables := v.view.Snapshot.GetTables().Copy()
	for i := 1; i < 4096; i++ {
		name := model.NewTableName("ns", fmt.Sprintf("peer%d", i))
		peer := model.Table{Name: name, ID: model.TableID{0: 1, 14: byte(i >> 8), 15: byte(i)}}
		tables[name] = peer.Immutable()
	}
	v.view.Snapshot = v.view.Snapshot.SetTables(immutable.NewMap(tables))
	ctx := auth.WithPrincipal(b.Context(), caller)
	req := &pb.DescribeTableRequest{Table: &pb.TableIdentifier{Namespace: "ns", Name: "one"},
		Snapshot: &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: v.past.GetID().String()}}}
	b.ReportAllocs()
	for b.Loop() {
		sel, err := app.policy.ReadTable(ctx, req)
		if err != nil || sel.Record != v.pastRecord {
			b.Fatal("historical selection", err)
		}
	}
}

// TestSelectionCancellation checks that a successful catalog read finishing under cancellation cannot return
// a current header or trigger another grant read to describe a historical table.
func TestSelectionCancellation(t *testing.T) {
	t.Parallel()
	for _, past := range []bool{false, true} {
		app, v := metadataApp(t, pb.TablePermission_TABLE_PERMISSION_READ, 1, true)
		ctx, cancel := context.WithCancel(auth.WithPrincipal(t.Context(), caller))
		if past {
			v.afterPast = cancel
			sel := &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: v.past.GetID().String()}}
			reply, err := app.DescribeTable(ctx, auth.Credential{}, &pb.DescribeTableRequest{Snapshot: sel, Table: &pb.TableIdentifier{Namespace: "ns", Name: "one"}})
			if reply != nil || !errors.Is(err, context.Canceled) || v.reads != 0 {
				t.Error("canceled ancestor selection", reply, err, v.reads)
			}
		} else {
			v.afterRead = cancel
			reply, err := app.InspectSnapshot(ctx, &pb.InspectSnapshotRequest{})
			if reply != nil || !errors.Is(err, context.Canceled) || v.reads != 1 {
				t.Error("canceled head selection", reply, err, v.reads)
			}
		}
		cancel()
	}
}

// TestGrantViewCancellation checks that a current read completing under cancellation cannot disclose stored grants
// to either a caller inspecting its own access or an administrator inspecting the namespace.
func TestGrantViewCancellation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		call func(context.Context, *Application) (bool, error)
	}{
		{"Error: no access report", func(ctx context.Context, app *Application) (bool, error) {
			got, err := app.InspectAccess(ctx, &pb.InspectAccessRequest{Namespace: "ns"})
			return got != nil, err
		}},
		{"Error: no administrative grant set", func(ctx context.Context, app *Application) (bool, error) {
			got, err := app.GetGrants(ctx, &admin.GrantTarget{Target: &admin.GrantTarget_NamespaceCreate{NamespaceCreate: "ns"}})
			return got != nil, err
		}},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(auth.WithPrincipal(t.Context(), caller))
		db := &listingCatalog{afterRead: cancel}
		p, err := authorize.New(ctx, authorize.NewArgs{Catalog: db, Administrators: immutable.NewSlice([]model.Principal{caller})})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		got, err := test.call(ctx, &Application{policy: p, life: lifecycle{open: true}})
		cancel()
		if got || !errors.Is(err, context.Canceled) || db.reads != 1 {
			t.Errorf("%s: response present %t, %v after %d reads", test.name, got, err, db.reads)
		}
	}
}

// TestDescribeTable distinguishes the selected table's metadata from the current stable ID's grants.
func TestDescribeTable(t *testing.T) {
	t.Parallel()
	const read, write = pb.TablePermission_TABLE_PERMISSION_READ, pb.TablePermission_TABLE_PERMISSION_WRITE
	tests := []struct {
		name     string
		past     bool
		grant    pb.TablePermission
		id       byte
		hydrated bool
		wantErr  pb.ErrorKind
	}{
		{"Success: current schema and owner", false, read, 1, true, 0},
		{"Success: historical schema and owner", true, read, 1, false, 0},
		{"Error: expired access to the historical table", true, write, 1, true, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED},
		{"Error: recreated name does not authorize its old identity", true, read, 2, true, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED},
		{"Error: revoked reader gets no hydration information", false, write, 1, false, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED},
	}
	for _, test := range tests {
		app, v := metadataApp(t, test.grant, test.id, test.hydrated)
		cred := auth.Credential{Scheme: "Bearer", Token: "fixture"}
		app.readSchema = func(_ context.Context, r tableio.MetadataRead) (model.Schema, error) {
			selected := v.view.Snapshot.GetID()
			ref := v.view.Pointer.Snapshot
			record := model.NewObjectKey(ref.Location, ref.Digest)
			if test.past {
				selected = v.past.GetID()
				record = v.pastRecord
			}
			if test.wantErr != 0 || r.Credential != cred || r.Snapshot != selected || r.Record != record {
				t.Fatalf("%s: unexpected metadata admission", test.name)
			}
			return r.Table.GetSchema(), nil
		}
		req := &pb.DescribeTableRequest{Table: &pb.TableIdentifier{Namespace: "ns", Name: "one"}}
		want := int32(2)
		if test.past {
			req.Snapshot = &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: v.past.GetID().String()}}
			want = 1
		}
		got, err := app.DescribeTable(auth.WithPrincipal(t.Context(), caller), cred, req)
		if test.wantErr != 0 {
			if got != nil || errors.Details(err).GetKind() != test.wantErr {
				t.Errorf("%s: got %v, %v", test.name, got, err)
			}
			continue
		}
		if err != nil || got.GetTable().GetSchema().GetId() != want || got.GetTable().GetOwner().GetEpoch() != uint64(want) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}

// TestDescribeTableMissingField withholds a selected catalog definition that the hydrated schema cannot describe.
func TestDescribeTableMissingField(t *testing.T) {
	t.Parallel()
	app, views := metadataApp(t, pb.TablePermission_TABLE_PERMISSION_READ, 1, true)
	c, err := model.FreezeConstraint(t.Context(), &pb.Constraint{Id: "00000000-0000-4000-8000-000000000003", Name: "n",
		Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	name := model.NewTableName("ns", "one")
	v := views.view.Snapshot.Mutable()
	table := v.Tables[name]
	v.Tables[name] = table.SetConstraints(immutable.NewSlice([]model.Constraint{c}))
	views.view.Snapshot = v.Immutable()
	app.readSchema = func(_ context.Context, r tableio.MetadataRead) (model.Schema, error) { return r.Table.GetSchema(), nil }
	reply, err := app.DescribeTable(auth.WithPrincipal(t.Context(), caller), auth.Credential{Scheme: "Bearer", Token: "fixture"},
		&pb.DescribeTableRequest{Table: &pb.TableIdentifier{Namespace: "ns", Name: "one"}})
	// Callers must distinguish corrupt stored metadata from a malformed request or missing permission.
	if reply != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
		t.Fatalf("description %v, error %v", reply, err)
	}
}

// TestDescribeTableDeadline checks that the reader and its registration share the shorter deadline and
// that a reader completing cleanup after cancellation cannot deliver the schema.
func TestDescribeTableDeadline(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		shortened bool
		wantErr   bool
	}{
		{"Success: hydration bounded by the service", false, false},
		{"Success: earlier caller deadline retained", true, false},
		{"Error: caller canceled before schema delivery", true, true},
	} {
		app, _ := metadataApp(t, pb.TablePermission_TABLE_PERMISSION_READ, 1, true)
		timeout := time.Hour
		if test.shortened {
			timeout = 30 * time.Second
		}
		ctx, cancel := context.WithTimeout(auth.WithPrincipal(t.Context(), caller), timeout)
		end, _ := ctx.Deadline()
		app.readSchema = func(call context.Context, r tableio.MetadataRead) (model.Schema, error) {
			deadline, ok := call.Deadline()
			if !ok || !deadline.Equal(r.Deadline) || test.shortened != deadline.Equal(end) || deadline.After(end) {
				t.Fatalf("%s: reader %v, registration %v, caller %v", test.name, deadline, r.Deadline, end)
			}
			if test.wantErr {
				cancel()
			}
			return r.Table.GetSchema(), nil
		}
		got, err := app.DescribeTable(ctx, auth.Credential{}, &pb.DescribeTableRequest{Table: &pb.TableIdentifier{Namespace: "ns", Name: "one"}})
		cancel()
		if (err != nil) != test.wantErr || (got == nil) != test.wantErr || test.wantErr && !errors.Is(err, context.Canceled) {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
	}
}

// TestInspectSnapshot checks the selected version's header and refuses invalid selectors without reading the head.
func TestInspectSnapshot(t *testing.T) {
	t.Parallel()
	app, v := metadataApp(t, 0, 1, false)
	ctx := auth.WithPrincipal(t.Context(), caller)
	tests := []struct {
		name    string
		sel     *pb.SnapshotSelection
		want    model.ImCatalogSnapshot
		wantErr bool
	}{
		{"Success: default head", nil, v.view.Snapshot, false},
		{"Success: authenticated ancestor", &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: v.past.GetID().String()}}, v.past, false},
		{"Error: empty selection is not the head", &pb.SnapshotSelection{}, model.ImCatalogSnapshot{}, true},
		{"Error: false current is not the head", &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_Current{}}, model.ImCatalogSnapshot{}, true},
	}
	for _, test := range tests {
		reads := v.reads
		got, err := app.InspectSnapshot(ctx, &pb.InspectSnapshotRequest{Snapshot: test.sel})
		if test.wantErr {
			if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || v.reads != reads {
				t.Errorf("%s: got %v, %v", test.name, got, err)
			}
			continue
		}
		s := got.GetSnapshot()
		if err != nil || s.GetId() != test.want.GetID().String() || s.GetParentId() != test.want.GetParentID().String() ||
			s.GetSequence() != test.want.GetSequence() || !s.GetCommittedAt().AsTime().Equal(test.want.GetCommittedAt()) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}

// TestResolveOwner checks routing permissions, admission before storage and cancellation at catalog return.
func TestResolveOwner(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		grant pb.TablePermission
		table model.TableName
		reads int
		kind  pb.ErrorKind
	}{
		{"Success: write-only caller can route", pb.TablePermission_TABLE_PERMISSION_WRITE, model.NewTableName("ns", "one"), 1, 0},
		{"Error: no current grant returns no route", 0, model.NewTableName("ns", "one"), 1, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED},
		{"Error: well-formed absent table", 0, model.NewTableName("ns", "absent"), 1, pb.ErrorKind_ERROR_KIND_NOT_FOUND},
		{"Error: malformed namespace", 0, model.NewTableName("a/b", "one"), 0, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		app, v := metadataApp(t, test.grant, 1, false)
		got, err := app.ResolveOwner(auth.WithPrincipal(t.Context(), caller), test.table)
		// A malformed request must not be retried as if the table or its current grant might change.
		if v.reads != test.reads || test.kind == 0 && (err != nil || got.Epoch != 2) ||
			test.kind != 0 && (errors.Details(err).GetKind() != test.kind || got != (model.Owner{})) {
			t.Errorf("%s: got %+v, %v after %d reads", test.name, got, err, v.reads)
		}
	}
	for _, test := range []struct {
		name       string
		catalogErr error
		want       error
	}{
		{"Error: canceled catalog success yields no owner", nil, context.Canceled},
		{"Error: canceled catalog failure keeps its cause", errReleased, errReleased},
	} {
		app, v := metadataApp(t, pb.TablePermission_TABLE_PERMISSION_WRITE, 1, false)
		ctx, cancel := context.WithCancel(auth.WithPrincipal(t.Context(), caller))
		v.afterRead, v.err = cancel, test.catalogErr
		got, err := app.ResolveOwner(ctx, model.NewTableName("ns", "one"))
		cancel()
		if got != (model.Owner{}) || !errors.Is(err, test.want) || v.reads != 1 {
			t.Errorf("%s: got %+v, %v after %d reads", test.name, got, err, v.reads)
		}
	}
}
