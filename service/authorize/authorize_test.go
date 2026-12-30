package authorize_test

import (
	"fmt"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	read      = pb.TablePermission_TABLE_PERMISSION_READ
	write     = pb.TablePermission_TABLE_PERMISSION_WRITE
	readWrite = pb.TablePermission_TABLE_PERMISSION_READ_WRITE
	noAction  = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION

	invalid         = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	denied          = pb.ErrorKind_ERROR_KIND_UNAUTHORIZED
	notFound        = pb.ErrorKind_ERROR_KIND_NOT_FOUND
	unauthenticated = pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED
	unsupported     = pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
	unavailable     = pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE
)

// Table, snapshot and constraint numbers of the fixture catalog. lines is a provisional create, absent from it, and
// none numbers the nil UUID.
const (
	none      = 0
	orders    = 1
	customers = 2
	audit     = 3
	secret    = 4
	lines     = 10
	unknown   = 99

	current = 100
	past    = 101

	customersKey = 200
	ordersFK     = 201
)

// ident returns the canonical UUID text numbered n.
func ident(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012x", n) }

func tableID(n int) model.TableID {
	if n == none {
		return model.TableID{}
	}
	return model.TableID(uuid.MustParse(ident(n)))
}

func snapshotID(n int) model.SnapshotID { return model.SnapshotID(uuid.MustParse(ident(n))) }

func principal(n int) model.Principal {
	return model.Principal{Provider: "entra", TenantID: ident(0xa00), SubjectID: ident(0xb00 + n)}
}

var (
	alice         = principal(1)
	administrator = principal(2)
	bob           = principal(3)
)

// kind returns the error kind and permanence a client sees for a policy error. The Application methods that consult the
// policy (InspectAccess, ResolveOwner, GetGrants and, through requireAdmin, the administration methods) return its
// errors unchanged to the transport's handlers, which send them through errors.ToStatus: its codeFor chooses the gRPC
// code from the kind, and the client's errors.FromStatus restores a permanent detail as an error wrapping ErrPermanent.
func kind(err error) (pb.ErrorKind, bool) {
	d := errors.Details(err)
	return d.GetKind(), d.GetPermanent()
}

// check reports a mismatch between err and the expected outcome. Every authorization error is permanent, so the
// client's errors.FromStatus restores it wrapping ErrPermanent.
func check(t *testing.T, test, name string, err error, wantErr bool, want pb.ErrorKind) {
	t.Helper()
	switch {
	case (err != nil) != wantErr:
		t.Errorf("%s(%s): got err == %v, wantErr == %t", test, name, err, wantErr)
	case err != nil:
		if k, permanent := kind(err); k != want || !permanent {
			t.Errorf("%s(%s): got kind %v permanent %t, want permanent %v", test, name, k, permanent, want)
		}
	}
}

// currentCatalog serves view as the current catalog, or err when set. Tests replace view between calls.
type currentCatalog struct {
	catalog.Metadata
	view  catalog.View
	err   error
	calls int
}

func (c *currentCatalog) Current(context.Context) (catalog.View, error) {
	c.calls++
	return c.view, c.err
}

// authenticator is a scripted auth.Authenticator that counts its calls and records the last credential it was given.
type authenticator struct {
	principal  model.Principal
	err        error
	calls      int
	credential auth.Credential
}

func (a *authenticator) Authenticate(ctx context.Context, credential auth.Credential) (model.Principal, error) {
	a.calls++
	a.credential = credential
	return a.principal, a.err
}

func grants(p model.Principal, permission pb.TablePermission) []model.Grant {
	return []model.Grant{{Principal: p, Permission: permission}}
}

func storedFK(t *testing.T, id, parent int, onDelete pb.ReferenceAction) model.Constraint {
	t.Helper()
	fk := &pb.ForeignKeyConstraint{
		ChildFieldIds: []int32{2}, ParentTableUuid: ident(parent), ParentConstraintId: ident(customersKey),
		OnDelete: onDelete, OnUpdate: noAction,
	}
	c, err := model.FreezeConstraint(t.Context(), &pb.Constraint{
		Id: ident(id), Name: "customer", Definition: &pb.Constraint_ForeignKey{ForeignKey: fk},
	})
	if err != nil {
		t.Fatalf("freezing a stored foreign key: %v", err)
	}
	return c
}

func storedKey(t *testing.T, id int) model.Constraint {
	t.Helper()
	c, err := model.FreezeConstraint(t.Context(), &pb.Constraint{
		Id: ident(id), Name: "key", Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}},
	})
	if err != nil {
		t.Fatalf("freezing a stored key: %v", err)
	}
	return c
}

func snapshot(id int, tables map[string]*model.Table, creates []model.NamespaceGrant) model.ImCatalogSnapshot {
	m := make(map[model.TableName]model.ImTable, len(tables))
	for name, table := range tables {
		table.Name = model.NewTableName("sales", name)
		m[table.Name] = table.Immutable()
	}
	s := model.CatalogSnapshot{ID: snapshotID(id), Tables: m, CreateGrants: creates}
	return s.Immutable()
}

func ref(name string) *pb.TableIdentifier { return &pb.TableIdentifier{Namespace: "sales", Name: name} }

func refs(names ...string) []*pb.TableIdentifier {
	out := make([]*pb.TableIdentifier, 0, len(names))
	for _, name := range names {
		out = append(out, ref(name))
	}
	return out
}

func int64Type() *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
}

func column(id int32) *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
}

func scan(name string) *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: ref(name)}}}
}

func join(left, right *pb.Relation) *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: pb.JoinKind_JOIN_KIND_CROSS, Left: left, Right: right}}}
}

func derived(q *pb.QueryPlan) *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Derived{Derived: &pb.DerivedRelation{Query: q, Alias: "d"}}}
}

func query(from *pb.Relation) *pb.QueryPlan {
	return &pb.QueryPlan{From: from, Select: []*pb.Projection{{Expression: column(1), Label: "id"}}}
}

func wireGrant(p model.Principal, permission pb.TablePermission) *pb.Grant {
	return &pb.Grant{
		Principal:  &pb.Principal{Provider: p.Provider, TenantId: p.TenantID, SubjectId: p.SubjectID},
		Permission: permission,
	}
}

func initialACL(grants ...*pb.Grant) *pb.InitialACL { return &pb.InitialACL{Grants: grants} }

// newFK is a create-mode foreign key from child field 2 to the parent table's key.
func newFK(parent int) *pb.Constraint {
	fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{2}, ParentTableUuid: ident(parent), ParentConstraintId: ident(customersKey)}
	return &pb.Constraint{Name: "customer", Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}}
}

func createOp(name string, acl *pb.InitialACL, constraints ...*pb.Constraint) *pb.Operation {
	schema := &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "id", Required: true, Type: int64Type()},
		{Id: 2, Name: "customer", Type: int64Type()},
	}}
	return &pb.Operation{Operation: &pb.Operation_Create{Create: &pb.CreateTable{
		Table: ref(name), Schema: schema, Constraints: constraints, InitialAcl: acl,
	}}}
}

func appendOp(name string, q *pb.QueryPlan) *pb.Operation {
	source := &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}
	return &pb.Operation{Operation: &pb.Operation_Append{Append: &pb.Append{Table: ref(name), Source: source}}}
}

func updateOp(name string) *pb.Operation {
	value := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: int64Type(), Value: &pb.Scalar_Integer{Integer: 7},
	}}}
	return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{
		Table: ref(name), Assignments: []*pb.Assignment{{FieldId: 2, Value: value}},
	}}}
}

func mergeOp(name string, q *pb.QueryPlan) *pb.Operation {
	source := &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}
	when := []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}}}
	return &pb.Operation{Operation: &pb.Operation_Merge{Merge: &pb.Merge{Table: ref(name), Source: source, When: when}}}
}

func dropOp(name string) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_Drop{Drop: &pb.DropTable{Table: ref(name)}}}
}

func queryOp(q *pb.QueryPlan) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_Query{Query: q}}
}

func restoreOp(name string, source, table int) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_Restore{Restore: &pb.Restore{
		Table: ref(name), SourceSnapshotId: ident(source), SourceTableUuid: ident(table),
	}}}
}

func addConstraintOp(name string, c *pb.Constraint) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_AddConstraint{AddConstraint: &pb.AddConstraint{Table: ref(name), Constraint: c}}}
}

func dropConstraintOp(table, constraint int) *pb.Operation {
	r := &pb.ConstraintReference{TableUuid: ident(table), ConstraintId: ident(constraint)}
	return &pb.Operation{Operation: &pb.Operation_DropConstraint{DropConstraint: &pb.DropConstraint{Constraint: r}}}
}

func modeOp(table, constraint int) *pb.Operation {
	r := &pb.ConstraintReference{TableUuid: ident(table), ConstraintId: ident(constraint)}
	return &pb.Operation{Operation: &pb.Operation_ConstraintMode{ConstraintMode: &pb.SetConstraintMode{
		Constraints: []*pb.ConstraintReference{r}, Mode: pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE,
	}}}
}

// world is a current catalog, a request against it and the execution plan compiled for that request. Test rows edit
// a fresh world before it is frozen into arguments.
type world struct {
	principal model.Principal
	// tables are the current tables in namespace "sales", keyed by name.
	tables  map[string]*model.Table
	creates []model.NamespaceGrant
	request *pb.ExecuteTransactionRequest
	// bindings, reads, writes and roots are the plan's names and table and snapshot numbers.
	bindings map[string]int
	reads    []int
	writes   []int
	roots    []int
}

// newWorld is the valid control: alice creates lines with an FK to customers and an explicit initial ACL, appends
// rows read from orders, updates orders, queries a join of orders and customers and returns lines after the create.
func newWorld(t *testing.T) *world {
	return &world{
		principal: alice,
		tables: map[string]*model.Table{
			"orders": {
				ID: tableID(orders), ACL: grants(alice, readWrite), RestoreGrants: []model.Principal{alice},
				Constraints: []model.Constraint{storedFK(t, ordersFK, customers, noAction)},
			},
			"customers": {
				ID: tableID(customers), ACL: grants(alice, read), ReferenceGrants: []model.Principal{alice},
				Constraints: []model.Constraint{storedKey(t, customersKey)},
			},
			"audit":  {ID: tableID(audit), ACL: grants(alice, write)},
			"secret": {ID: tableID(secret)},
		},
		creates: []model.NamespaceGrant{{Namespace: "sales", Principal: alice}},
		request: &pb.ExecuteTransactionRequest{
			Version:        1,
			IdempotencyKey: "request-1",
			ReadSet:        refs("customers", "lines", "orders"),
			WriteSet:       refs("lines", "orders"),
			Operations: []*pb.Operation{
				createOp("lines", initialACL(wireGrant(alice, readWrite)), newFK(customers)),
				appendOp("lines", query(scan("orders"))),
				updateOp("orders"),
				queryOp(query(join(scan("orders"), scan("customers")))),
			},
			Results:  []*pb.ResultProjection{{Operation: 0, Query: query(scan("lines"))}},
			Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000},
		},
		bindings: map[string]int{"orders": orders, "customers": customers, "lines": lines},
		reads:    []int{orders, customers, lines},
		writes:   []int{orders, lines},
	}
}

// restoring replaces the request with one restore of orders from the snapshot past, a protected restore root of the
// plan. orders keeps its current FK to customers, which the plan reads.
func restoring(t *testing.T, w *world) {
	w.request.ReadSet, w.request.WriteSet, w.request.Results = nil, refs("orders"), nil
	w.request.Operations = []*pb.Operation{restoreOp("orders", past, orders)}
	w.bindings = map[string]int{"orders": orders}
	w.reads, w.writes, w.roots = []int{customers}, []int{orders}, []int{past}
}

// constraining replaces the request with constraint DDL on orders: a mode change and a drop of its current FK, then a
// new FK to customers.
func constraining(t *testing.T, w *world) {
	w.request.ReadSet, w.request.WriteSet, w.request.Results = nil, refs("orders"), nil
	w.request.Operations = []*pb.Operation{
		modeOp(orders, ordersFK), dropConstraintOp(orders, ordersFK), addConstraintOp("orders", newFK(customers)),
	}
	w.bindings = map[string]int{"orders": orders}
	w.reads, w.writes = []int{customers}, []int{orders}
}

func (w *world) current() model.ImCatalogSnapshot { return snapshot(current, w.tables, w.creates) }

func (w *world) policy(t *testing.T) *authorize.Policy {
	t.Helper()
	p, err := authorize.New(t.Context(), authorize.NewArgs{
		Catalog:        &currentCatalog{view: catalog.View{Snapshot: w.current()}},
		Administrators: immutable.NewSlice([]model.Principal{administrator}),
	})
	if err != nil {
		t.Fatalf("constructing a policy: %v", err)
	}
	return p
}

func (w *world) access(t *testing.T) *authorize.Access {
	t.Helper()
	a, err := authorize.NewAccess(t.Context(), authorize.AccessArgs{
		Authenticator:  &authenticator{},
		Administrators: immutable.NewSlice([]model.Principal{administrator}),
	})
	if err != nil {
		t.Fatalf("constructing an access checker: %v", err)
	}
	return a
}

func ids(numbers []int) immutable.Slice[model.TableID] {
	out := make([]model.TableID, 0, len(numbers))
	for _, n := range numbers {
		out = append(out, tableID(n))
	}
	return immutable.NewSlice(out)
}

func (w *world) plan() catalog.ExecutionPlan {
	bindings := make(map[model.TableName]model.TableID, len(w.bindings))
	for name, n := range w.bindings {
		bindings[model.NewTableName("sales", name)] = tableID(n)
	}
	roots := make([]model.SnapshotID, 0, len(w.roots))
	for _, n := range w.roots {
		roots = append(roots, snapshotID(n))
	}
	return catalog.ExecutionPlan{
		Sets:         model.EffectiveSets{Reads: ids(w.reads), Writes: ids(w.writes)},
		Bindings:     immutable.NewMap(bindings),
		RestoreRoots: immutable.NewSlice(roots),
	}
}

func (w *world) frozen(t *testing.T) model.Request {
	t.Helper()
	request, err := model.FreezeRequest(t.Context(), w.principal, w.request)
	if err != nil {
		t.Fatalf("freezing the fixture request: %v", err)
	}
	return request
}

func (w *world) args(t *testing.T) authorize.WriteArgs {
	t.Helper()
	return authorize.WriteArgs{Request: w.frozen(t), Plan: w.plan()}
}

// BenchmarkWriteBoundTable measures one existing-table UPDATE against a fixed catalog with 4095 unrelated tables.
// The fake metadata provider returns the same immutable view on every call; this does not measure storage I/O.
func BenchmarkWriteBoundTable(b *testing.B) {
	tables := map[string]*model.Table{"orders": {ID: tableID(orders), ACL: grants(alice, write)}}
	for i := 1; i < 4096; i++ {
		tables[fmt.Sprintf("other%d", i)] = &model.Table{ID: tableID(orders + i)}
	}
	p, err := authorize.New(b.Context(), authorize.NewArgs{Catalog: &currentCatalog{view: catalog.View{Snapshot: snapshot(current, tables, nil)}}})
	if err != nil {
		b.Fatal(err)
	}
	req, err := model.FreezeRequest(b.Context(), alice, &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "update",
		WriteSet: refs("orders"), Operations: []*pb.Operation{updateOp("orders")}, Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000}})
	if err != nil {
		b.Fatal(err)
	}
	w := world{bindings: map[string]int{"orders": orders}, writes: []int{orders}}
	args := authorize.WriteArgs{Request: req, Plan: w.plan()}
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Write(b.Context(), args); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkWriteRepeatedTarget evaluates 32 operations against one immutable table with a 256-grant ACL.
func BenchmarkWriteRepeatedTarget(b *testing.B) {
	acl := grants(alice, write)
	for i := range 255 {
		acl = append(acl, grants(principal(1000+i), read)...)
	}
	snap := snapshot(current, map[string]*model.Table{"orders": {ID: tableID(orders), ACL: acl}}, nil)
	p, err := authorize.New(b.Context(), authorize.NewArgs{Catalog: &currentCatalog{view: catalog.View{Snapshot: snap}}})
	if err != nil {
		b.Fatal(err)
	}
	wire := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "updates", WriteSet: refs("orders"),
		Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000}}
	for range 32 {
		wire.Operations = append(wire.Operations, updateOp("orders"))
	}
	req, err := model.FreezeRequest(b.Context(), alice, wire)
	if err != nil {
		b.Fatal(err)
	}
	w := world{bindings: map[string]int{"orders": orders}, writes: []int{orders}}
	args := authorize.WriteArgs{Request: req, Plan: w.plan()}
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Write(b.Context(), args); err != nil {
			b.Fatal(err)
		}
	}
}

func TestWrite(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		edit     func(*testing.T, *world)
		wantErr  bool
		wantKind pb.ErrorKind
	}{
		{name: "Success: ordered create, append, update, query and result"},
		{
			name: "Success: an administrator needs no grants or capabilities",
			edit: func(t *testing.T, w *world) {
				w.principal, w.creates = administrator, nil
				for _, table := range w.tables {
					table.ACL, table.RestoreGrants, table.ReferenceGrants = nil, nil, nil
				}
			},
		},
		{
			name: "Error: create without namespace CREATE",
			edit: func(t *testing.T, w *world) { w.creates = nil }, wantErr: true, wantKind: denied,
		},
		{
			name: "Error: CREATE on another namespace",
			edit: func(t *testing.T, w *world) {
				w.creates = []model.NamespaceGrant{{Namespace: "sales2", Principal: alice}}
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: CREATE granted to another principal",
			edit: func(t *testing.T, w *world) {
				w.creates = []model.NamespaceGrant{{Namespace: "sales", Principal: bob}}
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: create with only the deprecated ACL",
			edit: func(t *testing.T, w *world) {
				c := w.request.Operations[0].GetCreate()
				c.Acl, c.InitialAcl = c.GetInitialAcl().GetGrants(), nil
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an administrator also needs an explicit initial ACL",
			edit: func(t *testing.T, w *world) {
				w.principal = administrator
				c := w.request.Operations[0].GetCreate()
				c.Acl, c.InitialAcl = c.GetInitialAcl().GetGrants(), nil
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: create names a published table",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[0].GetCreate().Table = ref("orders")
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Success: an explicitly empty initial ACL",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[0].GetCreate().InitialAcl = initialACL()
				w.request.Operations = append(w.request.Operations[:1], w.request.Operations[2:]...)
				w.request.Results = nil
			},
		},
		{
			name: "Error: an empty initial ACL grants the creator no WRITE",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[0].GetCreate().InitialAcl = initialACL()
				w.request.Results = nil
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: an empty initial ACL grants the creator no READ",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[0].GetCreate().InitialAcl = initialACL()
				w.request.Operations = append(w.request.Operations[:1], w.request.Operations[2:]...)
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: a write-only initial ACL denies the returned result",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[0].GetCreate().InitialAcl = initialACL(wireGrant(alice, write))
			},
			wantErr: true, wantKind: denied,
		},
		{
			name:    "Error: a new FK without REFERENCES on its parent",
			edit:    func(t *testing.T, w *world) { w.tables["customers"].ReferenceGrants = nil },
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: READ_WRITE does not imply REFERENCES",
			edit: func(t *testing.T, w *world) {
				w.tables["customers"].ACL, w.tables["customers"].ReferenceGrants = grants(alice, readWrite), nil
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: a new FK to an unpublished parent",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[0].GetCreate().Constraints = []*pb.Constraint{newFK(lines)}
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a new FK to a table the request created",
			edit: func(t *testing.T, w *world) {
				w.request.Operations = append(w.request.Operations, addConstraintOp("orders", newFK(lines)))
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an administrator's new FK to a table the request created",
			edit: func(t *testing.T, w *world) {
				w.principal = administrator
				w.request.Operations = append(w.request.Operations, addConstraintOp("orders", newFK(lines)))
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an administrator's new FK to a parent an earlier operation dropped",
			edit: func(t *testing.T, w *world) {
				w.principal = administrator
				w.request.WriteSet, w.writes = refs("customers", "lines", "orders"), append(w.writes, customers)
				w.request.Operations = append(w.request.Operations, dropOp("customers"), addConstraintOp("orders", newFK(customers)))
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an append source without READ",
			edit: func(t *testing.T, w *world) {
				w.tables["orders"].ACL = grants(alice, write)
				w.request.Operations = w.request.Operations[:3]
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Success: a merge from a source with READ",
			edit: func(t *testing.T, w *world) { w.request.Operations[3] = mergeOp("orders", query(scan("customers"))) },
		},
		{
			name: "Error: a merge source without READ",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[3] = mergeOp("orders", query(scan("customers")))
				w.tables["customers"].ACL = nil
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Success: a derived relation's source with READ",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[3] = queryOp(query(join(scan("orders"), derived(query(scan("customers"))))))
			},
		},
		{
			name: "Error: a derived relation's source without READ",
			edit: func(t *testing.T, w *world) {
				w.request.Operations[3] = queryOp(query(join(scan("orders"), derived(query(scan("customers"))))))
				w.tables["customers"].ACL = nil
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Success: integrity-only reads need no READ",
			edit: func(t *testing.T, w *world) {
				w.request.Operations = w.request.Operations[:3]
				w.tables["customers"].ACL = nil
			},
		},
		{
			name:    "Error: a joined source without READ",
			edit:    func(t *testing.T, w *world) { w.tables["customers"].ACL = nil },
			wantErr: true, wantKind: denied,
		},
		{
			name: "Success: a cascade target with WRITE",
			edit: func(t *testing.T, w *world) { w.writes = append(w.writes, audit) },
		},
		{
			name:    "Error: a cascade target without WRITE",
			edit:    func(t *testing.T, w *world) { w.writes = append(w.writes, secret) },
			wantErr: true, wantKind: denied,
		},
		{
			name:    "Error: an effective write outside the current catalog",
			edit:    func(t *testing.T, w *world) { w.writes = append(w.writes, unknown) },
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: an effective read outside the current catalog",
			edit:    func(t *testing.T, w *world) { w.reads = append(w.reads, unknown) },
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: a query source missing from the declared read set",
			edit:    func(t *testing.T, w *world) { w.request.ReadSet = refs("customers", "lines") },
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an administrator's query sources must be declared too",
			edit: func(t *testing.T, w *world) {
				w.principal = administrator
				w.request.ReadSet = refs("customers", "lines")
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: a query source missing from the effective reads",
			edit:    func(t *testing.T, w *world) { w.reads = []int{customers, lines} },
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: a query source the plan does not bind",
			edit:    func(t *testing.T, w *world) { delete(w.bindings, "orders") },
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a published name bound to another table's UUID",
			edit: func(t *testing.T, w *world) {
				w.bindings["orders"] = audit
				w.reads, w.writes = append(w.reads, audit), append(w.writes, audit)
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a new name bound to a current table's UUID",
			edit: func(t *testing.T, w *world) {
				delete(w.bindings, "customers")
				w.bindings["alias"] = customers
				w.request.ReadSet = refs("alias", "lines", "orders")
				w.request.Operations[3] = queryOp(query(scan("alias")))
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: two new names bound to one UUID",
			edit: func(t *testing.T, w *world) {
				w.bindings["alias"] = lines
				w.request.ReadSet = refs("alias", "customers", "lines", "orders")
				w.request.Operations = append(w.request.Operations, queryOp(query(scan("alias"))))
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a create bound to the nil UUID",
			edit: func(t *testing.T, w *world) {
				w.bindings["lines"] = none
				w.reads, w.writes = []int{orders, customers, none}, []int{orders, none}
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an administrator's create bound to the nil UUID",
			edit: func(t *testing.T, w *world) {
				w.principal = administrator
				w.bindings["lines"] = none
				w.reads, w.writes = []int{orders, customers, none}, []int{orders, none}
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: an unused name bound to the nil UUID",
			edit:    func(t *testing.T, w *world) { w.bindings["alias"] = none },
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an administrator's unused name bound to the nil UUID",
			edit: func(t *testing.T, w *world) {
				w.principal = administrator
				w.bindings["alias"] = none
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: the nil UUID among the effective reads",
			edit:    func(t *testing.T, w *world) { w.reads = append(w.reads, none) },
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: the nil UUID among the effective writes",
			edit:    func(t *testing.T, w *world) { w.writes = append(w.writes, none) },
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a provisional create bound to a published UUID",
			edit: func(t *testing.T, w *world) {
				w.bindings["lines"], w.writes = secret, []int{orders, secret}
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: a mutation target missing from the declared write set",
			edit:    func(t *testing.T, w *world) { w.request.WriteSet = refs("lines") },
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: a mutation target missing from the effective writes",
			edit:    func(t *testing.T, w *world) { w.writes = []int{lines} },
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: an update without WRITE",
			edit:    func(t *testing.T, w *world) { w.tables["orders"].ACL = grants(alice, read) },
			wantErr: true, wantKind: denied,
		},
		{
			name: "Success: a drop with WRITE",
			edit: func(t *testing.T, w *world) { w.request.Operations = append(w.request.Operations, dropOp("orders")) },
		},
		{
			name: "Error: a dropped table is not readable later in the request",
			edit: func(t *testing.T, w *world) {
				ops := w.request.Operations
				w.request.Operations = []*pb.Operation{ops[0], ops[1], ops[2], dropOp("orders"), ops[3]}
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Success: a result projected before a later drop",
			edit: func(t *testing.T, w *world) {
				w.request.Operations = append(w.request.Operations, dropOp("orders"))
				w.request.Results = append(w.request.Results, &pb.ResultProjection{Operation: 3, Query: query(scan("orders"))})
			},
		},
		{
			name: "Error: a result projected after a drop reads the dropped table",
			edit: func(t *testing.T, w *world) {
				w.request.Operations = append(w.request.Operations, dropOp("orders"))
				w.request.Results = append(w.request.Results, &pb.ResultProjection{Operation: 4, Query: query(scan("orders"))})
			},
			wantErr: true, wantKind: invalid,
		},
		{name: "Success: restore with current RESTORE and WRITE", edit: restoring},
		{
			name: "Success: an administrator restores without grants",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.principal = administrator
				w.tables["orders"].ACL, w.tables["orders"].RestoreGrants = nil, nil
			},
		},
		{
			name: "Error: restore without RESTORE",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.tables["orders"].RestoreGrants = nil
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: restore without WRITE",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.tables["orders"].ACL = grants(alice, read)
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: RESTORE granted to another principal",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.tables["orders"].RestoreGrants = []model.Principal{bob}
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: restore source table UUID differs from the target's",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.request.Operations[0] = restoreOp("orders", past, audit)
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: restore source is not a protected root of the plan",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.roots = nil
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an administrator's restore source is not a protected root of the plan",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.principal, w.roots = administrator, nil
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Success: the current base as the restore source",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.request.Operations[0] = restoreOp("orders", current, orders)
				w.roots = nil
			},
		},
		{
			name: "Success: a restore needs no REFERENCES on its table's FK parents",
			edit: func(t *testing.T, w *world) {
				restoring(t, w)
				w.tables["customers"].ReferenceGrants = nil
			},
		},
		{name: "Success: constraint DDL with WRITE and REFERENCES", edit: constraining},
		{
			name: "Error: a constraint drop without WRITE",
			edit: func(t *testing.T, w *world) {
				constraining(t, w)
				w.tables["orders"].ACL = grants(alice, read)
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: a constraint add without WRITE",
			edit: func(t *testing.T, w *world) {
				constraining(t, w)
				w.request.Operations = []*pb.Operation{w.request.Operations[0], w.request.Operations[2]}
				w.tables["orders"].ACL = grants(alice, read)
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: an added FK without REFERENCES",
			edit: func(t *testing.T, w *world) {
				constraining(t, w)
				w.tables["customers"].ReferenceGrants = nil
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: a constraint drop on a table outside the write set",
			edit: func(t *testing.T, w *world) {
				constraining(t, w)
				w.bindings["customers"] = customers
				w.request.Operations[1] = dropConstraintOp(customers, customersKey)
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a constraint drop on an unpublished table",
			edit: func(t *testing.T, w *world) {
				constraining(t, w)
				w.request.Operations[1] = dropConstraintOp(unknown, customersKey)
			},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a constraint mode change outside the effective sets",
			edit: func(t *testing.T, w *world) {
				constraining(t, w)
				w.bindings["audit"] = audit
				w.request.Operations[0] = modeOp(audit, ordersFK)
			},
			wantErr: true, wantKind: invalid,
		},
	}
	for _, test := range tests {
		w := newWorld(t)
		if test.edit != nil {
			test.edit(t, w)
		}
		err := w.policy(t).Write(t.Context(), w.args(t))
		check(t, "TestWrite", test.name, err, test.wantErr, test.wantKind)
	}
}

// TestCanceledPolicyRead checks that an already-ended request does not start a current-view read for authorization.
func TestCanceledPolicyRead(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	c := &currentCatalog{err: errors.New("unexpected catalog read")}
	p, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: c})
	if err != nil {
		t.Fatal(err)
	}
	writeArgs := w.args(t)
	readArgs := authorize.ReadArgs{Principal: alice, Tables: ids([]int{orders})}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		name  string
		check func(context.Context) error
	}{
		{"Error: read under an ended request", func(ctx context.Context) error { return p.Read(ctx, readArgs) }},
		{"Error: write under an ended request", func(ctx context.Context) error { return p.Write(ctx, writeArgs) }},
	} {
		before := c.calls
		if err := test.check(ctx); !errors.Is(err, context.Canceled) || c.calls != before {
			t.Errorf("%s: got %v after %d catalog reads", test.name, err, c.calls-before)
		}
	}
}

// TestWriteUsesCurrentGrants changes the catalog between two checks of one request: the second sees the revocation.
func TestWriteUsesCurrentGrants(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	cat := &currentCatalog{view: catalog.View{Snapshot: w.current()}}
	policy, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: cat})
	if err != nil {
		t.Fatalf("TestWriteUsesCurrentGrants: constructing a policy: %v", err)
	}
	args := w.args(t)
	if err := policy.Write(t.Context(), args); err != nil {
		t.Fatalf("TestWriteUsesCurrentGrants: before revocation: %v", err)
	}
	w.tables["orders"].ACL = grants(alice, read)
	cat.view = catalog.View{Snapshot: w.current()}
	err = policy.Write(t.Context(), args)
	check(t, "TestWriteUsesCurrentGrants", "after revocation", err, true, denied)

	cat.err = errors.E(t.Context(), errors.CatStorage, errors.TypeTemporaryUnavailable, errors.New("unavailable"))
	err = policy.Write(t.Context(), args)
	if k, permanent := kind(err); k != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || permanent {
		t.Errorf("TestWriteUsesCurrentGrants: got err == %v, want the catalog's own retryable error", err)
	}
	if cat.calls != 3 {
		t.Errorf("TestWriteUsesCurrentGrants: loaded the current catalog %d times, want once per check", cat.calls)
	}
}

func TestReadUsesCurrentStableIdentity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		principal  model.Principal
		permission pb.TablePermission
		recreated  bool
		wantErr    bool
		wantKind   pb.ErrorKind
	}{
		{name: "Success: current read grant", principal: alice, permission: read},
		{name: "Success: current read-write grant", principal: alice, permission: readWrite},
		{name: "Success: an administrator reads an empty ACL", principal: administrator},
		{name: "Error: write does not grant returned rows", principal: alice, permission: write, wantErr: true, wantKind: denied},
		{name: "Error: empty ACL denies", principal: alice, wantErr: true, wantKind: denied},
		{name: "Error: another principal's grant", principal: bob, permission: read, wantErr: true, wantKind: denied},
		{
			name: "Error: name reuse does not authorize an old UUID", principal: alice, permission: read, recreated: true,
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: an administrator cannot read an old UUID either", principal: administrator, recreated: true,
			wantErr: true, wantKind: denied,
		},
		{
			name:      "Error: a malformed principal",
			principal: model.Principal{Provider: "entra", TenantID: ident(0xa00), SubjectID: "reader"},
			wantErr:   true, wantKind: invalid,
		},
	}
	for _, test := range tests {
		table := &model.Table{ID: tableID(orders)}
		if test.permission != pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED {
			table.ACL = grants(alice, test.permission)
		}
		if test.recreated {
			table.ID = tableID(lines)
		}
		cur := snapshot(current, map[string]*model.Table{"orders": table}, nil)
		sources := immutable.NewSlice([]model.TableID{tableID(orders)})
		policy, err := authorize.New(t.Context(), authorize.NewArgs{
			Catalog:        &currentCatalog{view: catalog.View{Snapshot: cur}},
			Administrators: immutable.NewSlice([]model.Principal{administrator}),
		})
		if err != nil {
			t.Fatalf("TestReadUsesCurrentStableIdentity(%s): constructing policy: %v", test.name, err)
		}
		err = policy.Read(t.Context(), authorize.ReadArgs{Principal: test.principal, Tables: sources})
		check(t, "TestReadUsesCurrentStableIdentity", test.name, err, test.wantErr, test.wantKind)

		w := newWorld(t)
		err = w.access(t).CheckRead(t.Context(), catalog.ReadCheck{Principal: test.principal, Sources: sources, Current: cur})
		check(t, "TestReadUsesCurrentStableIdentity", "CheckRead "+test.name, err, test.wantErr, test.wantKind)
	}
}

// TestReadSourceSet checks the full requested ID set, independently of names, repeats and catalog iteration order.
func TestReadSourceSet(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a := w.access(t)
	old, other, absent := tableID(orders), tableID(lines), model.TableID{15: 99}
	cur := snapshot(current, map[string]*model.Table{
		"renamed": {ID: old, ACL: grants(alice, read)}, "other": {ID: other, ACL: grants(alice, write)},
	}, nil)
	for _, test := range []struct {
		name     string
		ids      []model.TableID
		canceled bool
		wantErr  bool
	}{
		{"Success: repeated readable ID under new name", []model.TableID{old, old}, false, false},
		{"Success: no sources", nil, false, false},
		{"Error: later source has only write", []model.TableID{old, other}, false, true},
		{"Error: repeated readable source cannot mask a later refusal", []model.TableID{old, old, other}, false, true},
		{"Error: absent source among readable duplicates", []model.TableID{old, absent, old}, false, true},
		{"Error: canceled before checking empty set", nil, true, true},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		if test.canceled {
			cancel()
		}
		err := a.CheckRead(ctx, catalog.ReadCheck{Principal: alice, Sources: immutable.NewSlice(test.ids), Current: cur})
		cancel()
		if (err != nil) != test.wantErr || test.canceled && !errors.Is(err, context.Canceled) ||
			test.wantErr && !test.canceled && errors.Details(err).GetKind() != denied {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestReadRepeatedSourceRevocation uses one policy across a grant change. Success for duplicated input in the
// first view must not satisfy any occurrence in the second view.
func TestReadRepeatedSourceRevocation(t *testing.T) {
	t.Parallel()
	c := &currentCatalog{}
	p, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: c})
	if err != nil {
		t.Fatal(err)
	}
	id := tableID(orders)
	args := authorize.ReadArgs{Principal: alice, Tables: immutable.NewSlice([]model.TableID{id, id})}
	for i, perm := range []pb.TablePermission{read, write} {
		c.view.Snapshot = snapshot(current+i, map[string]*model.Table{"orders": {ID: id, ACL: grants(alice, perm)}}, nil)
		err := p.Read(t.Context(), args)
		if (err != nil) != (i == 1) || err != nil && errors.Details(err).GetKind() != denied || c.calls != i+1 {
			t.Fatalf("view %d: catalog reads %d, error %v", i, c.calls, err)
		}
	}
}

// BenchmarkReadRepeatedSource measures one policy check on 64 references to one table with a 256-grant ACL.
// The fake catalog returns its immutable view on every call; the benchmark includes no Blob I/O.
func BenchmarkReadRepeatedSource(b *testing.B) {
	acl := grants(alice, read)
	for i := range 255 {
		acl = append(acl, grants(principal(1000+i), read)...)
	}
	snap := snapshot(current, map[string]*model.Table{"orders": {ID: tableID(orders), ACL: acl}}, nil)
	p, err := authorize.New(b.Context(), authorize.NewArgs{Catalog: &currentCatalog{view: catalog.View{Snapshot: snap}}})
	if err != nil {
		b.Fatal(err)
	}
	sources := make([]model.TableID, 64)
	for i := range sources {
		sources[i] = tableID(orders)
	}
	args := authorize.ReadArgs{Principal: alice, Tables: immutable.NewSlice(sources)}
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Read(b.Context(), args); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkReadSingleSource measures checking one UUID against a one-table fixture, including its current view lookup.
func BenchmarkReadSingleSource(b *testing.B) {
	snap := snapshot(current, map[string]*model.Table{"orders": {ID: tableID(orders), ACL: grants(alice, read)}}, nil)
	p, err := authorize.New(b.Context(), authorize.NewArgs{Catalog: &currentCatalog{view: catalog.View{Snapshot: snap}}})
	if err != nil {
		b.Fatal(err)
	}
	args := authorize.ReadArgs{Principal: alice, Tables: immutable.NewSlice([]model.TableID{tableID(orders)})}
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Read(b.Context(), args); err != nil {
			b.Fatal(err)
		}
	}
}

func identity() *admin.ControlIdentity {
	return &admin.ControlIdentity{IdempotencyKey: "control-1", Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000}}
}

// TestExecuteCancellation refuses canceled successes for maintenance, membership and grant changes. Independent
// denials and missing grant targets retain their caller-visible error kinds.
func TestExecuteCancellation(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, current := w.access(t), w.current()
	tests := []struct {
		name     string
		command  model.FrozenCommand
		canceled bool
		wantErr  bool
		wantKind pb.ErrorKind
	}{
		{"Success: current target and live administrator", compact(t, administrator, orders), false, false, 0},
		{"Error: canceled administrator cannot use current target", compact(t, administrator, orders), true, true, 0},
		{"Error: cancellation does not replace administrator refusal", compact(t, alice, orders), true, true, denied},
		{"Error: canceled administrator cannot drain a member", drain(t, administrator), true, true, 0},
		{"Error: canceled administrator cannot replace grants", replaceGrants(t, administrator, tableACL("orders")), true, true, 0},
		{"Error: missing grant target remains missing", replaceGrants(t, administrator, tableACL("missing")), true, true, notFound},
	}
	for _, test := range tests {
		check := catalog.ExecuteCheck{Principal: test.command.Principal(), Current: current, Command: test.command}
		ctx, cancel := context.WithCancel(t.Context())
		if test.canceled {
			cancel()
		}
		err := a.CheckExecute(ctx, check)
		cancel()
		if (err != nil) != test.wantErr || test.canceled && test.wantKind == 0 && !errors.Is(err, context.Canceled) ||
			test.wantKind != 0 && errors.Details(err).GetKind() != test.wantKind {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

func replaceGrants(t *testing.T, p model.Principal, set *admin.GrantSet) model.FrozenCommand {
	t.Helper()
	c, err := model.FreezeReplaceGrants(t.Context(), p, &admin.ReplaceGrantsRequest{Identity: identity(), Grants: set})
	if err != nil {
		t.Fatalf("freezing a grant replacement: %v", err)
	}
	return c
}

func tableACL(name string) *admin.GrantSet {
	return &admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{
		Table: ref(name), Grants: []*pb.Grant{wireGrant(bob, read)},
	}}}
}

func namespaceCreate(namespace string) *admin.GrantSet {
	return &admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{
		Namespace: namespace, Principals: []*pb.Principal{wireGrant(bob, read).GetPrincipal()},
	}}}
}

func drain(t *testing.T, p model.Principal) model.FrozenCommand {
	t.Helper()
	c, err := model.FreezeDrainMember(t.Context(), p, &admin.DrainMemberRequest{Identity: identity(), NodeId: "node-1"})
	if err != nil {
		t.Fatalf("freezing a drain: %v", err)
	}
	return c
}

// internal freezes a fixture control command under the supplied principal.
func internal(t testing.TB, p model.Principal, set func(*model.Command) error) model.FrozenCommand {
	t.Helper()
	var c model.Command
	if err := set(&c); err != nil {
		t.Fatalf("constructing an internal command: %v", err)
	}
	f, err := model.FreezeInternal(t.Context(), model.InternalArgs{
		Principal: p, Key: "internal-1", Deadline: time.Unix(1_900_000_000, 0), Command: c,
	})
	if err != nil {
		t.Fatalf("freezing an internal command: %v", err)
	}
	return f
}

func compact(t *testing.T, p model.Principal, table int) model.FrozenCommand {
	return internal(t, p, func(c *model.Command) error {
		v, err := model.NewCompact(t.Context(), tableID(table))
		c.SetCompact(v)
		return err
	})
}

func expire(t *testing.T, p model.Principal, table int) model.FrozenCommand {
	return internal(t, p, func(c *model.Command) error {
		v, err := model.NewExpire(t.Context(), tableID(table), []int64{1})
		c.SetExpire(v)
		return err
	})
}

// reassign freezes the named fixture table IDs as an owner reassignment.
func reassign(t testing.TB, p model.Principal, tables ...int) model.FrozenCommand {
	return internal(t, p, func(c *model.Command) error {
		v, err := model.NewReassignOwners(t.Context(), ids(tables).Copy())
		c.SetReassignOwners(v)
		return err
	})
}

// TestMaintenanceTargetReplacement reuses the same frozen command after replacing a target under its old name.
// The prior successful check cannot supply the missing UUID in the new catalog view.
func TestMaintenanceTargetReplacement(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		targets []int
	}{
		{"Error: sole target replaced", []int{orders}},
		{"Error: one of two targets replaced", []int{customers, orders}},
	} {
		w := newWorld(t)
		a := w.access(t)
		check := catalog.ExecuteCheck{Principal: administrator, Current: w.current(), Command: reassign(t, administrator, test.targets...)}
		if err := a.CheckExecute(t.Context(), check); err != nil {
			t.Fatal(test.name, err)
		}
		w.tables["orders"].ID = tableID(unknown)
		check.Current = w.current()
		if err := a.CheckExecute(t.Context(), check); errors.Details(err).GetKind() != notFound {
			t.Fatalf("%s: missing stable target must return NotFound: %v", test.name, err)
		}
	}
}

// BenchmarkMaintenanceTargets checks an administrator's frozen reassignment against an already loaded catalog view.
func BenchmarkMaintenanceTargets(b *testing.B) {
	a, err := authorize.NewAccess(b.Context(), authorize.AccessArgs{
		Authenticator: &authenticator{}, Administrators: immutable.NewSlice([]model.Principal{administrator}),
	})
	if err != nil {
		b.Fatal(err)
	}
	for _, count := range []int{1, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			numbers := make([]int, count)
			tables := make(map[string]*model.Table, count)
			for i := range numbers {
				numbers[i] = i + 1
				tables[fmt.Sprint(i)] = &model.Table{ID: tableID(i + 1)}
			}
			check := catalog.ExecuteCheck{Principal: administrator, Command: reassign(b, administrator, numbers...), Current: snapshot(current, tables, nil)}
			b.ReportAllocs()
			for b.Loop() {
				if err := a.CheckExecute(b.Context(), check); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func recoverGeneration(t *testing.T, p model.Principal) model.FrozenCommand {
	return internal(t, p, func(c *model.Command) error {
		v, err := model.NewRecoverGeneration(t.Context(), model.ObjectRef{Location: "az://account/container/recovery.pb"})
		c.SetRecoverGeneration(v)
		return err
	})
}

func TestCheckExecute(t *testing.T) {
	t.Parallel()
	request := func(t *testing.T, w *world) model.FrozenCommand {
		c, err := model.FreezeExecute(t.Context(), w.frozen(t))
		if err != nil {
			t.Fatalf("freezing an execution: %v", err)
		}
		return c
	}
	tests := []struct {
		name string
		// principal is the checked principal; the zero value checks the command's own.
		principal model.Principal
		command   func(*testing.T, *world) model.FrozenCommand
		edit      func(*testing.T, *world)
		wantErr   bool
		wantKind  pb.ErrorKind
	}{
		{name: "Success: a request with current grants", command: request},
		{
			name: "Error: a request without current grants", command: request,
			edit:    func(t *testing.T, w *world) { w.creates = nil },
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: the checked principal is not the command's", principal: administrator, command: request,
			wantErr: true, wantKind: invalid,
		},
		{
			name:    "Error: a zero command",
			command: func(*testing.T, *world) model.FrozenCommand { return model.FrozenCommand{} },
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Success: an administrator replaces a table ACL",
			command: func(t *testing.T, w *world) model.FrozenCommand {
				return replaceGrants(t, administrator, tableACL("secret"))
			},
		},
		{
			name: "Success: an administrator replaces CREATE on a namespace without tables",
			command: func(t *testing.T, w *world) model.FrozenCommand {
				return replaceGrants(t, administrator, namespaceCreate("empty"))
			},
		},
		{
			name: "Error: grant replacement by a non-administrator",
			command: func(t *testing.T, w *world) model.FrozenCommand {
				return replaceGrants(t, alice, tableACL("orders"))
			},
			wantErr: true, wantKind: denied,
		},
		{
			name: "Error: grant replacement for an unknown table",
			command: func(t *testing.T, w *world) model.FrozenCommand {
				return replaceGrants(t, administrator, tableACL("missing"))
			},
			wantErr: true, wantKind: notFound,
		},
		{
			name:    "Success: an administrator drains a member",
			command: func(t *testing.T, w *world) model.FrozenCommand { return drain(t, administrator) },
		},
		{
			name:    "Error: membership change by a non-administrator",
			command: func(t *testing.T, w *world) model.FrozenCommand { return drain(t, alice) },
			wantErr: true, wantKind: denied,
		},
		{
			name:    "Success: an administrator compacts a current table",
			command: func(t *testing.T, w *world) model.FrozenCommand { return compact(t, administrator, orders) },
		},
		{
			name:    "Error: compaction by a table writer",
			command: func(t *testing.T, w *world) model.FrozenCommand { return compact(t, alice, orders) },
			wantErr: true, wantKind: denied,
		},
		{
			name:    "Error: compaction of an unknown table",
			command: func(t *testing.T, w *world) model.FrozenCommand { return compact(t, administrator, unknown) },
			wantErr: true, wantKind: notFound,
		},
		{
			name:    "Success: an administrator expires a current table's snapshots",
			command: func(t *testing.T, w *world) model.FrozenCommand { return expire(t, administrator, orders) },
		},
		{
			name:    "Error: expiration by a table writer",
			command: func(t *testing.T, w *world) model.FrozenCommand { return expire(t, alice, orders) },
			wantErr: true, wantKind: denied,
		},
		{
			name: "Success: an administrator reassigns current tables",
			command: func(t *testing.T, w *world) model.FrozenCommand {
				return reassign(t, administrator, orders, customers)
			},
		},
		{
			name: "Error: reassignment of an unknown table",
			command: func(t *testing.T, w *world) model.FrozenCommand {
				return reassign(t, administrator, orders, unknown)
			},
			wantErr: true, wantKind: notFound,
		},
		{
			name:    "Error: reassignment by a non-administrator",
			command: func(t *testing.T, w *world) model.FrozenCommand { return reassign(t, alice, orders) },
			wantErr: true, wantKind: denied,
		},
		{
			name:    "Error: cluster administration does not authorize generation recovery",
			command: func(t *testing.T, w *world) model.FrozenCommand { return recoverGeneration(t, administrator) },
			wantErr: true, wantKind: unsupported,
		},
	}
	for _, test := range tests {
		w := newWorld(t)
		if test.edit != nil {
			test.edit(t, w)
		}
		command := test.command(t, w)
		p := test.principal
		if p == (model.Principal{}) {
			p = command.Principal()
		}
		err := w.access(t).CheckExecute(t.Context(), catalog.ExecuteCheck{
			Principal: p, Command: command, Plan: w.plan(), Current: w.current(),
		})
		check(t, "TestCheckExecute", test.name, err, test.wantErr, test.wantKind)
	}
}

// TestCheckAdminister requires a valid target and caller and refuses a canceled success.
func TestCheckAdminister(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		principal model.Principal
		target    model.Principal
		wantErr   bool
		wantKind  pb.ErrorKind
	}{
		{name: "Success: an administrator looks up another principal", principal: administrator, target: alice},
		{name: "Error: a principal looks up another principal", principal: alice, target: bob, wantErr: true, wantKind: denied},
		{
			name: "Error: a malformed target", principal: administrator, target: model.Principal{Provider: "entra"},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a malformed principal", principal: model.Principal{Provider: "entra"}, target: alice,
			wantErr: true, wantKind: invalid,
		},
	}
	for _, test := range tests {
		w := newWorld(t)
		a := w.access(t)
		request := catalog.AdministerCheck{
			Principal: test.principal, Target: test.target, Current: w.current(),
		}
		err := a.CheckAdminister(t.Context(), request)
		check(t, "TestCheckAdminister", test.name, err, test.wantErr, test.wantKind)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err = a.CheckAdminister(ctx, request)
		if test.wantErr {
			check(t, "TestCheckAdminister", test.name, err, true, test.wantKind)
		} else if !errors.Is(err, context.Canceled) {
			t.Errorf("%s: canceled outcome lookup authorization: %v", test.name, err)
		}
	}
}

func TestNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		catalog catalog.Metadata
		admins  []model.Principal
		wantErr bool
	}{
		{name: "Success: no administrators", catalog: &currentCatalog{}},
		{name: "Success: distinct administrators", catalog: &currentCatalog{}, admins: []model.Principal{administrator, alice}},
		{name: "Error: no catalog", wantErr: true},
		{name: "Error: typed nil catalog", catalog: (*currentCatalog)(nil), wantErr: true},
		{
			name: "Error: a malformed administrator", catalog: &currentCatalog{},
			admins: []model.Principal{{Provider: "entra", TenantID: ident(0xa00), SubjectID: "ADMIN"}}, wantErr: true,
		},
		{
			name: "Error: a repeated administrator", catalog: &currentCatalog{},
			admins: []model.Principal{administrator, administrator}, wantErr: true,
		},
	}
	for _, test := range tests {
		policy, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: test.catalog, Administrators: immutable.NewSlice(test.admins)})
		// New documents a permanent InvalidArgument error. No caller branches on it: the assertion protects New's
		// documented contract.
		check(t, "TestNew", test.name, err, test.wantErr, invalid)
		if err != nil && policy != nil {
			t.Errorf("TestNew(%s): returned a policy with an error", test.name)
		}
		if err != nil || test.wantErr {
			continue
		}
		for _, admin := range test.admins {
			if err := policy.Administrator(t.Context(), admin); err != nil {
				t.Errorf("TestNew(%s): configured administrator %v was denied: %v", test.name, admin, err)
			}
		}
		check(t, "TestNew", test.name+": outsider", policy.Administrator(t.Context(), bob), true, denied)
	}
}

func TestNewAccess(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		authenticator auth.Authenticator
		admins        []model.Principal
		wantErr       bool
	}{
		{name: "Success: no administrators", authenticator: &authenticator{}},
		{name: "Success: an authenticator and administrators", authenticator: &authenticator{}, admins: []model.Principal{administrator, alice}},
		{name: "Error: no authenticator", wantErr: true},
		{name: "Error: typed nil authenticator", authenticator: (*authenticator)(nil), wantErr: true},
		{
			name: "Error: a repeated administrator", authenticator: &authenticator{},
			admins: []model.Principal{administrator, administrator}, wantErr: true,
		},
	}
	for _, test := range tests {
		access, err := authorize.NewAccess(t.Context(), authorize.AccessArgs{
			Authenticator: test.authenticator, Administrators: immutable.NewSlice(test.admins),
		})
		// NewAccess documents a permanent InvalidArgument error. No caller branches on it: the assertion protects
		// NewAccess's documented contract.
		check(t, "TestNewAccess", test.name, err, test.wantErr, invalid)
		if err != nil && access != nil {
			t.Errorf("TestNewAccess(%s): returned an access checker with an error", test.name)
		}
		if err != nil || test.wantErr {
			continue
		}
		administer := func(p model.Principal) error {
			return access.CheckAdminister(t.Context(), catalog.AdministerCheck{Principal: p, Target: bob})
		}
		for _, admin := range test.admins {
			if err := administer(admin); err != nil {
				t.Errorf("TestNewAccess(%s): configured administrator %v was denied: %v", test.name, admin, err)
			}
		}
		check(t, "TestNewAccess", test.name+": outsider", administer(bob), true, denied)
	}
}

// TestNewCanceledAdministrators checks that neither constructor delivers an evaluator under an ended context.
func TestNewCanceledAdministrators(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		name   string
		admins []model.Principal
	}{
		{"Error: canceled empty allowlist", nil},
		{"Error: canceled populated allowlist", []model.Principal{administrator, alice}},
	} {
		admins := immutable.NewSlice(test.admins)
		p, err := authorize.New(ctx, authorize.NewArgs{Catalog: &currentCatalog{}, Administrators: admins})
		if p != nil || !errors.Is(err, context.Canceled) {
			t.Errorf("%s: policy delivered=%t, err=%v", test.name, p != nil, err)
		}
		a, err := authorize.NewAccess(ctx, authorize.AccessArgs{Authenticator: &authenticator{}, Administrators: admins})
		if a != nil || !errors.Is(err, context.Canceled) {
			t.Errorf("%s: checker delivered=%t, err=%v", test.name, a != nil, err)
		}
	}
}

// TestNewOwnsAdministrators changes the caller's backing array after both constructors return; neither allowlist changes.
func TestNewOwnsAdministrators(t *testing.T) {
	t.Parallel()
	admins := []model.Principal{administrator}
	policy, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: &currentCatalog{}, Administrators: immutable.NewSlice(admins)})
	if err != nil {
		t.Fatalf("TestNewOwnsAdministrators: %v", err)
	}
	access, err := authorize.NewAccess(t.Context(), authorize.AccessArgs{Authenticator: &authenticator{}, Administrators: immutable.NewSlice(admins)})
	if err != nil {
		t.Fatal(err)
	}
	admins[0] = alice
	if err := policy.Administrator(t.Context(), administrator); err != nil {
		t.Errorf("TestNewOwnsAdministrators: the configured administrator lost authority: %v", err)
	}
	check(t, "TestNewOwnsAdministrators", "replaced entry", policy.Administrator(t.Context(), alice), true, denied)
	for _, p := range []model.Principal{administrator, alice} {
		err := access.CheckAdminister(t.Context(), catalog.AdministerCheck{Principal: p, Target: bob})
		check(t, "TestNewOwnsAdministrators", "access checker", err, p != administrator, denied)
	}
}

// TestAuthenticate checks that Access forwards the authenticator's principal and error unchanged: the transport's
// ToStatus sends the forwarded error's kind and permanence, and only a nonpermanent error tells the caller to retry.
func TestAuthenticate(t *testing.T) {
	t.Parallel()
	refusal := &supplied{errors.ErrUnauthenticated(t.Context(), errors.New("refused"))}
	outage := &supplied{errors.E(t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("key set unavailable"))}
	tests := []struct {
		name          string
		script        authenticator
		want          model.Principal
		wantErr       bool
		wantKind      pb.ErrorKind
		wantPermanent bool
	}{
		{name: "Success: the authenticator's principal", script: authenticator{principal: alice}, want: alice},
		{
			name: "Error: the authenticator's refusal", script: authenticator{err: refusal},
			wantErr: true, wantKind: unauthenticated, wantPermanent: true,
		},
		{
			name: "Error: the authenticator's retryable failure", script: authenticator{err: outage},
			wantErr: true, wantKind: unavailable,
		},
	}
	for _, test := range tests {
		script := test.script
		access, err := authorize.NewAccess(t.Context(), authorize.AccessArgs{Authenticator: &script})
		if err != nil {
			t.Fatalf("TestAuthenticate(%s): %v", test.name, err)
		}
		credential := auth.Credential{Scheme: "Bearer", Token: "token"}
		got, err := access.Authenticate(t.Context(), credential)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestAuthenticate(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if k, permanent := kind(err); k != test.wantKind || permanent != test.wantPermanent {
				t.Errorf("TestAuthenticate(%s): got kind %v permanent %t, want %v permanent %t", test.name, k, permanent, test.wantKind, test.wantPermanent)
			}
			if err != test.script.err {
				t.Errorf("TestAuthenticate(%s): got err == %v, want the authenticator's own error value", test.name, err)
			}
		case got != test.want:
			t.Errorf("TestAuthenticate(%s): got %v, want %v", test.name, got, test.want)
		}
		if script.calls != 1 || script.credential != credential {
			t.Errorf("TestAuthenticate(%s): the authenticator was called %d times, last with another credential == %t", test.name, script.calls, script.credential != credential)
		}
	}
}

// supplied is an error value with pointer identity, so a test can tell the error an authenticator returned from a
// rewrap that classifies the same way.
type supplied struct{ error }

func (s *supplied) Unwrap() error { return s.error }

// TestAdministrator checks allowlist membership and cancellation without masking invalid or unauthorized callers.
func TestAdministrator(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		principal model.Principal
		wantErr   bool
		wantKind  pb.ErrorKind
	}{
		{name: "Success: a configured administrator", principal: administrator},
		{name: "Error: a principal with every table grant", principal: alice, wantErr: true, wantKind: denied},
		{
			name:      "Error: same subject in another tenant",
			principal: model.Principal{Provider: "entra", TenantID: ident(0xa01), SubjectID: administrator.SubjectID},
			wantErr:   true, wantKind: denied,
		},
		{name: "Error: a malformed principal", principal: model.Principal{Provider: "entra"}, wantErr: true, wantKind: invalid},
	}
	for _, test := range tests {
		w := newWorld(t)
		w.tables["secret"].ACL = grants(alice, readWrite)
		p := w.policy(t)
		err := p.Administrator(t.Context(), test.principal)
		check(t, "TestAdministrator", test.name, err, test.wantErr, test.wantKind)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err = p.Administrator(ctx, test.principal)
		if test.wantErr {
			check(t, "TestAdministrator", test.name, err, true, test.wantKind)
		} else if !errors.Is(err, context.Canceled) {
			t.Errorf("%s: canceled administrator check: %v", test.name, err)
		}
	}
}

// reportCut cancels a real child on its second cancellation observation after the next catalog read: the first
// accepts the fresh view, and the second is the completed report's handoff. Policy fixture calls are synchronous.
type reportCut struct {
	context.Context
	cancel    context.CancelFunc
	catalog   *currentCatalog
	prior     int
	remaining int
}

// Err leaves checks before the read unchanged and ends the child once its post-read budget is exhausted.
func (c *reportCut) Err() error {
	if c.catalog.calls > c.prior && c.remaining > 0 {
		c.remaining--
		if c.remaining == 0 {
			c.cancel()
		}
	}
	return c.Context.Err()
}

// cutReport cancels the next successful report at handoff without changing the principal or the stored view.
func cutReport(t *testing.T, ctx context.Context, c *currentCatalog) *reportCut {
	t.Helper()
	child, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	return &reportCut{Context: child, cancel: cancel, catalog: c, prior: c.calls, remaining: 2}
}

// TestResolveOwnerHandoff checks that cancellation after the current view was accepted withholds its routing hint.
func TestResolveOwnerHandoff(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	owner := model.Owner{Node: "node-a", Epoch: 7}
	w.tables["orders"].Owner = owner
	c := &currentCatalog{view: catalog.View{Snapshot: w.current()}}
	p, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: c})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		wantErr bool
	}{
		{"Success: current grant returns the published owner", false},
		{"Error: canceled handoff returns no owner", true},
	} {
		ctx := auth.WithPrincipal(t.Context(), alice)
		if test.wantErr {
			ctx = cutReport(t, ctx, c)
		}
		before := c.calls
		got, err := p.ResolveOwner(ctx, model.NewTableName("sales", "orders"))
		if c.calls != before+1 || test.wantErr && (!errors.Is(err, context.Canceled) || got != (model.Owner{})) ||
			!test.wantErr && (err != nil || got != owner) {
			t.Errorf("%s: got %+v, %v after %d reads", test.name, got, err, c.calls-before)
		}
	}
}

// TestInspect checks reported permissions, cancellation at delivery and admission refusals without a current view.
func TestInspect(t *testing.T) {
	t.Parallel()
	wire := func(p model.Principal) *pb.Principal { return wireGrant(p, read).GetPrincipal() }
	tests := []struct {
		name      string
		principal model.Principal
		bound     bool
		req       *pb.InspectAccessRequest
		edit      func(*world)
		want      *pb.InspectAccessResponse
		wantErr   bool
		wantKind  pb.ErrorKind
	}{
		{
			name: "Success: the caller's own table grants and capabilities", principal: alice, bound: true,
			req:  &pb.InspectAccessRequest{Table: ref("orders")},
			want: &pb.InspectAccessResponse{Principal: wire(alice), Permission: readWrite, Create: true, Restore: true},
		},
		{
			name: "Success: REFERENCES without data access", principal: bob, bound: true,
			req:  &pb.InspectAccessRequest{Table: ref("customers")},
			edit: func(w *world) { w.tables["customers"].ReferenceGrants = []model.Principal{bob} },
			want: &pb.InspectAccessResponse{Principal: wire(bob), References: true},
		},
		{
			name: "Success: namespace CREATE", principal: alice, bound: true,
			req:  &pb.InspectAccessRequest{Namespace: "sales"},
			want: &pb.InspectAccessResponse{Principal: wire(alice), Create: true},
		},
		{
			name: "Success: an administrator's stored grants are reported as stored", principal: administrator, bound: true,
			req:  &pb.InspectAccessRequest{Table: ref("secret")},
			want: &pb.InspectAccessResponse{Principal: wire(administrator), Administrator: true},
		},
		{
			name: "Error: both selectors", principal: alice, bound: true,
			req:     &pb.InspectAccessRequest{Table: ref("orders"), Namespace: "sales"},
			wantErr: true, wantKind: invalid,
		},
		{name: "Error: no selector", principal: alice, bound: true, req: &pb.InspectAccessRequest{}, wantErr: true, wantKind: invalid},
		{
			name: "Error: a malformed namespace", principal: alice, bound: true,
			req: &pb.InspectAccessRequest{Namespace: "a/b"}, wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: a malformed table", principal: alice, bound: true,
			req:     &pb.InspectAccessRequest{Table: &pb.TableIdentifier{Namespace: "sales"}},
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an unknown table", principal: alice, bound: true,
			req: &pb.InspectAccessRequest{Table: ref("missing")}, wantErr: true, wantKind: notFound,
		},
		{
			name: "Error: no authenticated principal", req: &pb.InspectAccessRequest{Table: ref("orders")},
			wantErr: true, wantKind: unauthenticated,
		},
	}
	for _, test := range tests {
		w := newWorld(t)
		if test.edit != nil {
			test.edit(w)
		}
		ctx := t.Context()
		if test.bound {
			ctx = auth.WithPrincipal(ctx, test.principal)
		}
		c := &currentCatalog{view: catalog.View{Snapshot: w.current()}}
		policy, err := authorize.New(ctx, authorize.NewArgs{Catalog: c, Administrators: immutable.NewSlice([]model.Principal{administrator})})
		if err != nil {
			t.Fatal(err)
		}
		got, err := policy.Inspect(ctx, test.req)
		check(t, "TestInspect", test.name, err, test.wantErr, test.wantKind)
		wantReads := 1
		if test.wantKind == invalid || test.wantKind == unauthenticated {
			wantReads = 0
		}
		if c.calls != wantReads || err != nil && got != nil {
			t.Errorf("%s: catalog reads %d, want %d; response present: %t", test.name, c.calls, wantReads, got != nil)
		}
		if err == nil && !proto.Equal(got, test.want) {
			t.Errorf("TestInspect(%s): got %v, want %v", test.name, got, test.want)
		}
		if !test.wantErr {
			cut := cutReport(t, ctx, c)
			if report, err := policy.Inspect(cut, test.req); report != nil || !errors.Is(err, context.Canceled) || c.calls != cut.prior+1 {
				t.Errorf("%s: canceled inspection returned %v, %v after %d reads", test.name, report, err, c.calls-cut.prior)
			}
		}
	}
}

// TestGrants checks caller and target admission, ownership of the returned grant set and cancellation at delivery.
func TestGrants(t *testing.T) {
	t.Parallel()
	wire := func(p model.Principal) *pb.Principal { return wireGrant(p, read).GetPrincipal() }
	tableTarget := func(name string) *admin.GrantTarget {
		return &admin.GrantTarget{Target: &admin.GrantTarget_TableAcl{TableAcl: ref(name)}}
	}
	tests := []struct {
		name      string
		principal model.Principal
		bound     bool
		target    *admin.GrantTarget
		want      *admin.GrantSet
		wantErr   bool
		wantKind  pb.ErrorKind
	}{
		{
			name: "Success: a table ACL in principal order", principal: administrator, bound: true, target: tableTarget("orders"),
			want: &admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{
				Table: ref("orders"), Grants: []*pb.Grant{wireGrant(alice, readWrite), wireGrant(bob, read)},
			}}},
		},
		{
			name: "Success: namespace CREATE grants", principal: administrator, bound: true,
			target: &admin.GrantTarget{Target: &admin.GrantTarget_NamespaceCreate{NamespaceCreate: "sales"}},
			want: &admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{
				Namespace: "sales", Principals: []*pb.Principal{wire(alice)},
			}}},
		},
		{
			name: "Success: a namespace without grants", principal: administrator, bound: true,
			target: &admin.GrantTarget{Target: &admin.GrantTarget_NamespaceCreate{NamespaceCreate: "empty"}},
			want: &admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{
				Namespace: "empty",
			}}},
		},
		{
			name: "Success: table RESTORE grants", principal: administrator, bound: true,
			target: &admin.GrantTarget{Target: &admin.GrantTarget_TableRestore{TableRestore: ref("orders")}},
			want: &admin.GrantSet{Grants: &admin.GrantSet_TableRestore{TableRestore: &admin.TableGrants{
				Table: ref("orders"), Principals: []*pb.Principal{wire(alice)},
			}}},
		},
		{
			name: "Success: table REFERENCES grants", principal: administrator, bound: true,
			target: &admin.GrantTarget{Target: &admin.GrantTarget_TableReferences{TableReferences: ref("customers")}},
			want: &admin.GrantSet{Grants: &admin.GrantSet_TableReferences{TableReferences: &admin.TableGrants{
				Table: ref("customers"), Principals: []*pb.Principal{wire(alice)},
			}}},
		},
		{
			name: "Error: a non-administrator reads grants", principal: alice, bound: true, target: tableTarget("orders"),
			wantErr: true, wantKind: denied,
		},
		{name: "Error: no authenticated principal", target: tableTarget("orders"), wantErr: true, wantKind: unauthenticated},
		{name: "Error: no target", principal: administrator, bound: true, wantErr: true, wantKind: invalid},
		{name: "Error: unset references target", principal: administrator, bound: true,
			target: &admin.GrantTarget{Target: (*admin.GrantTarget_TableReferences)(nil)}, wantErr: true, wantKind: invalid},
		{name: "Error: malformed namespace", principal: administrator, bound: true,
			target: &admin.GrantTarget{Target: &admin.GrantTarget_NamespaceCreate{NamespaceCreate: "a/b"}}, wantErr: true, wantKind: invalid},
		{name: "Error: malformed target does not bypass administrator check", principal: alice, bound: true,
			target: tableTarget("a/b"), wantErr: true, wantKind: denied},
		{
			name: "Error: a malformed table target", principal: administrator, bound: true,
			target:  tableTarget("a/b"),
			wantErr: true, wantKind: invalid,
		},
		{
			name: "Error: an unknown table", principal: administrator, bound: true, target: tableTarget("missing"),
			wantErr: true, wantKind: notFound,
		},
	}
	for _, test := range tests {
		w := newWorld(t)
		w.tables["orders"].ACL = []model.Grant{{Principal: bob, Permission: read}, {Principal: alice, Permission: readWrite}}
		ctx := t.Context()
		if test.bound {
			ctx = auth.WithPrincipal(ctx, test.principal)
		}
		c := &currentCatalog{view: catalog.View{Snapshot: w.current()}}
		policy, err := authorize.New(ctx, authorize.NewArgs{Catalog: c, Administrators: immutable.NewSlice([]model.Principal{administrator})})
		if err != nil {
			t.Fatal(err)
		}
		got, err := policy.Grants(ctx, test.target)
		check(t, "TestGrants", test.name, err, test.wantErr, test.wantKind)
		wantReads := 1
		if test.wantErr && test.wantKind != notFound {
			wantReads = 0
		}
		if c.calls != wantReads || err != nil && got != nil {
			t.Errorf("%s: catalog reads %d, want %d; grant set present: %t", test.name, c.calls, wantReads, got != nil)
		}
		if err != nil {
			continue
		}
		if !proto.Equal(got, test.want) {
			t.Errorf("TestGrants(%s): got %v, want %v", test.name, got, test.want)
			continue
		}
		got.Reset()
		if again, err := policy.Grants(ctx, test.target); err != nil || !proto.Equal(again, test.want) {
			t.Errorf("TestGrants(%s): changing a returned set changed a later read: %v, %v", test.name, again, err)
		}
		cut := cutReport(t, ctx, c)
		if set, err := policy.Grants(cut, test.target); set != nil || !errors.Is(err, context.Canceled) || c.calls != cut.prior+1 {
			t.Errorf("%s: canceled grant lookup returned %v, %v after %d reads", test.name, set, err, c.calls-cut.prior)
		}
	}
}
