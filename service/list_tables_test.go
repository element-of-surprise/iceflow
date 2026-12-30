package service

import (
	"fmt"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
)

// listingCatalog serves one replaceable current view and counts reads. No other catalog call is expected.
type listingCatalog struct {
	catalog.Metadata
	view      catalog.View
	err       error
	reads     int
	afterRead func()
}

// Current counts the read and returns the fixture's current view or failure.
func (c *listingCatalog) Current(context.Context) (catalog.View, error) {
	c.reads++
	if c.afterRead != nil {
		c.afterRead()
	}
	return c.view, c.err
}

// BenchmarkListTables measures a full visible page through the policy over a prebuilt in-memory catalog view.
func BenchmarkListTables(b *testing.B) {
	ctx := auth.WithPrincipal(b.Context(), caller)
	tables := make(map[model.TableName]model.ImTable)
	for i := 1; i <= 1001; i++ {
		key := model.NewTableName("ns", fmt.Sprintf("t%04d", i))
		table := model.Table{Name: key, ID: model.TableID{14: byte(i >> 8), 15: byte(i)}}
		tables[key] = table.Immutable()
	}
	db := &listingCatalog{view: catalog.View{Snapshot: (&model.CatalogSnapshot{Tables: tables}).Immutable()}}
	policy, err := authorize.New(ctx, authorize.NewArgs{Catalog: db, Administrators: immutable.NewSlice([]model.Principal{caller})})
	if err != nil {
		b.Fatal(err)
	}
	req := &pb.ListTablesRequest{Namespace: "ns", PageSize: 1000}
	b.ReportAllocs()
	for b.Loop() {
		page, err := policy.ListTables(ctx, req)
		if err != nil || len(page.GetTables()) != 1000 || page.GetNextPageToken() != "ns/t1000" {
			b.Fatal("unexpected listing", err)
		}
	}
}

// TestListTablesChangedHead checks that a continuation is an exclusive name boundary, not a pin on the issuing head
// or an authority over replacement UUIDs. Two tenants with the same subject can reuse the boundary, but each page
// and its continuation depend only on the requesting tenant's current grants, even after an empty page. A rename can
// move a previously seen UUID past the boundary or an unseen UUID behind it.
func TestListTablesChangedHead(t *testing.T) {
	t.Parallel()
	ctx := auth.WithPrincipal(t.Context(), caller)
	peer := caller
	peer.TenantID = "33333333-3333-4333-8333-333333333333"
	peerCtx := auth.WithPrincipal(t.Context(), peer)
	db := &listingCatalog{}
	policy, err := authorize.New(ctx, authorize.NewArgs{Catalog: db})
	if err != nil {
		t.Fatal(err)
	}
	app := &Application{policy: policy, life: lifecycle{open: true}}
	tables := map[model.TableName]model.ImTable{}
	put := func(name string, id byte, principal model.Principal, grant pb.TablePermission) {
		key := model.NewTableName("ns", name)
		table := model.Table{Name: key, ID: model.TableID{15: id}, ACL: []model.Grant{{Principal: principal, Permission: grant}}}
		tables[key] = table.Immutable()
	}
	head := func() { db.view.Snapshot = (&model.CatalogSnapshot{Tables: tables}).Immutable() }
	fetch := func(ctx context.Context, after string) *pb.ListTablesResponse {
		t.Helper()
		before := db.reads
		page, err := app.ListTables(ctx, &pb.ListTablesRequest{Namespace: "ns", PageToken: after, PageSize: 1})
		if err != nil || page == nil || db.reads != before+1 {
			t.Fatalf("list after %q: page %v, err %v, reads %d", after, page, err, db.reads-before)
		}
		return page
	}
	check := func(page *pb.ListTablesResponse, name string, id byte, next string) {
		t.Helper()
		want := &pb.ListTablesResponse{NextPageToken: next}
		if name != "" {
			want.Tables = []*pb.TableInfo{{Table: &pb.TableIdentifier{Namespace: "ns", Name: name}, Uuid: model.TableID{15: id}.String()}}
		}
		if !proto.Equal(page, want) {
			t.Fatalf("listing: got %v, want %v", page, want)
		}
	}
	const read, write = pb.TablePermission_TABLE_PERMISSION_READ, pb.TablePermission_TABLE_PERMISSION_WRITE
	put("m", 1, caller, read)
	put("z", 2, caller, read)
	put("y", 6, peer, read)
	head()
	first := fetch(ctx, "")
	check(first, "m", 1, "ns/m")
	check(fetch(peerCtx, first.NextPageToken), "y", 6, "")
	check(fetch(ctx, first.NextPageToken), "z", 2, "")

	delete(tables, model.NewTableName("ns", "m"))
	put("a", 3, caller, read)
	put("z", 4, caller, write)
	head()
	check(fetch(ctx, first.NextPageToken), "", 0, "")
	check(fetch(peerCtx, first.NextPageToken), "y", 6, "")

	put("z", 4, caller, read)
	put("t", 5, caller, read)
	put("y", 6, peer, write)
	head()
	check(fetch(peerCtx, first.NextPageToken), "", 0, "")
	second := fetch(ctx, first.NextPageToken)
	check(second, "t", 5, "ns/t")
	check(fetch(ctx, second.NextPageToken), "z", 4, "")
	check(fetch(ctx, ""), "a", 3, "ns/a")

	delete(tables, model.NewTableName("ns", "t"))
	delete(tables, model.NewTableName("ns", "z"))
	put("w", 5, caller, read)
	put("b", 4, caller, read)
	put("t", 7, peer, read)
	head()
	check(fetch(ctx, second.NextPageToken), "w", 5, "")
	check(fetch(peerCtx, second.NextPageToken), "", 0, "")
	check(fetch(peerCtx, first.NextPageToken), "t", 7, "")
	check(fetch(ctx, "ns/a"), "b", 4, "ns/b")
}

// TestListTables exercises application admission through real policy evaluation, including a revocation between pages.
func TestListTables(t *testing.T) {
	t.Parallel()
	admin := caller
	admin.SubjectID = caller.TenantID
	db := &listingCatalog{}
	policy, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: db, Administrators: immutable.NewSlice([]model.Principal{admin})})
	if err != nil {
		t.Fatal(err)
	}
	app := &Application{policy: policy, life: lifecycle{open: true}}
	const read = pb.TablePermission_TABLE_PERMISSION_READ
	const write = pb.TablePermission_TABLE_PERMISSION_WRITE
	tables := map[model.TableName]model.ImTable{}
	add := func(ns, name string, n byte, perm pb.TablePermission) {
		key := model.NewTableName(ns, name)
		table := model.Table{Name: key, ID: model.TableID{15: n}, ACL: []model.Grant{{Principal: caller, Permission: perm}}}
		tables[key] = table.Immutable()
	}
	add("ns", "z", 1, read)
	add("ns", "a", 2, read)
	add("ns", "m", 3, write)
	add("other", "x", 4, read)
	snap := model.CatalogSnapshot{Tables: tables}
	db.view.Snapshot = snap.Immutable()
	info := func(name string, id byte) *pb.TableInfo {
		return &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "ns", Name: name}, Uuid: model.TableID{15: id}.String()}
	}
	tests := []struct {
		name      string
		principal model.Principal
		req       *pb.ListTablesRequest
		want      *pb.ListTablesResponse
		wantErr   bool
		kind      pb.ErrorKind
		reads     int
	}{
		{name: "Success: first readable name with continuation", principal: caller, req: &pb.ListTablesRequest{Namespace: "ns", PageSize: 1},
			want: &pb.ListTablesResponse{Tables: []*pb.TableInfo{info("a", 2)}, NextPageToken: "ns/a"}, reads: 1},
		{name: "Success: last page excludes write-only and other namespaces", principal: caller,
			req:  &pb.ListTablesRequest{Namespace: "ns", PageToken: "ns/a", PageSize: 1},
			want: &pb.ListTablesResponse{Tables: []*pb.TableInfo{info("z", 1)}}, reads: 1},
		{name: "Success: administrator lists every table in the namespace", principal: admin, req: &pb.ListTablesRequest{Namespace: "ns"},
			want: &pb.ListTablesResponse{Tables: []*pb.TableInfo{info("a", 2), info("m", 3), info("z", 1)}}, reads: 1},
		{name: "Error: no authenticated caller", req: &pb.ListTablesRequest{Namespace: "ns"}, wantErr: true, kind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED},
		{name: "Error: missing namespace", principal: caller, wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: continuation for another namespace", principal: caller, req: &pb.ListTablesRequest{Namespace: "ns", PageToken: "other/x"},
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		before := db.reads
		ctx := auth.WithPrincipal(t.Context(), test.principal)
		got, err := app.ListTables(ctx, test.req)
		if (err != nil) != test.wantErr || db.reads-before != test.reads || !proto.Equal(got, test.want) {
			t.Errorf("%s: got %v, %v, %d catalog reads", test.name, got, err, db.reads-before)
		}
		if test.wantErr && errors.Details(err).GetKind() != test.kind {
			t.Errorf("%s: got %v, want %v", test.name, err, test.kind)
		}
	}

	ctx := auth.WithPrincipal(t.Context(), caller)
	first, err := app.ListTables(ctx, &pb.ListTablesRequest{Namespace: "ns", PageSize: 1})
	if err != nil || first.GetNextPageToken() == "" {
		t.Fatalf("first page: %v, %v", first, err)
	}
	add("ns", "z", 1, write)
	db.view.Snapshot = snap.Immutable()
	next := &pb.ListTablesRequest{Namespace: "ns", PageToken: first.NextPageToken}
	if got, err := app.ListTables(ctx, next); err != nil || !proto.Equal(got, &pb.ListTablesResponse{}) {
		t.Errorf("after revocation: got %v, %v, want empty page", got, err)
	}
	db.err = errReleased
	if got, err := app.ListTables(ctx, next); got != nil || err != errReleased {
		t.Errorf("catalog failure: got %v, %v, want nil and catalog error", got, err)
	}
	db.err = nil
	for i := 0; i < 80; i++ {
		add("ns", fmt.Sprintf("item%02d", i), byte(10+i), read)
	}
	db.view.Snapshot = snap.Immutable()
	next = &pb.ListTablesRequest{Namespace: "ns", PageToken: "ns/a", PageSize: 5}
	for start := 0; start < 80; start += 5 {
		got, err := app.ListTables(ctx, next)
		if err != nil || len(got.GetTables()) != 5 {
			t.Fatalf("page starting at %d: %v, %v", start, got, err)
		}
		for i, entry := range got.Tables {
			want := info(fmt.Sprintf("item%02d", start+i), byte(10+start+i))
			if !proto.Equal(entry, want) {
				t.Fatalf("page starting at %d: got %v, want %v", start, entry, want)
			}
		}
		token := ""
		if start+5 < 80 {
			token = fmt.Sprintf("ns/item%02d", start+4)
		}
		if got.NextPageToken != token {
			t.Fatalf("page starting at %d: token %q, want %q", start, got.NextPageToken, token)
		}
		next.PageToken = token
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	db.afterRead = cancel
	if got, err := app.ListTables(ctx, next); got != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("canceled catalog scan: got %v, %v", got, err)
	}
}
