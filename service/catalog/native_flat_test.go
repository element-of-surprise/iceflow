//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/client"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// flatEndpoint owns a loopback-only fixture through test cleanup. Its token has no meaning outside the fixture.
type flatEndpoint struct {
	env       *ggEnv
	binding   testBinding
	principal model.Principal
	api       *client.Iceflow
	ctx       context.Context
	bin       string
	addr      string
	ca        string
	history   string
	observe   func() error
}

// newFlatEndpoint starts a disposable sales.items service with one granted reader and the selected fixture data.
// The empty profile selects the partitioned table with one live row.
func newFlatEndpoint(t *testing.T, profile string) flatEndpoint {
	t.Helper()
	bin := buildReadCLI(t)
	e, pub, _ := signedMetadataEnv(t, ggOptions{epoch: time.Now().UTC()})
	p := newTestPrincipal()
	old, b := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: profile, partitioned: profile == ""})
	for _, binding := range []testBinding{old, b} {
		entry := ggTable(e, binding)
		entry.Acl = []*pb.Grant{{Principal: testPBPrincipal(p), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
		head := e.publish(e.fb.clock.Now(), entry)
		e.fb.seed(head.Rel, head.Raw)
	}
	app, observe := nativeProjectionApp(t, e, pub, true, false)
	ctx, api, addr, der := loopbackEndpoint(t, app)
	return flatEndpoint{env: e, binding: b, principal: p, api: api, ctx: ctx, bin: bin, addr: addr,
		ca: cliTrust(t, der), history: e.ids[len(e.ids)-2], observe: observe}
}

// query runs the standalone client with the synthetic credential on stdin only. It returns its parsed receipt.
func (f flatEndpoint) query(t *testing.T, path, key string, deadline time.Time) *pb.ExecuteTransactionResponse {
	t.Helper()
	var got pb.ExecuteTransactionResponse
	f.call(t, &got, "query", key, deadline.Format(time.RFC3339Nano), path)
	return &got
}

// call runs a single CLI invocation under the fixture principal and parses its protobuf-text reply.
func (f flatEndpoint) call(t *testing.T, got proto.Message, op ...string) {
	t.Helper()
	args := append([]string{"-endpoint", f.addr, "-ca", f.ca}, op...)
	call := exec.CommandContext(f.ctx, f.bin, args...)
	token := f.env.access.credential(f.principal).Token
	call.Stdin = strings.NewReader(token + "\n")
	var diagnostics bytes.Buffer
	call.Stderr = &diagnostics
	out, err := call.Output()
	if strings.Contains(diagnostics.String(), token) || bytes.Contains(out, []byte(token)) {
		t.Fatal("client disclosed its bearer token")
	}
	if err != nil {
		t.Fatalf("standalone %s: %v: %s", op[0], err, &diagnostics)
	}
	if err := prototext.Unmarshal(out, got); err != nil {
		t.Fatal(err)
	}
}

// TestNativeCursorProjection checks a typed DuckDB projection over the protected Iceberg scan, then independent
// page authorization. Rejected projections leave neither a live registration nor a reservation in the one-slot pool.
func TestNativeCursorProjection(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	old, _ := flatRoots(t, e, false)
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, old))
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	pin := e.cursor(3, old.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	snap, err := p.s.At(ctx, pin.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	tab, ok := snap.GetTables().Get(model.NewTableName(old.Namespace, old.Table))
	if !ok {
		t.Fatal("missing selected table")
	}
	native := nativePreviewArgs(t, e, pin, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 8})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := query.NewFlatPagePool(ctx, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, table string
		bytes       int64
		limit       *uint64
		wantErr     bool
	}{
		{"Error: plan names another table", old.Table + "2", 1024, nil, true},
		{"Error: projected batch exceeds total byte cap", old.Table, 1, nil, true},
		{"Success: empty projection retains ordered schema on replay", old.Table, 1024, new(uint64), false},
		{"Success: duplicate output labels from one stable field", old.Table, 1024, nil, false},
	}
	for _, test := range tests {
		from := &pb.Scan{Table: &pb.TableIdentifier{Namespace: old.Namespace, Name: test.table}}
		col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
		q, err := model.FreezeQuery(ctx, &pb.QueryPlan{Limit: test.limit, From: &pb.Relation{Source: &pb.Relation_Table{Table: from}},
			Select: []*pb.Projection{{Expression: col, Label: "duplicate"}, {Expression: col, Label: "duplicate"}}})
		if err != nil {
			t.Fatal(test.name, err)
		}
		args := query.FlatPageArgs{Tables: native.Tables, Store: p.s, Rows: 1, Bytes: 512,
			Read:       tableio.MetadataRead{Table: tab, Snapshot: pin.Snapshot, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second},
			Projection: &query.FlatProjection{Compiler: compiler, Database: native.Database, Plan: q, Bytes: test.bytes}}
		open, err := pool.IssueWithMetadata(ctx, args)
		if (err != nil) != test.wantErr {
			t.Fatal(test.name, err)
		}
		if test.wantErr {
			if _, live := ptRegistrations(t, e); open != (query.FlatOpening{}) || live != 0 {
				t.Fatal(test.name, "partial opening or retained registration")
			}
			continue
		}
		cols := open.Schema.Wire().GetColumns()
		if len(cols) != 2 || cols[0].Label != "duplicate" || cols[1].Label != "duplicate" {
			t.Fatal(test.name, "opening exposed scan schema instead of projection")
		}
		if test.limit != nil {
			for range 2 {
				page, err := pool.Fetch(ctx, pin.Credential, open.Handle, 0)
				if err != nil || !page.GetEof() || len(page.GetBatch().GetRows()) != 0 || !proto.Equal(page.Batch.GetSchema(), open.Schema.Wire()) {
					t.Fatal(test.name, "wrong empty EOF or replay", err)
				}
			}
			if err := pool.CloseHandle(ctx, open.Handle); err != nil {
				t.Fatal(test.name, err)
			}
			continue
		}
		seen := map[int64]bool{}
		for i := range uint64(2) {
			page, err := pool.Fetch(ctx, pin.Credential, open.Handle, i)
			if err != nil || page.GetEof() != (i == 1) || len(page.GetBatch().GetRows()) != 1 || !proto.Equal(page.Batch.Schema, open.Schema.Wire()) {
				t.Fatal(test.name, "wrong projected page", i, err)
			}
			v := page.Batch.Rows[0].Values
			if len(v) != 2 || v[0].GetInteger() != v[1].GetInteger() {
				t.Fatal(test.name, "wrong positional values")
			}
			seen[v[0].GetInteger()] = true
		}
		if !seen[1] || !seen[2] {
			t.Fatal(test.name, "missing projected source rows")
		}
		e.access.policy.revoke(pin.Principal)
		if page, err := pool.Fetch(ctx, pin.Credential, open.Handle, 1); page != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatal(test.name, "revoked caller received projected replay", err)
		}
		if err := pool.CloseHandle(ctx, open.Handle); err != nil {
			t.Fatal(test.name, err)
		}
	}
}

// TestNativeCursorWindow verifies page-driven native statements over a protected two-row input. Caller edits and native
// database closure leave replay intact, but an unfetched window needs the database; one byte short refuses EOF.
// A failed final advance loses both pages. At the exact cumulative budget, EOF remains replayable after a refused
// fetch past the end, independent of edits to the delivered reply.
func TestNativeCursorWindow(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	old, _ := flatRoots(t, e, false)
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, old))
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	pin := e.cursor(3, old.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	snap, err := p.s.At(ctx, pin.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	tab, ok := snap.GetTables().Get(model.NewTableName(old.Namespace, old.Table))
	if !ok {
		t.Fatal("selected table absent")
	}
	n := nativePreviewArgs(t, e, pin, crClient)
	n.Compiler, err = compile.New(ctx, compile.Limits{Depth: 8, Nodes: 16})
	if err != nil {
		t.Fatal(err)
	}
	read := tableio.MetadataRead{Table: tab, Snapshot: pin.Snapshot, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
	input, root, err := n.Tables.OpenFlatTable(ctx, p.s, read)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	}()
	q, err := model.FreezeQuery(ctx, &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{
		Table: &pb.TableIdentifier{Namespace: old.Namespace, Name: old.Table}}}}, Select: []*pb.Projection{{
		Expression: codecCall(pb.Function_FUNCTION_COALESCE, codecColumn(1), codecColumn(1)), Label: "key"}}})
	if err != nil {
		t.Fatal(err)
	}
	source := input.Batch.Wire()
	if len(source.Rows) != 2 {
		t.Fatal("expected a two-window scan")
	}
	var total int64
	var pages []*pb.FetchCursorResponse
	for i, row := range source.Rows {
		value := row.Values[0]
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "key", Type: value.Type}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{value}}}}
		page := &pb.FetchCursorResponse{Page: uint64(i), Batch: b, Eof: i == 1}
		total += int64(page.SizeVT())
		pages = append(pages, page)
	}
	tests := []struct {
		name    string
		budget  int64
		closeDB bool
		wantErr errors.Type
	}{
		{"Success: both envelopes fit exactly despite replay", total, false, 0},
		{"Error: one byte short of final reply", total - 1, false, errors.TypeResourceExhausted},
		{"Error: next window still requires the database", total, true, errors.TypeInternal},
	}
	for _, test := range tests {
		a := duckdb.RowsProject{Database: n.Database, Compiler: n.Compiler, Bytes: test.budget,
			Rows: compile.RowsArgs{Table: tab.SetSchema(input.Schema), Batch: input.Batch, Plan: q}}
		reader, err := query.NewWindowPageReader(ctx, root, a, 1, 512)
		if err != nil {
			t.Fatal(test.name, err)
		}
		first, err := reader.Fetch(ctx, pin.Credential, 0)
		if err != nil || !proto.Equal(first, pages[0]) {
			t.Fatal(test.name, first, err)
		}
		first.Batch.Schema.Columns[0].Label = "edited"
		first.Batch.Rows[0].Values[0].Reset()
		if test.closeDB {
			if err := n.Database.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if page, err := reader.Fetch(ctx, auth.Credential{}, 0); page != nil || fakeTypeOf(err) != errors.TypeUnauthenticated {
			t.Fatal(test.name, "unauthenticated replay", err)
		}
		if page, err := reader.Fetch(ctx, pin.Credential, 0); err != nil || !proto.Equal(page, pages[0]) {
			t.Fatal(test.name, "replay did not return the original page", page, err)
		}
		last, err := reader.Fetch(ctx, pin.Credential, 1)
		if test.wantErr != 0 {
			if last != nil || fakeTypeOf(err) != test.wantErr {
				t.Fatal(test.name, "partial EOF or wrong refusal", err)
			}
			for _, number := range []uint64{0, 1} {
				if page, err := reader.Fetch(ctx, pin.Credential, number); page != nil || fakeTypeOf(err) != errors.TypeCursorLost {
					t.Fatal(test.name, "failed advance remained fetchable", number, page, err)
				}
			}
			continue
		}
		if err != nil || !proto.Equal(last, pages[1]) {
			t.Fatal(test.name, last, err)
		}
		last.Reset()
		if page, err := reader.Fetch(ctx, pin.Credential, 2); page != nil || fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Fatal(test.name, "fetch past EOF", page, err)
		}
		if page, err := reader.Fetch(ctx, pin.Credential, 1); err != nil || !proto.Equal(page, pages[1]) {
			t.Fatal(test.name, "EOF replay at exhausted cumulative budget", page, err)
		}
	}
}

// differentRecord changes only the digest observed by the historical selector, not the table or pinning store.
type differentRecord struct{ catalog.Metadata }

// AtRecord preserves the verified identity and location but reports a different digest on a successful read.
func (d differentRecord) AtRecord(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, model.ObjectKey, error) {
	snap, record, err := d.Metadata.AtRecord(ctx, id)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectKey{}, err
	}
	digest := record.Digest()
	digest[0] ^= 1
	return snap, model.NewObjectKey(record.Location(), digest), nil
}

// TestNativeCursorRequest checks page negotiation, deadlines, exact record binding and current grants against
// two independently written table versions. A mismatched credential must not reach catalog selection for issue or stream.
func TestNativeCursorRequest(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	old, head := flatRoots(t, e, false)
	pin := e.cursor(0, old.TableID)
	acl := []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	for _, binding := range []testBinding{old, head} {
		tab := ggTable(e, binding)
		tab.Acl = acl
		ptr := e.publish(e.fb.clock.Now(), tab)
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := attachTableResolver(t, e)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	policy, err := authorize.New(ctx, authorize.NewArgs{Catalog: p.s})
	if err != nil {
		t.Fatal(err)
	}
	native := nativePreviewArgs(t, e, pin, crClient)
	a := query.FlatRequestArgs{Credential: pin.Credential, Policy: policy, Store: p.s, Tables: native.Tables,
		Database: native.Database, Compiler: native.Compiler, RequestBytes: 1024, ResultBytes: 1024,
		Limits: query.Limits{Rows: 2, Bytes: 512, Idle: time.Minute, Lifetime: time.Minute, CloseTimeout: time.Second}}
	pool, err := query.NewFlatPagePool(ctx, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	scan := &pb.Scan{Table: &pb.TableIdentifier{Namespace: old.Namespace, Name: old.Table}}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	req := &pb.OpenCursorRequest{Deadline: timestamppb.New(pin.Deadline), Plan: &pb.QueryPlan{
		From: &pb.Relation{Source: &pb.Relation_Table{Table: scan}}, Select: []*pb.Projection{{Expression: col, Label: "selected"}}}}
	historical := &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: e.ids[3]}}
	invalid := a
	invalid.Limits.Idle += time.Nanosecond
	before := len(e.fb.events())
	// InvalidArgument requires fixing the local configuration, not retrying the catalog read.
	if out, err := pool.IssueRequest(ctx, invalid, req); fakeTypeOf(err) != errors.TypeInvalidArgument || out != (query.FlatOpening{}) {
		t.Fatal("issued cursor with idle timeout beyond hard lifetime", err)
	}
	err = invalid.Stream(ctx, &pb.ExecuteQueryRequest{Query: req}, func(*pb.ExecuteQueryResponse) error {
		t.Fatal("delivered a page with invalid time limits")
		return nil
	})
	if fakeTypeOf(err) != errors.TypeInvalidArgument || len(e.fb.events()) != before {
		t.Fatal("invalid local time limits reached storage or returned the wrong error", err)
	}
	tests := []struct {
		name                      string
		edit                      func(*pb.OpenCursorRequest)
		wantErr, quiet            bool
		version, rows, firstCount int
		bytes                     int64
	}{
		{name: "Error: missing deadline", edit: func(r *pb.OpenCursorRequest) { r.Deadline = nil }, wantErr: true, quiet: true},
		{name: "Error: oversized projection before catalog selection", edit: func(r *pb.OpenCursorRequest) {
			r.Plan.Select[0].Label = strings.Repeat("x", int(a.RequestBytes))
		}, wantErr: true, quiet: true},
		{name: "Error: partial explicit limits", edit: func(r *pb.OpenCursorRequest) { r.Limits = &pb.PageLimits{Rows: 1} }, wantErr: true, quiet: true},
		{name: "Error: false current", edit: func(r *pb.OpenCursorRequest) {
			r.Snapshot = &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_Current{}}
		}, wantErr: true, quiet: true},
		{name: "Error: expired at catalog time", edit: func(r *pb.OpenCursorRequest) { r.Deadline = timestamppb.New(e.fb.clock.Now()) }, wantErr: true},
		{name: "Success: default limits and current head", version: 4, rows: 2, firstCount: 1, bytes: 512},
		{name: "Success: largest unsigned limits clamp before conversion", edit: func(r *pb.OpenCursorRequest) {
			r.Snapshot, r.Limits = historical, &pb.PageLimits{Rows: ^uint32(0), Bytes: ^uint64(0)}
		}, version: 3, rows: 2, firstCount: 2, bytes: 512},
		{name: "Success: smaller pages on exact history", edit: func(r *pb.OpenCursorRequest) {
			r.Snapshot, r.Limits = historical, &pb.PageLimits{Rows: 1, Bytes: 256}
		}, version: 3, rows: 1, firstCount: 1, bytes: 256},
	}
	for _, test := range tests {
		r := req.CloneVT()
		if test.edit != nil {
			test.edit(r)
		}
		before := len(e.fb.events())
		open, err := pool.IssueRequest(ctx, a, r)
		if (err != nil) != test.wantErr {
			t.Fatal(test.name, err)
		}
		if test.wantErr {
			if open != (query.FlatOpening{}) || test.quiet && len(e.fb.events()) != before {
				t.Fatal(test.name, "partial opening or unexpected catalog access")
			}
			continue
		}
		if open.Snapshot.String() != e.ids[test.version] || open.Rows != test.rows || open.Bytes != test.bytes {
			t.Fatal(test.name, "incorrect snapshot or limits", open)
		}
		before = len(e.fb.events())
		if _, err := pool.IssueRequest(ctx, a, r); fakeTypeOf(err) != errors.TypeResourceExhausted || len(e.fb.events()) != before {
			t.Fatal(test.name, "capacity refusal after catalog selection", err)
		}
		v, err := pool.Fetch(ctx, pin.Credential, open.Handle, 0)
		if err != nil || len(v.GetBatch().GetRows()) != test.firstCount || v.GetEof() != (test.version == 4 || test.rows == 2) ||
			v.Batch.Schema.Columns[0].Label != "selected" {
			t.Fatal(test.name, "wrong projected page", v, err)
		}
		if err := pool.CloseHandle(ctx, open.Handle); err != nil {
			t.Fatal(test.name, err)
		}
	}
	other := a
	other.Credential = e.access.credential(newTestPrincipal())
	before = len(e.fb.events())
	if open, err := pool.IssueRequest(ctx, other, req); fakeTypeOf(err) != errors.TypeUnauthorized || open != (query.FlatOpening{}) || len(e.fb.events()) != before {
		t.Fatal("mismatched opening credential did not stop selection", err)
	}
	err = other.Stream(ctx, &pb.ExecuteQueryRequest{Query: req}, func(*pb.ExecuteQueryResponse) error {
		t.Fatal("delivered a page to a mismatched credential")
		return nil
	})
	if fakeTypeOf(err) != errors.TypeUnauthorized || len(e.fb.events()) != before {
		t.Fatal("mismatched streaming credential did not stop selection", err)
	}
	req.Snapshot = historical
	mismatch := a
	mismatch.Policy, err = authorize.New(ctx, authorize.NewArgs{Catalog: differentRecord{p.s}})
	if err != nil {
		t.Fatal(err)
	}
	if open, err := pool.IssueRequest(ctx, mismatch, req); open != (query.FlatOpening{}) || fakeTypeOf(err) != errors.TypeInvalidArgument {
		t.Fatal("historical cursor accepted a different catalog record for the same table and snapshot", err)
	}
	// Removing the ACL only at the current head must deny the historical request before registration.
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, head))
	e.fb.seed(ptr.Rel, ptr.Raw)
	if open, err := pool.IssueRequest(ctx, a, req); open != (query.FlatOpening{}) || fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatal("historical ACL admitted a cursor after current revocation", err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatal("request left live registrations")
	}
}

// TestNativeFlatStreamRPC reads projected native rows page by page through the authenticated streaming RPC.
// The final gRPC status arrives after release. Direct first-page and EOF send refusals must also join cleanup.
func TestNativeFlatStreamRPC(t *testing.T) {
	t.Parallel()
	checkFlatStream(t, false)
}

// TestNativeWindowStreamRPC uses bounded, per-page native statements. A late file read failure must not publish
// a partial CLI export; a later successful export publishes both pages. Producing EOF does not mask a send refusal.
func TestNativeWindowStreamRPC(t *testing.T) {
	t.Parallel()
	checkFlatStream(t, true)
}

// TestNativeGroupStreamRPC requests three rows per page from a single five-row Parquet file with physical groups
// of two. It requires the group boundaries, NULL, duplicate value and terminal flag through the actual endpoint.
// A head change after the first group must not rebind the scan, and the same warm file cannot bypass the
// cumulative reply budget or a grant revoked after its first page, even with rows left in the decoded group.
func TestNativeGroupStreamRPC(t *testing.T) {
	t.Parallel()
	e, pub, _ := signedMetadataEnv(t, ggOptions{epoch: time.Now().UTC()})
	who := newTestPrincipal()
	empty, head := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: "row-groups"})
	publish := func(binding testBinding) string {
		tab := ggTable(e, binding)
		tab.Acl = []*pb.Grant{{Principal: testPBPrincipal(who), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
		ptr := e.publish(e.fb.clock.Now(), tab)
		e.fb.seed(ptr.Rel, ptr.Raw)
		return e.ids[len(e.ids)-1]
	}
	emptyID := publish(empty)
	headID := publish(head)
	app, _ := nativeReadApp(t, e, pub, false, false, true, 3)
	ctx, api, _, _ := loopbackEndpoint(t, app)
	cred := e.access.credential(who)
	read := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+cred.Token)
	scan := &pb.Scan{Table: &pb.TableIdentifier{Namespace: head.Namespace, Name: head.Table}}
	req := &pb.ExecuteQueryRequest{Query: &pb.OpenCursorRequest{Deadline: timestamppb.New(e.fb.clock.Now().Add(50 * time.Second)),
		Plan: &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: scan}},
			Select: []*pb.Projection{{Expression: codecColumn(1), Label: "key"}}}}}
	stream, err := api.ExecuteQuery(read, req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var original []*pb.ExecuteQueryResponse
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	wantSchema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "key", Type: wide}}}
	for i, values := range [][]int64{{1, 0}, {2, 1}, {3}} {
		resp, err := stream.Recv()
		page := resp.GetPage()
		rows := page.GetBatch().GetRows()
		if err != nil || resp.GetSnapshotId() != headID || len(rows) != len(values) || page.GetPage() != uint64(i) ||
			page.GetEof() != (i == 2) || !proto.Equal(page.GetBatch().GetSchema(), wantSchema) {
			t.Fatal("wrong physical group page", i, resp, err)
		}
		for j, want := range values {
			cell := rows[j].GetValues()
			if len(cell) != 1 || !proto.Equal(cell[0].GetType(), wide) || cell[0].GetInteger() != want || (cell[0].GetNull() != nil) != (i == 0 && j == 1) {
				t.Fatal("wrong group cell", i, j, cell)
			}
		}
		original = append(original, resp)
	}
	if _, err := stream.Recv(); err != io.EOF || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("stream did not finish and release", err)
	}
	dataReads := e.fb.journal(fakeReturned, func(r fakeRequest) bool {
		return r.Client == crClient && r.Op == fakeGet && strings.HasSuffix(r.Name, ".parquet")
	})
	if len(dataReads) != 1 {
		t.Fatal("expected all three groups from one cache fill", len(dataReads))
	}
	req.Query.Snapshot = &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: emptyID}}
	historical, err := api.ExecuteQuery(read, req)
	if err != nil {
		t.Fatal(err)
	}
	defer historical.Close()
	resp, err := historical.Recv()
	b := resp.GetPage().GetBatch()
	if err != nil || resp.GetSnapshotId() != emptyID || !resp.GetPage().GetEof() || len(b.GetRows()) != 0 ||
		!proto.Equal(b.GetSchema(), wantSchema) {
		t.Fatal("empty historical inventory did not yield a typed final page", resp, err)
	}
	if _, err := historical.Recv(); err != io.EOF || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("empty stream did not finish and release", err)
	}
	req.Query.Snapshot = nil
	principal := auth.WithPrincipal(ctx, who)
	var newHead string
	sends := 0
	err = app.ExecuteQuery(principal, cred, req, func(page *pb.ExecuteQueryResponse) error {
		if sends >= len(original) || !proto.Equal(page, original[sends]) {
			t.Fatalf("page %d changed across head replacement: %v", sends, page)
		}
		sends++
		if sends == 1 {
			newHead = publish(empty)
		}
		return nil
	})
	if err != nil || sends != len(original) || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("old scan did not finish and release after head replacement", sends, err)
	}
	sends = 0
	err = app.ExecuteQuery(principal, cred, req, func(page *pb.ExecuteQueryResponse) error {
		sends++
		if page.GetSnapshotId() != newHead || !proto.Equal(page.GetPage(), resp.GetPage()) {
			t.Fatal("new scan did not select the replacement empty head", page)
		}
		return nil
	})
	if err != nil || sends != 1 || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("new scan did not finish and release", sends, err)
	}
	publish(head)
	tests := []struct {
		name   string
		label  string
		single bool
		revoke bool
		want   errors.Type
	}{
		{"Error: repeated schema exhausts cumulative bytes across groups", strings.Repeat("x", 115), false, false, errors.TypeResourceExhausted},
		{"Success: one row per page across three groups", "key", true, false, 0},
		{"Error: revocation inside a decoded group", "key", true, true, errors.TypeUnauthorized},
		{"Error: revocation between groups of a cached file", "key", false, true, errors.TypeUnauthorized},
	}
	for _, test := range tests {
		req.Query.Limits = nil
		if test.single {
			req.Query.Limits = &pb.PageLimits{Rows: 1, Bytes: 256}
		}
		req.Query.Plan.Select[0].Label = test.label
		sent := 0
		err := app.ExecuteQuery(principal, cred, req, func(resp *pb.ExecuteQueryResponse) error {
			sent++
			page := resp.GetPage()
			if test.single {
				values := [...]int64{1, 0, 2, 1, 3}
				rows := page.GetBatch().GetRows()
				if sent > len(values) || page.GetPage() != uint64(sent-1) || page.GetEof() != (sent == len(values)) ||
					len(rows) != 1 || len(rows[0].Values) != 1 || rows[0].Values[0].GetInteger() != values[sent-1] ||
					(rows[0].Values[0].GetNull() != nil) != (sent == 2) {
					t.Fatal(test.name, "wrong one-row page", sent, page)
				}
			} else if sent != 1 || page.GetEof() || page.GetPage() != 0 || len(page.GetBatch().GetRows()) != 2 {
				t.Fatal(test.name, "unexpected page", page)
			}
			if test.revoke && sent == 1 {
				ptr := e.publish(e.fb.clock.Now(), ggTable(e, head))
				e.fb.seed(ptr.Rel, ptr.Raw)
			} else if size := page.SizeVT(); test.want == errors.TypeResourceExhausted && (size > 256 || 2*size <= 256) {
				t.Fatal(test.name, "first reply must fit once but not twice", size)
			}
			return nil
		})
		wantSent := 1
		if test.want == 0 {
			wantSent = 5
		}
		if sent != wantSent || (err != nil) != (test.want != 0) || err != nil && fakeTypeOf(err) != test.want || len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatal(test.name, "wrong delivery, refusal or cleanup", sent, err)
		}
		if test.revoke && test.single {
			publish(head)
		}
	}
}

// checkFlatStream exercises one isolated materialized or windowed endpoint through the client, CLI and application.
func checkFlatStream(t *testing.T, windowed bool) {
	t.Helper()
	bin := buildReadCLI(t)
	e, pub, _ := signedMetadataEnv(t, ggOptions{epoch: time.Now().UTC()})
	who := newTestPrincipal()
	old, _ := flatRoots(t, e, false)
	tab := ggTable(e, old)
	tab.Acl = []*pb.Grant{{Principal: testPBPrincipal(who), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	ptr := e.publish(e.fb.clock.Now(), tab)
	e.fb.seed(ptr.Rel, ptr.Raw)
	app, _ := nativeReadApp(t, e, pub, false, false, windowed, 2)
	ctx, api, addr, der := loopbackEndpoint(t, app)
	cred := e.access.credential(who)
	read := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+cred.Token)
	scan := &pb.Scan{Table: &pb.TableIdentifier{Namespace: old.Namespace, Name: old.Table}}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	req := &pb.ExecuteQueryRequest{Query: &pb.OpenCursorRequest{Deadline: timestamppb.New(e.fb.clock.Now().Add(50 * time.Second)), Limits: &pb.PageLimits{Rows: 1, Bytes: 4096},
		Plan: &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: scan}}, Select: []*pb.Projection{{
			Expression: codecCall(pb.Function_FUNCTION_COALESCE, col, col), Label: "projected"}}}}}
	refusal := errors.New("page consumer stopped")
	calls := 0
	unknown := req.CloneVT()
	unknown.ProtoReflect().SetUnknown([]byte{0x10, 0x01})
	before := len(e.fb.journal(fakeReturned, func(r fakeRequest) bool { return r.Client == crClient }))
	err := app.ExecuteQuery(auth.WithPrincipal(ctx, who), cred, unknown, func(*pb.ExecuteQueryResponse) error {
		calls++
		return refusal
	})
	if fakeTypeOf(err) != errors.TypeInvalidArgument || calls != 0 ||
		len(e.fb.journal(fakeReturned, func(r fakeRequest) bool { return r.Client == crClient })) != before {
		t.Fatal("invalid stream envelope reached storage or delivery", calls, err)
	}
	refusePage := func(number uint64) {
		t.Helper()
		var sends uint64
		err := app.ExecuteQuery(auth.WithPrincipal(ctx, who), cred, req, func(resp *pb.ExecuteQueryResponse) error {
			page := resp.GetPage()
			if page == nil || page.Page != sends || page.Eof != (sends == 1) || sends > number ||
				len(ggRegistry(t, e).Registrations) != 1 {
				t.Fatalf("unexpected page or missing registration before send %d: %v", sends, resp)
			}
			sends++
			if page.Page == number {
				return refusal
			}
			return nil
		})
		if !errors.Is(err, refusal) || sends != number+1 || len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatalf("refusal on page %d: got %d sends, err %v, expected refusal and release", number, sends, err)
		}
	}
	refusePage(0)
	dataReads := e.fb.journal(fakeReturned, func(r fakeRequest) bool {
		return r.Client == crClient && r.Op == fakeGet && strings.HasSuffix(r.Name, ".parquet")
	})
	want := 2
	if windowed {
		want = 1
	}
	if len(dataReads) != want {
		t.Fatalf("after first send refused, cache filled %d data files, want %d", len(dataReads), want)
	}
	if windowed {
		calls = 0
		err = app.ExecuteQuery(auth.WithPrincipal(ctx, who), cred, req, func(page *pb.ExecuteQueryResponse) error {
			calls++
			if calls != 1 || page.Page.Eof || page.Page.Page != 0 {
				t.Fatal("late file failure delivered a second or terminal page")
			}
			e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
				return r.Client == crClient && r.Op == fakeGet && strings.HasSuffix(r.Name, ".parquet")
			}, Body: fakeBodyShort, BodyAt: 1})
			return nil
		})
		if calls != 1 || fakeTypeOf(err) != errors.TypeObjectUnavailable || len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatal("late Parquet read fault did not terminate the partial stream and release its root", calls, err)
		}
		dir := t.TempDir()
		fault := e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
			return r.Client == crClient && r.Op == fakeGet && strings.HasSuffix(r.Name, ".parquet")
		}, Body: fakeBodyShort, BodyAt: 1})
		export := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", cliTrust(t, der), "-format", "csv",
			"-output", filepath.Join(dir, "partial.csv"), "-page-limit", "1:4096", "stream", req.Query.Deadline.AsTime().Format(time.RFC3339Nano),
			"../../examples/flat-read.textproto")
		export.Stdin = strings.NewReader(cred.Token + "\n")
		stdout, exportErr := export.Output()
		if err := fault.Returned(); err != nil {
			t.Fatal("expected a successful Get with a short body", err)
		}
		entries, err := os.ReadDir(dir)
		if exportErr == nil || len(stdout) != 0 || err != nil || len(entries) != 0 || len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatal("late stream failure left output or registration", exportErr, entries, err)
		}
	}
	calls = 0
	stream, err := api.ExecuteQuery(read, req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	seen := map[int64]bool{}
	for n := range uint64(2) {
		got, err := stream.Recv()
		if err != nil || got.GetSnapshotId() != e.ids[len(e.ids)-1] || got.GetPage().GetPage() != n || got.GetPage().GetEof() != (n == 1) {
			t.Fatal("wrong streamed snapshot or page", got, err)
		}
		b := got.Page.Batch
		if len(b.GetRows()) != 1 || len(b.GetSchema().GetColumns()) != 1 || b.Schema.Columns[0].Label != "projected" {
			t.Fatal("did not stream a single projected row", b)
		}
		seen[b.Rows[0].Values[0].GetInteger()] = true
	}
	if _, err := stream.Recv(); err != io.EOF || !seen[1] || !seen[2] || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("incomplete stream or live registration at EOF", err, seen)
	}
	refusePage(1)
	selected := e.ids[len(e.ids)-1]
	newHead := e.publish(e.fb.clock.Now(), tab)
	e.fb.seed(newHead.Rel, newHead.Raw)
	cmd := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", cliTrust(t, der), "-page-limit", "1:4096", "stream",
		req.Query.Deadline.AsTime().Format(time.RFC3339Nano), "../../examples/flat-read.textproto", selected)
	cmd.Stdin = strings.NewReader(cred.Token + "\n")
	out, err := cmd.Output()
	lines := bytes.Split(bytes.TrimSpace(out), []byte{'\n'})
	if err != nil || len(lines) != 2 || bytes.Contains(out, []byte(cred.Token)) {
		t.Fatal("standalone stream did not deliver two pages safely", err)
	}
	for i, line := range lines {
		var got pb.ExecuteQueryResponse
		if err := prototext.Unmarshal(line, &got); err != nil || got.GetSnapshotId() != selected ||
			got.GetPage().GetPage() != uint64(i) || got.GetPage().GetEof() != (i == 1) {
			t.Fatal("invalid standalone stream page", i, err)
		}
	}
	csvArgs := []string{"-endpoint", addr, "-ca", cliTrust(t, der), "-format", "csv", "-page-limit", "1:4096"}
	dest := filepath.Join(t.TempDir(), "rows.csv")
	if windowed {
		csvArgs = append(csvArgs, "-output", dest)
	}
	csv := exec.CommandContext(ctx, bin, append(csvArgs, "stream",
		req.Query.Deadline.AsTime().Format(time.RFC3339Nano), "../../examples/flat-read.textproto")...)
	csv.Stdin = strings.NewReader(cred.Token + "\n")
	out, err = csv.Output()
	if windowed && err == nil {
		if len(out) != 0 {
			t.Fatal("file export also wrote to stdout")
		}
		out, err = os.ReadFile(dest)
	}
	if err != nil || (string(out) != "surviving_id\n1\n2\n" && string(out) != "surviving_id\n2\n1\n") {
		t.Fatal("standalone CSV stream did not deliver both rows under one header", err)
	}
	if windowed {
		ordered := req.CloneVT()
		ordered.Query.Plan.OrderBy = []*pb.Ordering{{Expression: col, Direction: pb.Direction_DIRECTION_ASCENDING}}
		err = app.ExecuteQuery(auth.WithPrincipal(ctx, who), cred, ordered, func(*pb.ExecuteQueryResponse) error {
			calls++
			return refusal
		})
		if fakeTypeOf(err) != errors.TypeUnsupportedOperation || calls != 0 || len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatal("windowed stream accepted a global order or leaked its root", calls, err)
		}
	} else {
		parquet := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", cliTrust(t, der), "-format", "parquet", "stream",
			req.Query.Deadline.AsTime().Format(time.RFC3339Nano), "../../examples/flat-read.textproto")
		parquet.Stdin = strings.NewReader(cred.Token + "\n")
		out, err = parquet.Output()
		if err != nil {
			t.Fatal("standalone Parquet stream", err)
		}
	}
	calls = 0
	err = app.ExecuteQuery(auth.WithPrincipal(ctx, who), cred, req, func(*pb.ExecuteQueryResponse) error {
		calls++
		if calls == 1 {
			// Publish a new head without the grant; the original snapshot remains pinned.
			head := e.publish(e.fb.clock.Now(), ggTable(e, old))
			e.fb.seed(head.Rel, head.Raw)
		}
		return nil
	})
	if fakeTypeOf(err) != errors.TypeUnauthorized || calls != 1 || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("revocation between pages did not stop the stream cleanly", calls, err)
	}
	if !windowed {
		checkParquetRows(t, out, "1,2", "id")
	}
}

// TestNativeParquetRPC checks timestamp, UUID, binary, evolved decimal, widened float and count results in TLS CLI exports.
// PyArrow checks the values by row ID and distinguishes wall timestamps from instants in the physical footer.
func TestNativeParquetRPC(t *testing.T) {
	t.Parallel()
	tests := []struct{ endpoint, plan, ids, profile string }{
		{"binary-read", "binary-source", "1,2,3", "binary"},
		{"binary-read", "uuid-export", "1", "uuid"},
		{"binary-read", "timestamp-export", "1", "timestamp"},
		{"fixed-read", "fixed-source", "1,2,3", "fixed"},
		{"decimal-read", "decimal-source", "1,2,3,4", "decimal"},
		{"decimal-read", "decimal-negative-extrema", "2", "decimal-extrema"},
		{"float-read", "float-source", "1,2,3,4,5,6", "float"},
		{"float-read", "float-count", "6", "float-count"},
	}
	dir := t.TempDir()
	// Each endpoint must run its registered cleanup before the next takes server resources.
	for _, endpoint := range []string{"binary-read", "fixed-read", "decimal-read", "float-read"} {
		if !t.Run(endpoint, func(t *testing.T) {
			f := newFlatEndpoint(t, endpoint)
			for _, test := range tests {
				if test.endpoint == endpoint {
					exportNativeParquet(t, f, dir, test.plan, test.profile)
				}
			}
		}) {
			return
		}
	}
	for _, test := range tests {
		data, err := os.ReadFile(filepath.Join(dir, test.profile+".parquet"))
		if err != nil {
			t.Fatal(err)
		}
		checkParquetRows(t, data, test.ids, test.profile)
	}
}

// exportNativeParquet runs one fixture plan with the standalone client and keeps the file for independent inspection.
func exportNativeParquet(t *testing.T, f flatEndpoint, dir, plan, profile string) {
	t.Helper()
	deadline := f.env.fb.clock.Now().Add(50 * time.Second).Format(time.RFC3339Nano)
	dest := filepath.Join(dir, profile+".parquet")
	cmd := exec.CommandContext(f.ctx, f.bin, "-endpoint", f.addr, "-ca", f.ca, "-format", "parquet", "-output", dest, "query",
		"parquet-"+profile, deadline, "testdata/"+plan+".textproto")
	token := f.env.access.credential(f.principal).Token
	cmd.Stdin = strings.NewReader(token + "\n")
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	out, err := cmd.Output()
	if strings.Contains(diagnostics.String(), token) || bytes.Contains(out, []byte(token)) {
		t.Fatal("Parquet export exposed its credential")
	}
	if err != nil || len(out) != 0 {
		t.Fatal("Parquet file export", err, len(out), diagnostics.String())
	}
}

// checkParquetRows verifies already-exported bytes under its own deadline, independent of any RPC request.
func checkParquetRows(t *testing.T, data []byte, expected, profile string) {
	t.Helper()
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	args := []string{"-c", `import json, sys, uuid, pyarrow as pa, pyarrow.parquet as pq
file = pq.ParquetFile(pa.BufferReader(sys.stdin.buffer.read()))
t = file.read()
schema = [("surviving_id", pa.int64())]
if sys.argv[2] == "decimal":
    from decimal import Decimal
    schema.append(("amount", pa.decimal128(38, 4)))
    c = file.schema.column(1)
    if (c.physical_type, c.logical_type.type, c.precision, c.scale, c.length) != ("FIXED_LEN_BYTE_ARRAY", "DECIMAL", 38, 4, 16):
        raise ValueError(f"unexpected decimal footer: {c}")
    expected = [(1, Decimal("-1.0001")), (2, None), (3, Decimal("-9999999999999999999999999999999999.9999")), (4, Decimal("12.3400"))]
    if sorted(zip(t.column(0).to_pylist(), t["amount"].to_pylist())) != expected:
        raise ValueError("unexpected evolved decimal rows")
elif sys.argv[2] == "decimal-extrema":
    from decimal import Decimal
    schema = [("total", pa.int64()), ("minimum", pa.decimal128(38, 4)), ("maximum", pa.decimal128(38, 4))]
    expected = {"total": 2, "minimum": Decimal("-9999999999999999999999999999999999.9999"), "maximum": Decimal("-1.0001")}
    if t.to_pylist() != [expected]:
        raise ValueError(f"unexpected negative decimal extrema across schema evolution: {t.to_pylist()}")
elif sys.argv[2] == "float":
    schema.append(("wide", pa.float64()))
    c = file.schema.column(1)
    if (c.physical_type, c.logical_type.type) != ("DOUBLE", "NONE"):
        raise ValueError(f"unexpected widened float footer: {c}")
    bits = t["wide"].combine_chunks().view(pa.uint64()).to_pylist()
    expected = [(1, 0x8000000000000000), (2, 0x36a0000000000000), (3, None),
                (4, 0x3ff0000000000001), (5, 0), (6, 0x36a0000000000000)]
    if sorted(zip(t.column(0).to_pylist(), bits)) != expected:
        raise ValueError(f"unexpected float bit patterns: {bits}")
elif sys.argv[2] == "float-count":
    schema = [(name, pa.int64()) for name in ("total", "present", "distinct_wide", "first_id")]
    if t.to_pylist() != [{"total": 6, "present": 5, "distinct_wide": 3, "first_id": 1}]:
        raise ValueError(f"unexpected counts across widened and native doubles: {t.to_pylist()}")
elif sys.argv[2] == "binary":
    for name, value in [("bytes", b"\xff\x00\x80"), ("empty", b""), ("missing", None)]:
        schema.append((name, pa.binary()))
        if t[name].to_pylist() != [value] * t.num_rows:
            raise ValueError(f"unexpected {name} values")
    schema.append(("payload", pa.binary()))
    if sorted(zip(t.column(0).to_pylist(), t["payload"].to_pylist())) != [(1, b"\xff\x00\x80"), (2, b""), (3, None)]:
        raise ValueError("unexpected Iceberg binary values")
elif sys.argv[2] == "fixed":
    schema.append(("payload", pa.binary(16)))
    c = file.schema.column(1)
    if (c.physical_type, c.logical_type.type, c.length) != ("FIXED_LEN_BYTE_ARRAY", "NONE", 16):
        raise ValueError("fixed binary was reinterpreted in export")
    if sorted(zip(t.column(0).to_pylist(), t["payload"].to_pylist())) != [(1, b"\xff\x00abcdefghijklmn"), (2, bytes(16)), (3, None)]:
        raise ValueError("unexpected fixed binary values")
elif sys.argv[2] == "uuid":
    raw = b"\x80abcdefghijklmno"
    footer = [(c.name, c.physical_type, c.logical_type.type, c.length) for c in
              (file.schema.column(i) for i in range(1, len(file.schema)))]
    if footer != [("uuid", "FIXED_LEN_BYTE_ARRAY", "UUID", 16), ("same_bytes", "BYTE_ARRAY", "NONE", 0),
                  ("zero_uuid", "FIXED_LEN_BYTE_ARRAY", "UUID", 16), ("null_uuid", "FIXED_LEN_BYTE_ARRAY", "UUID", 16)]:
        raise ValueError(f"unexpected Parquet physical schema: {footer}")
    for name, kind, value in [("uuid", pa.uuid(), uuid.UUID(bytes=raw)), ("same_bytes", pa.binary(), raw),
                              ("zero_uuid", pa.uuid(), uuid.UUID(int=0)), ("null_uuid", pa.uuid(), None)]:
        schema.append((name, kind))
        if t[name].to_pylist() != [value] * t.num_rows:
            raise ValueError(f"unexpected {name} values")
elif sys.argv[2] == "timestamp":
    for i, (name, utc, us) in enumerate([("wall", False, -1), ("instant", True, 1), ("missing", True, None)], 1):
        col = file.schema.column(i)
        logical = json.loads(col.logical_type.to_json())
        if (col.name, col.physical_type, logical["Type"], logical["timeUnit"], logical["isAdjustedToUTC"]) != (
                name, "INT64", "Timestamp", "microseconds", utc):
            raise ValueError(f"unexpected timestamp footer: {col}")
        schema.append((name, pa.timestamp("us", tz="UTC" if utc else None)))
        if t[name].cast(pa.int64()).to_pylist() != [us] * t.num_rows:
            raise ValueError(f"unexpected {name} microseconds")
elif sys.argv[2] != "id":
    raise ValueError("unknown fixture profile")
if t.schema != pa.schema(schema) or sorted(t.column(0).to_pylist()) != list(map(int, sys.argv[1].split(","))):
    raise ValueError("unexpected Parquet result schema or rows")`, expected, profile}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	verify := exec.CommandContext(ctx, python, args...)
	verify.Stdin = bytes.NewReader(data)
	if msg, err := verify.CombinedOutput(); err != nil {
		t.Fatalf("PyArrow readback: %v: %s", err, msg)
	}
}

// TestNativeSchemaRPC exports an exact historical schema through TLS and checks the saved file after a refused
// overwrite against historical and renamed descriptions. It exercises CLI publication, not crash durability.
func TestNativeSchemaRPC(t *testing.T) {
	t.Parallel()
	f := newFlatEndpoint(t, "")
	e, b, ctx := f.env, f.binding, f.ctx
	schemaPath := filepath.Join(t.TempDir(), "historical-schema.textproto")
	var exported, expected pb.Schema
	f.call(t, &exported, "schema", b.Namespace, b.Table, b.TableID.String(), f.history)
	if err := prototext.Unmarshal([]byte(`fields:{id:1 name:"id" type:{primitive:PRIMITIVE_TYPE_INT64}}`), &expected); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(&exported, &expected) {
		t.Fatalf("exported historical schema differs from independent fixture: %v", &exported)
	}
	for _, test := range []struct {
		name, snapshot string
		wantErr        bool
	}{
		{"Success: publish historical schema at a new path", f.history, false},
		{"Error: do not replace saved schema with renamed schema", e.ids[len(e.ids)-1], true},
	} {
		save := exec.CommandContext(ctx, f.bin, "-endpoint", f.addr, "-ca", f.ca, "-output", schemaPath, "schema",
			b.Namespace, b.Table, b.TableID.String(), test.snapshot)
		save.Stdin = strings.NewReader(e.access.credential(f.principal).Token + "\n")
		if stdout, err := save.Output(); (err != nil) != test.wantErr || len(stdout) != 0 {
			t.Fatalf("%s: stdout bytes=%d error=%v", test.name, len(stdout), err)
		}
	}
	var confirmed pb.DescribeTableResponse
	f.call(t, &confirmed, "check-schema", b.Namespace, b.Table, b.TableID.String(), f.history, schemaPath)
	if !proto.Equal(confirmed.GetTable().GetSchema(), &expected) || confirmed.GetTable().GetUuid() != b.TableID.String() {
		t.Fatal("historical comparison did not return the expected table and schema")
	}
	check := exec.CommandContext(ctx, f.bin, "-endpoint", f.addr, "-ca", f.ca, "check-schema",
		b.Namespace, b.Table, b.TableID.String(), e.ids[len(e.ids)-1], schemaPath)
	check.Stdin = strings.NewReader(e.access.credential(f.principal).Token + "\n")
	if out, err := check.Output(); err == nil || len(out) != 0 {
		t.Fatalf("historical schema accepted at renamed head: %q, %v", out, err)
	}
}

// TestNativeFlatRPC runs the standalone CLI's example plan over one independently written Iceberg table through TLS
// and actual DuckDB. It checks the durable effective table and returned rows, outcome-only lookup, no row replay
// and that an ungranted caller receives no bytes from a warm cache. No deployment resources are used.
func TestNativeFlatRPC(t *testing.T) {
	t.Parallel()
	f := newFlatEndpoint(t, "")
	e, b, ctx, api := f.env, f.binding, f.ctx, f.api
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"Success: current partition source is renamed", []string{"describe", b.Namespace, b.Table}, "item_id"},
		{"Success: exact historical schema retains original name", []string{"describe", b.Namespace, b.Table, f.history}, "id"},
		{"Success: same table UUID after field rename", []string{"check-table", b.Namespace, b.Table, b.TableID.String()}, "item_id"},
		{"Success: same table UUID before field rename", []string{"check-table", b.Namespace, b.Table, b.TableID.String(), f.history}, "id"},
	}
	for _, test := range tests {
		var got pb.DescribeTableResponse
		f.call(t, &got, test.args...)
		fields := got.GetTable().GetSchema().GetFields()
		if len(fields) != 1 || fields[0].Id != 1 || fields[0].Name != test.want || got.Table.Uuid != b.TableID.String() {
			t.Fatalf("%s: %v", test.name, &got)
		}
	}
	read := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+e.access.credential(f.principal).Token)
	cmd := rtQuery(t, f.principal, e.fb.clock.Now().Add(50*time.Second)).Command()
	req := cmd.Request().Wire()
	table := &pb.TableIdentifier{Namespace: b.Namespace, Name: b.Table}
	req.ReadSet = []*pb.TableIdentifier{table}
	from := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: table}}}
	req.Operations[0].GetQuery().From = from
	project := req.Results[0].Query
	project.From = from
	project.Select = []*pb.Projection{{Label: "surviving_id", Expression: &pb.Expression{Node: &pb.Expression_Column{
		Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}},
	}}}}
	req.Operations[0].Operation = &pb.Operation_Query{Query: project.CloneVT()}
	joined := req.CloneVT()
	joinedWire(joined)
	beforeJoin := len(e.fb.events())
	if got, err := api.ExecuteTransaction(read, joined); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation ||
		len(e.fb.events()) != beforeJoin {
		t.Fatalf("single-table profile admitted a join or touched storage: %v, %v", got, err)
	}
	bad := req.CloneVT()
	bad.Results[0].Query.From.GetTable().Table.Name = "not_declared"
	if got, err := api.ExecuteTransaction(read, bad); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("result referenced an undeclared table: %v, %v", got, err)
	}
	result := f.query(t, "../../examples/flat-read.textproto", req.IdempotencyKey, req.Deadline.AsTime()).GetResult()
	if result.GetReadComplete().GetSnapshotId() != e.ids[len(e.ids)-1] || len(result.GetResults()) != 1 {
		t.Fatalf("durable table read: %v", result)
	}
	batch := result.Results[0]
	if len(batch.Rows) != 1 || len(batch.Rows[0].Values) != 1 || batch.Rows[0].Values[0].GetInteger() != 2 ||
		batch.Schema.Columns[0].Label != "surviving_id" || batch.Schema.Columns[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
		t.Fatalf("unexpected table projection: %v", batch)
	}
	var intent storage.IntentRecord
	tx := model.TransactionID(result.TransactionId)
	ocDecode(t, e.rcEnv, rtTxRel(tx, "attempts/1/intent.pb"), &intent)
	if len(intent.EffectiveReads) != 1 || intent.EffectiveReads[0].TableUuid != b.TableID.String() || len(intent.EffectiveWrites) != 0 ||
		len(intent.DefinitionDigests) != 1 || intent.Base.SnapshotId != result.GetReadComplete().GetSnapshotId() {
		t.Fatal("durable intent does not bind the exact source")
	}
	var payload storage.ResultPayload
	ocDecode(t, e.rcEnv, rtTxRel(tx, "attempts/1/result.pb"), &payload)
	if len(payload.Results) != 1 || !proto.Equal(payload.Results[0], batch) || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("stored rows differ or a registration survived completion")
	}
	if err := f.observe(); err != nil {
		t.Fatal(err)
	}
	outcome, err := api.GetTransactionResult(read, &pb.GetTransactionResultRequest{IdempotencyKey: req.IdempotencyKey, OutcomeOnly: true})
	if err != nil || !proto.Equal(outcome.GetResult().GetReadComplete(), result.GetReadComplete()) || len(outcome.GetResult().GetResults()) != 0 {
		t.Fatalf("outcome lookup: %v, %v", outcome, err)
	}
	if again, err := api.ExecuteTransaction(read, req); again != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("duplicate table read: %v, %v", again, err)
	}
	other := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+e.access.credential(newTestPrincipal()).Token)
	before := crGets(e)
	if denied, err := api.ExecuteTransaction(other, req); denied != nil || fakeTypeOf(err) != errors.TypeUnauthorized ||
		crGets(e) != before || len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatalf("ungranted warm read: %v, %v", denied, err)
	}
	t.Logf("TLS query returned surviving_id=2 at snapshot %s; the deleted row was absent and the stored result matched", result.GetReadComplete().GetSnapshotId())
}
