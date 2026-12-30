package adapter

import (
	"fmt"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/encoding/protojson"
)

// TestJoinedSequence refuses unhandled state obligations and never returns a translated prefix of a failed sequence.
func TestJoinedSequence(t *testing.T) {
	t.Parallel()
	ast, err := pg.Parse("SELECT * FROM items FULL JOIN orders USING(k)")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
	if err != nil {
		t.Fatal(err)
	}
	action := fmt.Sprintf(`{"end":"commit","operations":[%s]}`, wire)
	table := func(name string) *pb.TableInfo {
		return &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "sales", Name: name}, Schema: &pb.Schema{Fields: []*pb.Field{
			{Id: 7, Name: "k", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}},
		}}}
	}
	const envelope = `{"version":2,"ast_version":%d,"case_id":"pair","isolation":"serializable","actions":[%s],"observe_tables":%s}`
	for _, test := range []struct {
		name, tables, actions string
		wantErr               bool
	}{
		{"Success: query followed by two independent scans", `["items","orders"]`, action, false},
		{"Error: omitted right state", `["items"]`, action, true},
		{"Error: duplicated left state", `["items","items"]`, action, true},
		{"Error: reversed state order", `["orders","items"]`, action, true},
		{"Error: cannot return a valid prefix", `["items","orders"]`, action + "," + strings.Replace(action, "commit", "rollback", 1), true},
	} {
		data := fmt.Sprintf(envelope, ast.Version, test.actions, test.tables)
		plans, scans, err := JoinedSequence(t.Context(), []byte(data), "pair", table("items"), table("orders"))
		if (err != nil) != test.wantErr || test.wantErr && (plans != nil || scans != nil) {
			t.Fatalf("%s: plans %v, scans %v, error %v", test.name, plans, scans, err)
		}
		if !test.wantErr && (len(plans) != 1 || plans[0].Wire().GetFrom().GetJoin() == nil || len(scans) != 2 ||
			scans[0].Wire().GetFrom().GetTable().GetTable().GetName() != "items" || scans[1].Wire().GetFrom().GetTable().GetTable().GetName() != "orders") {
			t.Fatalf("%s: query or independent scans missing", test.name)
		}
	}
}

// TestJoinedSequenceSelfJoin checks the observation schema even when no query reads that table.
func TestJoinedSequenceSelfJoin(t *testing.T) {
	t.Parallel()
	ast, err := pg.Parse("SELECT * FROM items AS x JOIN items AS y USING(k)")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
	if err != nil {
		t.Fatal(err)
	}
	const envelope = `{"version":2,"ast_version":%d,"case_id":"self","isolation":"serializable","actions":[{"end":"commit","operations":[%s]}],"observe_tables":["items","orders"]}`
	data := []byte(fmt.Sprintf(envelope, ast.Version, wire))
	field := &pb.Field{Id: 7, Name: "k", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}}
	items := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "sales", Name: "items"}, Schema: &pb.Schema{Fields: []*pb.Field{field}}}
	tests := []struct {
		name    string
		fields  []*pb.Field
		wantErr bool
	}{
		{"Success: observe the other table independently", []*pb.Field{field}, false},
		{"Error: repeated stable ID in observation", []*pb.Field{field, {Id: field.Id, Name: "other", Type: field.Type}}, true},
		{"Error: missing observed field", []*pb.Field{nil}, true},
	}
	for _, test := range tests {
		orders := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "sales", Name: "orders"}, Schema: &pb.Schema{Fields: test.fields}}
		plans, scans, err := JoinedSequence(t.Context(), data, "self", items, orders)
		if (err != nil) != test.wantErr || test.wantErr && (plans != nil || scans != nil) ||
			!test.wantErr && (len(plans) != 1 || len(scans) != 2 || scans[1].Wire().GetFrom().GetTable().GetTable().GetName() != "orders") {
			t.Fatalf("%s: got %d plans, %d scans, error %v", test.name, len(plans), len(scans), err)
		}
	}
}

// TestObservedRead checks that a successful query translation cannot hide an unhandled table-state obligation.
func TestObservedRead(t *testing.T) {
	t.Parallel()
	ast, err := pg.Parse("SELECT n FROM items")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
	if err != nil {
		t.Fatal(err)
	}
	const request = `{"version":2,"ast_version":%d,"case_id":"fixture","isolation":"serializable","actions":[{"end":"commit","operations":[%s]}],"observe_tables":%s}`
	primitive := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	text := primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	for _, test := range []struct {
		name, tables string
		typ          *pb.DataType
		wantErr      bool
	}{
		{"Success: also scan the unprojected column", `["items"]`, text, false},
		{"Error: no state requested", `[]`, text, true},
		{"Error: another table", `["other"]`, text, true},
		{"Error: repeated requested table", `["items","items"]`, text, true},
		{"Success: also observe a wall timestamp", `["items"]`, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP), false},
		{"Success: also observe a UTC instant", `["items"]`, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ), false},
		{"Success: also observe fixed-scale numeric", `["items"]`, &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}, false},
		{"Error: unsupported unprojected column", `["items"]`, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64), true},
	} {
		info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"}, Schema: &pb.Schema{Fields: []*pb.Field{
			{Id: 7, Name: "n", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}},
			{Id: 2, Name: "other", Type: test.typ},
		}}}
		data := fmt.Sprintf(request, ast.Version, wire, test.tables)
		q, s, err := ObservedRead(t.Context(), []byte(data), "fixture", info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr || (s.Wire() == nil) != test.wantErr {
			t.Fatalf("%s: query %v, state %v, error %v", test.name, q.Wire(), s.Wire(), err)
		}
		if !test.wantErr && (len(q.Wire().Select) != 1 || len(s.Wire().Select) != 2 || s.Wire().Select[1].Expression.GetColumn().GetFieldId() != 2) {
			t.Fatalf("%s: state scan omitted non-projected field: %v", test.name, s.Wire())
		}
	}
}

// TestReadSequence checks the action bound and refuses an invalid final transaction without exposing a valid prefix.
func TestReadSequence(t *testing.T) {
	t.Parallel()
	ast, err := pg.Parse("SELECT n FROM items")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
	if err != nil {
		t.Fatal(err)
	}
	action := fmt.Sprintf(`{"end":"commit","operations":[%s]}`, wire)
	const envelope = `{"version":2,"ast_version":%d,"case_id":"fixture","isolation":"serializable","actions":[%s],"observe_tables":["items"]}`
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "n", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}}}}}
	for _, test := range []struct {
		name, actions string
		count         int
		wantErr       bool
	}{
		{"Success: full eight-action request", strings.Repeat(action+",", 7) + action, 8, false},
		{"Error: ninth action", strings.Repeat(action+",", 8) + action, 0, true},
		{"Error: zero actions", "", 0, true},
		{"Error: final rollback", action + "," + strings.Replace(action, "commit", "rollback", 1), 0, true},
		{"Error: cannot split final transaction", action + "," + fmt.Sprintf(`{"end":"commit","operations":[%s,%s]}`, wire, wire), 0, true},
	} {
		data := fmt.Sprintf(envelope, ast.Version, test.actions)
		plans, state, err := ReadSequence(t.Context(), []byte(data), "fixture", info)
		if (err != nil) != test.wantErr || len(plans) != test.count || (state.Wire() == nil) != test.wantErr {
			t.Fatalf("%s: got %d plans, state %v, error %v", test.name, len(plans), state.Wire(), err)
		}
	}
}

// TestReadRequest requires exact harness identity, spelling and observation obligations before returning a plan.
func TestReadRequest(t *testing.T) {
	t.Parallel()
	ast, err := pg.Parse("SELECT n FROM items")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
	if err != nil {
		t.Fatal(err)
	}
	action := fmt.Sprintf(`{"end":"commit","operations":[%s]}`, wire)
	base := fmt.Sprintf(`{"version":2,"ast_version":%d,"case_id":"fixture","isolation":"serializable","actions":[%s],"observe_tables":[]}`, ast.Version, action)
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "n", Type: typ}}}}
	for _, test := range []struct {
		name, from, to string
		wantErr        bool
	}{
		{"Success: current parser output", "fixture", "fixture", false},
		{"Error: wrong case", "fixture", "other", true},
		{"Error: wrong parser", fmt.Sprint(ast.Version), "180000", true},
		{"Error: wrong protocol", `"version":2`, `"version":1`, true},
		{"Error: different isolation", "serializable", "repeatable read", true},
		{"Error: missing table obligation", `,"observe_tables":[]`, "", true},
		{"Error: null table obligation", `"observe_tables":[]`, `"observe_tables":null`, true},
		{"Error: cannot ignore table states", `"observe_tables":[]`, `"observe_tables":["items"]`, true},
		{"Error: cannot execute a prefix", action, action + "," + action, true},
		{"Error: rollback", "commit", "rollback", true},
		{"Error: unknown envelope field", `"version":2`, `"version":2,"expected":{}`, true},
		{"Error: case-folded action field", `"operations"`, `"Operations"`, true},
		{"Error: duplicate member", `"end":"commit"`, `"end":"rollback","end":"commit"`, true},
		{"Error: trailing document", base, base + `{}`, true},
		{"Error: oversized document", base, strings.Repeat(" ", 512*1024) + base, true},
	} {
		data := strings.Replace(base, test.from, test.to, 1)
		got, err := ReadRequest(t.Context(), []byte(data), "fixture", info)
		if (err != nil) != test.wantErr || (got.Wire() == nil) != test.wantErr {
			t.Fatalf("%s: plan %v, error %v", test.name, got.Wire(), err)
		}
	}
}
