//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"path"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/testing/adapter"
	"github.com/gostdlib/base/values/sizes"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
)

// TestNativeJoinedRPC joins two independently written Iceberg tables, or one table under two aliases, through TLS.
// Duplicate and NULL keys, evolved fixed and decimal keys, overlapping alternatives, an empty side and excess pairs
// exercise the same durable read and native path as the grant-withdrawal schedule. A left-only ON comparison
// retains the NULL left row exactly once, not once per right row. The translated profile binds
// one serialized conformance action against two protected table descriptions at the same snapshot. Its aggregate
// variant distinguishes a missing peer from duplicate matches. A negated null test on the merged FULL JOIN key
// must report true for the left-only non-NULL key, even though its right input is NULL.
func TestNativeJoinedRPC(t *testing.T) {
	t.Parallel()
	// Each row owns a deadline-bound server; join its cleanup before starting another independent fixture.
	for _, profile := range []string{"duplicates", "self", "self-denied", "empty", "outer-empty", "full", "full-distinct", "full-null-safe", "full-not", "not-equal", "distinct-from", "either", "cross",
		"full-count", "full-extrema", "full-groups", "full-null-group", "full-coalesce", "fixed-read", "decimal-read", "fixed-range", "decimal-range", "fixed-outer-range", "decimal-outer-range",
		"left-only", "translated", "translated-aggregate", "translated-counts", "translated-threshold", "translated-bigint", "translated-present",
		"wide", "withdraw", "deny-second", "body", "left-budget", "right-budget", "both-budget"} {
		t.Run(profile, func(t *testing.T) { nativeJoinedRead(t, profile) })
	}
}

// nativeJoinedRead optionally revokes READ on the first input after its scan, while the second input's
// metadata body is in flight. Its read may complete, but neither result rows nor a partial receipt may escape.
func nativeJoinedRead(t *testing.T, profile string) {
	t.Helper()
	e, pub, _ := signedMetadataEnv(t, ggOptions{epoch: time.Now().UTC()})
	p := newTestPrincipal()
	l, r := "left", "right"
	if profile == "wide" {
		l, r = "wide", "wide"
	} else if profile == "empty" || profile == "outer-empty" {
		r = "empty"
	} else if profile == "fixed-read" || profile == "decimal-read" {
		l, r = profile, profile
	} else if strings.HasSuffix(profile, "-range") {
		key, _, _ := strings.Cut(profile, "-")
		l = key + "-read"
		r = l
	}
	_, right := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: r})
	_, left := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: l})
	if profile == "left-budget" || profile == "both-budget" {
		left = paddedJoinMetadata(t, e, left)
	}
	if profile == "right-budget" || profile == "both-budget" {
		right = paddedJoinMetadata(t, e, right)
	}
	items, orders := ggTable(e, right), ggTable(e, left)
	grant := &pb.Grant{Principal: testPBPrincipal(p), Permission: pb.TablePermission_TABLE_PERMISSION_READ}
	items.Acl, orders.Acl = []*pb.Grant{grant}, []*pb.Grant{grant}
	self := profile == "self" || profile == "self-denied"
	if self {
		items.Acl = nil
		if profile == "self-denied" {
			orders.Acl = nil
		}
	}
	head := e.publish(e.fb.clock.Now(), items, orders)
	e.fb.seed(head.Rel, head.Raw)
	app, observe := nativeProjectionApp(t, e, pub, false, true)
	ctx, api, _, _ := loopbackEndpoint(t, app)
	read := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+e.access.credential(p).Token)
	cmd := rtQuery(t, p, e.fb.clock.Now().Add(50*time.Second)).Command()
	req := cmd.Request().Wire()
	joinedWire(req)
	op := req.Operations[0].GetQuery()
	j := op.From.GetJoin()
	if profile == "outer-empty" {
		j.Kind = pb.JoinKind_JOIN_KIND_LEFT
	} else if profile == "not-equal" {
		j.Predicate.GetCall().Function = pb.Function_FUNCTION_NOT_EQUAL
	} else if profile == "distinct-from" {
		j.Predicate.GetCall().Function = pb.Function_FUNCTION_IS_DISTINCT_FROM
	} else if profile == "full" || profile == "full-null-safe" || profile == "full-distinct" {
		j.Kind = pb.JoinKind_JOIN_KIND_FULL
		op.Distinct = profile == "full-distinct"
		if profile == "full-null-safe" {
			j.Predicate.GetCall().Function = pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM
		}
	}
	j.Left.GetTable().Alias, j.Right.GetTable().Alias = "X", "x"
	if self {
		j.Right.GetTable().Table = j.Left.GetTable().Table.CloneVT()
		req.ReadSet = []*pb.TableIdentifier{j.Left.GetTable().Table.CloneVT()}
	}
	cols := j.Predicate.GetCall().Arguments
	cols[0].GetColumn().Binding, cols[1].GetColumn().Binding = "X", "x"
	op.Select = []*pb.Projection{{Label: "left", Expression: cols[0]}, {Label: "right", Expression: cols[1]}}
	if l == "fixed-read" || l == "decimal-read" {
		j.Kind = pb.JoinKind_JOIN_KIND_FULL
		for i, col := range cols {
			key := col.CloneVT()
			key.GetColumn().Column = &pb.ColumnReference_FieldId{FieldId: 2}
			cols[i] = key
		}
		if strings.HasSuffix(profile, "-outer-range") {
			j.Predicate.GetCall().Function = pb.Function_FUNCTION_LESS
		} else if strings.HasSuffix(profile, "-range") {
			op.Filter = j.Predicate
			op.Filter.GetCall().Function = pb.Function_FUNCTION_LESS
			j.Kind, j.Predicate = pb.JoinKind_JOIN_KIND_CROSS, nil
		}
	} else if profile == "full-coalesce" {
		j.Kind, j.Predicate.GetCall().Function = pb.JoinKind_JOIN_KIND_FULL, pb.Function_FUNCTION_GREATER
		op.Select[0].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COALESCE, Arguments: cols}}}
		op.Select[1].Expression = cols[0]
	} else if profile == "full-groups" || profile == "full-null-group" {
		j.Kind = pb.JoinKind_JOIN_KIND_FULL
		op.GroupBy = []*pb.Expression{cols[0]}
		if profile == "full-null-group" {
			op.Having = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: op.GroupBy}}}
		}
		op.Select[1].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	} else if profile == "full-extrema" {
		j.Kind = pb.JoinKind_JOIN_KIND_FULL
		op.OrderBy = nil
		for i, fn := range []pb.Function{pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX} {
			call := &pb.Call{Function: fn, Arguments: []*pb.Expression{cols[i]}}
			op.Select[i].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: call}}
		}
	} else if profile == "full-count" {
		j.Kind = pb.JoinKind_JOIN_KIND_FULL
		op.OrderBy = nil
		for i, args := range [][]*pb.Expression{nil, {cols[1]}} {
			op.Select[i].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT, Arguments: args}}}
		}
	} else if profile == "cross" {
		j.Kind, j.Predicate = pb.JoinKind_JOIN_KIND_CROSS, nil
	} else if profile == "left-only" {
		j.Kind = pb.JoinKind_JOIN_KIND_LEFT
		j.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, cols[0], cols[0].CloneVT())
	} else if profile == "full-not" {
		j.Kind = pb.JoinKind_JOIN_KIND_FULL
		less, distinct := j.Predicate, j.Predicate.CloneVT()
		less.GetCall().Function, distinct.GetCall().Function = pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_IS_DISTINCT_FROM
		both := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_AND, Arguments: []*pb.Expression{less, distinct}}}}
		j.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT, Arguments: []*pb.Expression{both}}}}
	} else if profile == "either" {
		nullSafe := j.Predicate.CloneVT()
		nullSafe.GetCall().Function = pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM
		j.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_OR,
			Arguments: []*pb.Expression{j.Predicate, nullSafe}}}}
	}
	translated := profile == "translated" || profile == "translated-aggregate" || profile == "translated-counts" ||
		profile == "translated-threshold" || profile == "translated-bigint" || profile == "translated-present"
	if translated {
		describe := func(name string) *pb.TableInfo {
			selection := &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: e.ids[len(e.ids)-1]}}
			table := &pb.TableIdentifier{Namespace: "sales", Name: name}
			reply, err := api.DescribeTable(read, &pb.DescribeTableRequest{Snapshot: selection, Table: table})
			if err != nil || !table.EqualVT(reply.GetTable().GetTable()) {
				t.Fatalf("describe %v: %v, %v", table, reply, err)
			}
			return reply.Table
		}
		sql := "SELECT * FROM orders FULL JOIN items USING (id) ORDER BY id DESC NULLS LAST"
		if profile == "translated-aggregate" {
			sql = "SELECT DISTINCT max(items.id) IS NULL AS missing FROM orders LEFT JOIN items USING (id) GROUP BY orders.id ORDER BY missing"
		} else if profile == "translated-counts" {
			sql = "SELECT count(*) > count(items.id) AS missing FROM orders LEFT JOIN items USING (id) GROUP BY orders.id ORDER BY orders.id NULLS LAST"
		} else if profile == "translated-threshold" {
			sql = "SELECT 1 < count(items.id) AS repeated FROM orders LEFT JOIN items USING (id) GROUP BY orders.id ORDER BY orders.id NULLS LAST"
		} else if profile == "translated-bigint" {
			sql = "SELECT 4294967296 > count(items.id) AS below FROM orders LEFT JOIN items USING (id) GROUP BY orders.id ORDER BY orders.id NULLS LAST"
		} else if profile == "translated-present" {
			sql = `SELECT DISTINCT NOT (id IS NULL) AS present FROM orders FULL JOIN items USING (id)
				WHERE orders.id = 1`
		}
		ast, err := pg.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := adapter.ReadJoinedAction(read, "commit", []json.RawMessage{wire}, describe("orders"), describe("items"))
		if err != nil {
			t.Fatal(err)
		}
		op = plan.Wire()
		req.Operations[0].Operation = &pb.Operation_Query{Query: op}
	}
	req.Results[0].Query = op.CloneVT()
	rel := strings.TrimPrefix(right.Metadata.Location, genesisLocation(e.genesis.Scope, ""))
	on := e.fb.on(fakeGet, rel)
	rightMetadata := func(r fakeRequest) bool { return r.Client == crClient && on(r) }
	if profile == "withdraw" || profile == "deny-second" {
		match := rightMetadata
		if profile == "deny-second" {
			onLeft := e.fb.on(fakeGet, strings.TrimPrefix(left.Metadata.Location, genesisLocation(e.genesis.Scope, "")))
			match = func(r fakeRequest) bool { return r.Client == crClient && onLeft(r) }
		}
		held := e.fb.arm(fakeFault{Match: match, Hold: true})
		g := context.Pool(read).Group()
		var got *pb.ExecuteTransactionResponse
		var refusal error
		g.Go(read, func(run context.Context) error {
			got, refusal = api.ExecuteTransaction(run, req)
			return nil
		})
		held.InFlight()
		if profile == "withdraw" {
			orders.Acl = nil
		} else {
			items.Acl = nil
		}
		next := e.publish(e.fb.clock.Now(), items, orders)
		e.fb.seed(next.Rel, next.Raw)
		held.Apply()
		held.Respond(fakeAnswered)
		if err := g.Wait(read); err != nil {
			t.Fatal(err)
		}
		if got != nil || fakeTypeOf(refusal) != errors.TypeUnauthorized || len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatalf("withdrawn first grant allowed delivery or leaked a registration: %v, %v", got, refusal)
		}
		outcome, err := api.GetTransactionResult(read, &pb.GetTransactionResultRequest{IdempotencyKey: req.IdempotencyKey, OutcomeOnly: true})
		if profile == "deny-second" {
			if outcome != nil || fakeTypeOf(err) != errors.TypeUnauthorized || len(e.fb.journal(fakeSent, rightMetadata)) != 0 {
				t.Fatalf("right scan did not stop before its cache read: %v, %v", outcome, err)
			}
			return
		}
		if err != nil || outcome.GetResult().GetReadComplete().GetSnapshotId() != e.ids[len(e.ids)-2] || len(outcome.GetResult().Results) != 0 {
			t.Fatalf("denied delivery lost or disclosed its historical result: %v, %v", outcome, err)
		}
		if err := observe(); err != nil {
			t.Fatal(err)
		}
		return
	}
	if profile == "body" {
		e.fb.arm(fakeFault{Match: rightMetadata, Reply: fakeDropped})
	}
	response, err := api.ExecuteTransaction(read, req)
	if self {
		onLeft := e.fb.on(fakeGet, strings.TrimPrefix(left.Metadata.Location, genesisLocation(e.genesis.Scope, "")))
		leftGets := len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == crClient && onLeft(r) }))
		if len(e.fb.journal(fakeSent, rightMetadata)) != 0 {
			t.Fatal("self-join fetched the unrelated table")
		}
		if profile == "self-denied" {
			if response != nil || fakeTypeOf(err) != errors.TypeUnauthorized || leftGets != 0 || len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatal("denied self-join returned rows, fetched metadata or retained a registration", response, err, leftGets)
			}
			return
		}
		if leftGets != 1 {
			t.Fatalf("expected one cache fill of self-join metadata, got %d", leftGets)
		}
	}
	if profile == "body" || profile == "wide" || profile == "both-budget" {
		if err == nil || response != nil || len(ggRegistry(t, e).Registrations) != 0 ||
			profile != "body" && fakeTypeOf(err) != errors.TypeResourceExhausted {
			t.Fatalf("%s: partial rows, open registration or wrong refusal: %v, %v", profile, response, err)
		}
		got, lookupErr := api.GetTransactionResult(read, &pb.GetTransactionResultRequest{IdempotencyKey: req.IdempotencyKey, OutcomeOnly: true})
		if lookupErr == nil || fakeTypeOf(lookupErr) != fakeTypeOf(err) || got != nil {
			t.Fatalf("%s: refused read did not end with its actual failure: %v, %v", profile, got, lookupErr)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	result := response.GetResult()
	if result.GetReadComplete().GetSnapshotId() != e.ids[len(e.ids)-1] || len(result.Results) != 1 {
		t.Fatalf("unexpected joined result: %v", result)
	}
	if translated {
		id, err := model.ParseSnapshotID(read, e.ids[len(e.ids)-1])
		if err != nil {
			t.Fatal(err)
		}
		rows, err := adapter.ObserveRead(read, id, response)
		column, values := (adapter.Column{Name: "id", Type: "int64"}), []string{"2", "2", "2", "2", "1", "", ""}
		if profile == "translated-aggregate" {
			column, values = adapter.Column{Name: "missing", Type: "bool"}, []string{"f", "t"}
		} else if profile == "translated-counts" {
			column, values = adapter.Column{Name: "missing", Type: "bool"}, []string{"t", "f", "t"}
		} else if profile == "translated-threshold" {
			column, values = adapter.Column{Name: "repeated", Type: "bool"}, []string{"f", "t", "f"}
		} else if profile == "translated-bigint" {
			column, values = adapter.Column{Name: "below", Type: "bool"}, []string{"t", "t", "t"}
		} else if profile == "translated-present" {
			column, values = adapter.Column{Name: "present", Type: "bool"}, []string{"t"}
		}
		if err != nil || len(rows.Columns) != 1 || rows.Columns[0] != column || len(rows.Rows) != len(values) {
			t.Fatalf("unexpected translated result: %v, %v", rows, err)
		}
		for i, want := range values {
			if row := rows.Rows[i]; len(row) != 1 || row[0].IsSet() != (want != "") || row[0].IsSet() && row[0].V() != want {
				t.Fatalf("translated row %d: %v, want %s", i, row, want)
			}
		}
	} else {
		checkJoinedPairs(t, profile, result.Results[0])
	}
	var intent storage.IntentRecord
	ocDecode(t, e.rcEnv, rtTxRel(model.TransactionID(result.TransactionId), "attempts/1/intent.pb"), &intent)
	if len(intent.EffectiveReads) != len(req.ReadSet) || len(intent.EffectiveWrites) != 0 || intent.Base.SnapshotId != result.GetReadComplete().GetSnapshotId() ||
		len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("joined read lost its common durable intent or retained a registration")
	}
	if err := observe(); err != nil {
		t.Fatal(err)
	}
	got, err := api.GetTransactionResult(read, &pb.GetTransactionResultRequest{IdempotencyKey: req.IdempotencyKey, OutcomeOnly: true})
	if err != nil || got.GetResult().GetReadComplete().GetSnapshotId() != intent.Base.SnapshotId || len(got.GetResult().Results) != 0 {
		t.Fatalf("joined outcome lookup: %v, %v", got, err)
	}
	if again, err := api.ExecuteTransaction(read, req); again != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("joined read returned rows on replay: %v, %v", again, err)
	}
}

// checkJoinedPairs compares the full multiset of typed two-column rows, retaining duplicates and typed NULLs.
func checkJoinedPairs(t *testing.T, profile string, batch *pb.Batch) {
	t.Helper()
	if len(batch.GetSchema().GetColumns()) != 2 {
		t.Fatalf("unexpected joined schema: %v", batch.GetSchema())
	}
	// Only positive INT64s and typed NULLs occur in this fixture; zero denotes NULL in the oracle.
	want := map[[2]int64]int{{2, 2}: 4}
	switch profile {
	case "self":
		want[[2]int64{1, 1}] = 1
	case "empty":
		clear(want)
	case "outer-empty":
		want = map[[2]int64]int{{1, 0}: 1, {2, 0}: 2, {0, 0}: 1}
	case "full":
		want[[2]int64{1, 0}], want[[2]int64{0, 0}] = 1, 2
	case "full-count":
		want = map[[2]int64]int{{7, 4}: 1}
	case "full-extrema":
		want = map[[2]int64]int{{1, 2}: 1}
	case "full-groups":
		want = map[[2]int64]int{{1, 1}: 1, {2, 4}: 1, {0, 2}: 1}
	case "full-null-group":
		want = map[[2]int64]int{{0, 2}: 1}
	case "full-coalesce":
		want = map[[2]int64]int{{1, 1}: 1, {2, 2}: 2, {2, 0}: 2, {0, 0}: 2}
	case "full-distinct":
		want = map[[2]int64]int{{1, 0}: 1, {0, 0}: 1, {2, 2}: 1}
	case "full-null-safe", "full-not":
		want[[2]int64{1, 0}], want[[2]int64{0, 0}] = 1, 1
	case "not-equal":
		want = map[[2]int64]int{{1, 2}: 2}
	case "distinct-from":
		want = map[[2]int64]int{{1, 2}: 2, {1, 0}: 1, {2, 0}: 2, {0, 2}: 2}
	case "either":
		want[[2]int64{0, 0}] = 1
	case "fixed-read":
		want = map[[2]int64]int{{1, 1}: 1, {2, 2}: 1, {3, 0}: 1, {0, 3}: 1}
	case "decimal-read":
		want = map[[2]int64]int{{1, 1}: 1, {3, 3}: 1, {4, 4}: 1, {2, 0}: 1, {0, 2}: 1}
	case "fixed-range":
		want = map[[2]int64]int{{2, 1}: 1}
	case "decimal-range":
		want = map[[2]int64]int{{3, 1}: 1, {3, 4}: 1, {1, 4}: 1}
	case "fixed-outer-range":
		want = map[[2]int64]int{{2, 1}: 1, {1, 0}: 1, {3, 0}: 1, {0, 2}: 1, {0, 3}: 1}
	case "decimal-outer-range":
		want = map[[2]int64]int{{3, 1}: 1, {3, 4}: 1, {1, 4}: 1, {4, 0}: 1, {2, 0}: 1, {0, 3}: 1, {0, 2}: 1}
	case "cross":
		want = map[[2]int64]int{{1, 2}: 2, {1, 0}: 1, {2, 2}: 4, {2, 0}: 2, {0, 2}: 2, {0, 0}: 1}
	case "left-only":
		want = map[[2]int64]int{{1, 2}: 2, {1, 0}: 1, {2, 2}: 4, {2, 0}: 2, {0, 0}: 1}
	}
	gotBag := make(map[[2]int64]int)
	for _, row := range batch.Rows {
		var key [2]int64
		if len(row.Values) != len(key) {
			t.Fatalf("wrong joined row width: %v", row)
		}
		for i, v := range row.Values {
			if v.GetType().GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || v.GetNull() == nil && v.GetInteger() <= 0 {
				t.Fatalf("unexpected joined cell: %v", v)
			}
			key[i] = v.GetInteger()
		}
		gotBag[key]++
	}
	if !maps.Equal(gotBag, want) {
		t.Fatalf("%s: joined row multiplicities %v, want %v", profile, gotBag, want)
	}
}

// paddedJoinMetadata places a new, semantically identical native metadata object over half the pair budget
// at its own managed name. Rows, manifests, schema and join cardinality remain unchanged.
func paddedJoinMetadata(t *testing.T, e *ggEnv, b testBinding) testBinding {
	t.Helper()
	rel := strings.TrimPrefix(b.Metadata.Location, genesisLocation(e.genesis.Scope, ""))
	obj, ok := e.fb.object(rel)
	if !ok {
		t.Fatal("missing source metadata")
	}
	body := append(bytes.Clone(obj.Data), bytes.Repeat([]byte{' '}, 2*sizes.MiB)...)
	rel = path.Join(path.Dir(rel), "padded.metadata.json")
	e.fb.seed(rel, body)
	b.Metadata = model.ObjectRef{Location: genesisLocation(e.genesis.Scope, rel), Digest: sha256.Sum256(body), Size: int64(len(body))}
	return b
}
