package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/client"
	"github.com/element-of-surprise/iceflow/internal/querybound"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fixtureTransaction is a canonical SHA-256 used in successful CLI receipt fixtures.
const fixtureTransaction = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// fixtureSnapshot supplies an explicit Unix epoch, distinct from a missing timestamp, for a CLI snapshot reply.
func fixtureSnapshot(id, parent string, sequence uint64) *pb.SnapshotInfo {
	return &pb.SnapshotInfo{Id: id, ParentId: parent, Sequence: sequence, CommittedAt: &timestamppb.Timestamp{}}
}

// TestReadIdentity rejects successful RPCs with invalid identities, timestamps, schemas or constraint inventories,
// mismatched ownership observations, out-of-scope grants or outcome-only rows.
func TestReadIdentity(t *testing.T) {
	t.Parallel()
	const id = "00000000-0000-4000-8000-000000000001"
	selection := &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: id}}
	principal := &pb.Principal{Provider: "fixture", TenantId: "tenant", SubjectId: "reader"}
	owner := &pb.ResolveOwnerResponse{Owner: &pb.Owner{NodeId: "node", ReplicaId: 7, Endpoint: "[::1]:9030",
		ProcessIncarnation: "00000000-0000-4000-8000-000000000002", Generation: id}}
	badProcess, noGeneration := owner.CloneVT(), owner.CloneVT()
	badProcess.Owner.ProcessIncarnation = "00000000-0000-0000-0000-000000000000"
	noGeneration.Owner.Generation = ""
	table := func(ns, name string) *pb.DescribeTableResponse {
		return &pb.DescribeTableResponse{Table: &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: ns, Name: name},
			Uuid: "00000000-0000-4000-8000-000000000002", Schema: &pb.Schema{Fields: []*pb.Field{
				{Id: 1, Name: "n", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}},
			}}}}
	}
	missingTableID := table("ns", "x")
	missingTableID.Table.Uuid = ""
	missingSchema, duplicateField := table("ns", "x"), table("ns", "x")
	missingSchema.Table.Schema = nil
	field := duplicateField.Table.Schema.Fields[0].CloneVT()
	field.Name = "other"
	duplicateField.Table.Schema.Fields = append(duplicateField.Table.Schema.Fields, field)
	constrained := table("ns", "x")
	constrained.Table.Owner = owner.Owner.CloneVT()
	constrained.Table.Constraints = []*pb.Constraint{{Id: id, Name: "n_required",
		Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}}}
	missingDefinition, repeatedConstraint := constrained.CloneVT(), constrained.CloneVT()
	missingDefinition.Table.Constraints[0].Definition = nil
	missingField := constrained.CloneVT()
	missingField.Table.Constraints[0].GetNotNull().FieldId = 2
	second := constrained.Table.Constraints[0].CloneVT()
	second.Name = "other"
	repeatedConstraint.Table.Constraints = append(repeatedConstraint.Table.Constraints, second)
	keyPair := table("ns", "x")
	keyPair.Table.Constraints = []*pb.Constraint{
		{Id: id, Name: "Key", Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}}},
		{Id: "00000000-0000-4000-8000-000000000003", Name: "key", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}},
	}
	repeatedName, twoPrimary := keyPair.CloneVT(), keyPair.CloneVT()
	repeatedName.Table.Constraints[1].Name = "Key"
	twoPrimary.Table.Constraints[1].Definition = &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}}
	badTableOwner := constrained.CloneVT()
	badTableOwner.Table.Owner = badProcess.Owner
	outcome := &pb.GetTransactionResultResponse{Result: &pb.ExecutionResult{TransactionId: fixtureTransaction, State: &pb.ExecutionResult_Pending{Pending: &pb.Pending{}}}}
	withRows := outcome.CloneVT()
	withRows.Result.Results = []*pb.Batch{{}}
	publication := func(p *pb.PublicationOutcome) *pb.GetTransactionResultResponse {
		return &pb.GetTransactionResultResponse{Result: &pb.ExecutionResult{TransactionId: fixtureTransaction, AttemptId: 1,
			State: &pb.ExecutionResult_Publication{Publication: p}}}
	}
	commit := publication(&pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Committed{Committed: &pb.Committed{SnapshotId: id, Sequence: 1}}})
	genesis := publication(&pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Committed{Committed: &pb.Committed{SnapshotId: id}}})
	expired := func(r *pb.GetTransactionResultResponse) *pb.GetTransactionResultResponse {
		copy := r.CloneVT()
		copy.Result.ResultExpired = true
		return copy
	}
	noAttempt := commit.CloneVT()
	complete := commit.CloneVT()
	complete.Result.State = &pb.ExecutionResult_ReadComplete{ReadComplete: &pb.ReadComplete{SnapshotId: id}}
	noAttempt.Result.AttemptId = 0
	noID := outcome.CloneVT()
	noID.Result.TransactionId = ""
	upperID := outcome.CloneVT()
	upperID.Result.TransactionId = strings.ToUpper(fixtureTransaction)
	badSnapshot := commit.CloneVT()
	badSnapshot.Result.GetPublication().GetCommitted().SnapshotId = "bad-id"
	unknownEnvelope, unknownCommit := commit.CloneVT(), commit.CloneVT()
	unknownEnvelope.ProtoReflect().SetUnknown([]byte{0x78, 1})
	unknownCommit.Result.GetPublication().GetCommitted().ProtoReflect().SetUnknown([]byte{0x78, 1})
	uncommitted := func(kind pb.ErrorKind) *pb.GetTransactionResultResponse {
		return publication(&pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_DefinitivelyUncommitted{
			DefinitivelyUncommitted: &pb.Uncommitted{Reason: &pb.ErrorDetail{Kind: kind}},
		}})
	}
	withRedirect := uncommitted(pb.ErrorKind_ERROR_KIND_CANCELED)
	withRedirect.Result.GetPublication().GetDefinitivelyUncommitted().Reason.Redirect = &pb.WriteRedirect{Owner: &pb.Owner{Endpoint: "fixture:9030"}}
	for _, test := range []struct {
		name    string
		op      []string
		reply   proto.Message
		wantErr bool
	}{
		{"Success: selected snapshot at Unix epoch", []string{"snapshot", id}, &pb.InspectSnapshotResponse{Snapshot: fixtureSnapshot(id, "", 0)}, false},
		{"Error: selected snapshot has no commit time", []string{"snapshot", id}, &pb.InspectSnapshotResponse{Snapshot: &pb.SnapshotInfo{Id: id}}, true},
		{"Error: sequence zero names a parent", []string{"snapshot", id}, &pb.InspectSnapshotResponse{Snapshot: fixtureSnapshot(id, "00000000-0000-4000-8000-000000000002", 0)}, true},
		{"Error: non-genesis omits parent", []string{"snapshot", id}, &pb.InspectSnapshotResponse{Snapshot: fixtureSnapshot(id, "", 1)}, true},
		{"Error: head matches both expected IDs but names itself", []string{"check-head", id, id}, &pb.InspectSnapshotResponse{Snapshot: fixtureSnapshot(id, id, 1)}, true},
		{"Error: different snapshot", []string{"snapshot", id}, &pb.InspectSnapshotResponse{Snapshot: fixtureSnapshot("00000000-0000-4000-8000-000000000002", "", 0)}, true},
		{"Success: requested table", []string{"describe", "ns", "x", id}, table("ns", "x"), false},
		{"Success: expected table at selected snapshot", []string{"check-table", "ns", "x", constrained.Table.Uuid, id}, constrained, false},
		{"Error: same name now identifies another table", []string{"check-table", "ns", "x", id, id}, constrained, true},
		{"Error: matching name but no stable identity", []string{"describe", "ns", "x", id}, missingTableID, true},
		{"Error: matching table but no schema", []string{"describe", "ns", "x", id}, missingSchema, true},
		{"Error: distinct column names share a field identity", []string{"describe", "ns", "x", id}, duplicateField, true},
		{"Success: stored constraint", []string{"describe", "ns", "x", id}, constrained, false},
		{"Error: described owner lacks a process identity", []string{"describe", "ns", "x", id}, badTableOwner, true},
		{"Error: constraint without a definition", []string{"describe", "ns", "x", id}, missingDefinition, true},
		{"Error: valid definition names a field absent from the returned schema", []string{"describe", "ns", "x", id}, missingField, true},
		{"Error: different constraints share one identity", []string{"describe", "ns", "x", id}, repeatedConstraint, true},
		{"Success: primary and unique keys with case-distinct names", []string{"describe", "ns", "x", id}, keyPair, false},
		{"Error: different constraint IDs share a name", []string{"describe", "ns", "x", id}, repeatedName, true},
		{"Error: distinct names and IDs but two primary keys", []string{"describe", "ns", "x", id}, twoPrimary, true},
		{"Error: same name in another namespace", []string{"describe", "ns", "x", id}, table("other", "x"), true},
		{"Error: other name in same namespace", []string{"describe", "ns", "x", id}, table("ns", "X"), true},
		{"Success: namespace create and administrator", []string{"access", "ns"}, &pb.InspectAccessResponse{Principal: principal, Create: true, Administrator: true}, false},
		{"Success: table references without read or write", []string{"access", "ns", "x"}, &pb.InspectAccessResponse{Principal: principal, References: true}, false},
		{"Error: access without a caller identity", []string{"access", "ns"}, &pb.InspectAccessResponse{Administrator: true}, true},
		{"Error: unknown table permission", []string{"access", "ns", "x"}, &pb.InspectAccessResponse{Principal: principal, Permission: pb.TablePermission(99)}, true},
		{"Error: namespace carrying a table grant", []string{"access", "ns"}, &pb.InspectAccessResponse{Principal: principal, Restore: true}, true},
		{"Success: owner hint preserves initial epoch and IPv6 spelling", []string{"owner", "ns", "x"}, owner, false},
		{"Error: no owner hint", []string{"owner", "ns", "x"}, &pb.ResolveOwnerResponse{}, true},
		{"Success: exact bracketed endpoint", []string{"check-owner", "ns", "x", id, owner.Owner.ProcessIncarnation, "0", "[::1]:9030"}, owner, false},
		{"Error: equivalent address with different signed spelling", []string{"check-owner", "ns", "x", id, owner.Owner.ProcessIncarnation, "0", "[0:0:0:0:0:0:0:1]:9030"}, owner, true},
		{"Error: endpoint without an incumbent identity", []string{"owner", "ns", "x"}, badProcess, true},
		{"Success: expected generation, process and initial epoch", []string{"check-owner", "ns", "x", id, owner.Owner.ProcessIncarnation, "0"}, owner, false},
		{"Error: another generation", []string{"check-owner", "ns", "x", owner.Owner.ProcessIncarnation, owner.Owner.ProcessIncarnation, "0"}, owner, true},
		{"Error: another incarnation", []string{"check-owner", "ns", "x", id, id, "0"}, owner, true},
		{"Error: same process but different table epoch", []string{"check-owner", "ns", "x", id, owner.Owner.ProcessIncarnation, "1"}, owner, true},
		{"Error: versioned process without a generation", []string{"owner", "ns", "x"}, noGeneration, true},
		{"Success: state without rows", []string{"outcome", "k"}, outcome, false},
		{"Success: expected transaction matches pending receipt", []string{"outcome", "k", fixtureTransaction}, outcome, false},
		{"Success: both transaction and attempt match", []string{"outcome", "k", fixtureTransaction, "1"}, commit, false},
		{"Success: expired payload preserves the completed read", []string{"check-read", "k", fixtureTransaction, "1", id}, expired(complete), false},
		{"Error: read completed at another snapshot", []string{"check-read", "k", fixtureTransaction, "1", owner.Owner.ProcessIncarnation}, complete, true},
		{"Error: publication is not a read at the same snapshot", []string{"check-read", "k", fixtureTransaction, "1", id}, commit, true},
		{"Error: commit at the expected fence snapshot is not a conflict", []string{"check-conflict", "k", fixtureTransaction, "1", id}, commit, true},
		{"Success: expired payload still confirms the exact commit", []string{"check-commit", "k", fixtureTransaction, "1", id, "1"}, expired(commit), false},
		{"Error: unknown response cannot confirm a commit", []string{"check-commit", "k", fixtureTransaction, "1", id, "1"}, unknownEnvelope, true},
		{"Error: unknown committed fields cannot confirm a commit", []string{"check-commit", "k", fixtureTransaction, "1", id, "1"}, unknownCommit, true},
		{"Error: committed snapshot differs", []string{"check-commit", "k", fixtureTransaction, "1", owner.Owner.ProcessIncarnation, "1"}, commit, true},
		{"Error: same snapshot at a different sequence", []string{"check-commit", "k", fixtureTransaction, "1", id, "2"}, commit, true},
		{"Error: another attempt committed", []string{"check-commit", "k", fixtureTransaction, "2", id, "1"}, commit, true},
		{"Error: indeterminate publication confirms no commit", []string{"check-commit", "k", fixtureTransaction, "1", id, "1"},
			publication(&pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Indeterminate{Indeterminate: &pb.Indeterminate{}}}), true},
		{"Error: same transaction but wrong attempt", []string{"outcome", "k", fixtureTransaction, "2"}, commit, true},
		{"Error: same attempt but wrong transaction", []string{"outcome", "k", strings.Repeat("a", 64), "1"}, commit, true},
		{"Error: pending receipt has no allocated attempt", []string{"outcome", "k", fixtureTransaction, "1"}, outcome, true},
		{"Error: valid commit belongs to another transaction", []string{"outcome", "k", strings.Repeat("a", 64)}, commit, true},
		{"Success: commit identifies snapshot", []string{"outcome", "k"}, commit, false},
		{"Error: committed publication identifies the genesis sequence", []string{"outcome", "k"}, genesis, true},
		{"Success: expiry preserves committed outcome", []string{"outcome", "k"}, expired(commit), false},
		{"Error: pending with expired payload", []string{"outcome", "k"}, expired(outcome), true},
		{"Error: noncommit with expired payload", []string{"outcome", "k"}, expired(uncommitted(pb.ErrorKind_ERROR_KIND_CANCELED)), true},
		{"Success: explicit indeterminate stays indeterminate", []string{"outcome", "k"},
			publication(&pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Indeterminate{Indeterminate: &pb.Indeterminate{}}}), false},
		{"Success: known reason for noncommit", []string{"outcome", "k"}, uncommitted(pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED), false},
		{"Success: exact noncommit reason", []string{"check-noncommit", "k", fixtureTransaction, "1", "ERROR_KIND_CANCELED"}, uncommitted(pb.ErrorKind_ERROR_KIND_CANCELED), false},
		{"Error: same attempt but different noncommit reason", []string{"check-noncommit", "k", fixtureTransaction, "1", "ERROR_KIND_CANCELED"}, uncommitted(pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED), true},
		{"Error: indeterminate is not a negative decision", []string{"check-noncommit", "k", fixtureTransaction, "1", "ERROR_KIND_CANCELED"},
			publication(&pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Indeterminate{Indeterminate: &pb.Indeterminate{}}}), true},
		{"Error: noncommit evidence contains a routing hint", []string{"outcome", "k"}, withRedirect, true},
		{"Error: unrecognized noncommit reason", []string{"outcome", "k"}, uncommitted(pb.ErrorKind(99999)), true},
		{"Error: publication without a decision variant", []string{"outcome", "k"}, publication(&pb.PublicationOutcome{}), true},
		{"Error: commit without a terminal attempt", []string{"outcome", "k"}, noAttempt, true},
		{"Error: pending without an identity", []string{"outcome", "k"}, noID, true},
		{"Error: pending with a noncanonical identity", []string{"outcome", "k"}, upperID, true},
		{"Error: committed snapshot is malformed", []string{"outcome", "k"}, badSnapshot, true},
		{"Error: unexpected result batch", []string{"outcome", "k"}, withRows, true},
		{"Error: no state", []string{"outcome", "k"}, &pb.GetTransactionResultResponse{}, true},
	} {
		calls := 0
		conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithUnaryInterceptor(func(_ context.Context, _ string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
				calls++
				switch r := req.(type) {
				case *pb.InspectSnapshotRequest:
					if test.op[0] == "check-head" && r.Snapshot != nil || test.op[0] == "snapshot" && r.GetSnapshot().GetSnapshotId() != id {
						t.Fatal(test.name, r)
					}
				case *pb.DescribeTableRequest:
					if r.GetSnapshot().GetSnapshotId() != id || r.GetTable().GetNamespace() != "ns" || r.GetTable().GetName() != "x" {
						t.Fatal(test.name, r)
					}
				case *pb.GetTransactionResultRequest:
					if !r.GetOutcomeOnly() || r.GetIdempotencyKey() != "k" {
						t.Fatal(test.name, r)
					}
				case *pb.InspectAccessRequest:
					if len(test.op) == 2 && (r.Namespace != "ns" || r.Table != nil) ||
						len(test.op) == 3 && (r.Namespace != "" || r.Table.GetNamespace() != "ns" || r.Table.GetName() != "x") {
						t.Fatal(test.name, r)
					}
				case *pb.ResolveOwnerRequest:
					if r.Table.GetNamespace() != "ns" || r.Table.GetName() != "x" {
						t.Fatal(test.name, r)
					}
				}
				proto.Merge(reply.(proto.Message), test.reply)
				return nil
			}))
		if err != nil {
			t.Fatal(err)
		}
		api, err := client.New(t.Context(), conn)
		if err != nil {
			t.Fatal(err)
		}
		got, err := read(t.Context(), api, test.op, selection, model.Schema{})
		if closeErr := conn.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if calls != 1 || (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && !proto.Equal(got, test.reply) {
			t.Fatal(test.name, calls, got, err)
		}
	}
}

// TestExpectedSchemaInput refuses invalid or oversized expectations without reading a credential or making an RPC.
func TestExpectedSchemaInput(t *testing.T) {
	t.Parallel()
	const id = "00000000-0000-4000-8000-000000000001"
	const field = `fields:{id:1 name:"id" type:{primitive:PRIMITIVE_TYPE_INT64}}`
	for _, test := range []struct{ name, text string }{
		{"Error: response wrapper instead of schema", `schema:{` + field + `}`},
		{"Error: duplicate stable field ID", field + ` fields:{id:1 name:"other" type:{primitive:PRIMITIVE_TYPE_STRING}}`},
		{"Error: otherwise valid expectation exceeds file bound", field + strings.Repeat(" ", 1<<16)},
	} {
		path := filepath.Join(t.TempDir(), "schema.textproto")
		if err := os.WriteFile(path, []byte(test.text), 0600); err != nil {
			t.Fatal(err)
		}
		in := strings.NewReader("unused")
		var out bytes.Buffer
		err := run(t.Context(), []string{"-endpoint", "127.0.0.1:1", "check-schema", "ns", "t", id, id, path}, in, &out, io.Discard)
		if err == nil || in.Len() != len("unused") || out.Len() != 0 {
			t.Fatalf("%s: unread=%d output=%q err=%v", test.name, in.Len(), out.Bytes(), err)
		}
	}
}

// TestQueryLimit distinguishes omitted and zero projection limits and never counts OFFSET as returned rows.
func TestQueryLimit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		limit   *uint64
		rows    int
		wantErr bool
	}{
		{"Success: unlimited", nil, 2, false},
		{"Success: exact positive limit", proto.Uint64(2), 2, false},
		{"Success: zero rows under zero limit", proto.Uint64(0), 0, false},
		{"Error: positive rows under zero limit", proto.Uint64(0), 1, true},
		{"Error: offset cannot add to the limit", proto.Uint64(1), 2, true},
	} {
		reply := exportReply(&pb.Batch{Rows: make([]*pb.Row, test.rows)})
		if err := checkProjectedReply(t.Context(), &pb.QueryPlan{From: inventoryScan(), Limit: test.limit, Offset: 1}, reply); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// inventoryScan supplies a direct table source whose row count the CLI cannot know.
func inventoryScan() *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "ns", Name: "items"}}}}
}

// TestDerivedReplyBounds checks nested cardinality bounds without treating an empty source as an empty global group.
func TestDerivedReplyBounds(t *testing.T) {
	t.Parallel()
	derived := func(q *pb.QueryPlan) *pb.Relation {
		return &pb.Relation{Source: &pb.Relation_Derived{Derived: &pb.DerivedRelation{Alias: "sub", Query: q}}}
	}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	count := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	for _, test := range []struct {
		name         string
		inner, outer *uint64
		offset       uint64
		global       bool
		want         uint64
	}{
		{"Success: nested projections cannot multiply the three input rows", proto.Uint64(3), nil, 1, false, 2},
		{"Success: smaller outer limit wins", proto.Uint64(8), proto.Uint64(2), 1, false, 2},
		{"Success: offset beyond known input cannot wrap", proto.Uint64(3), nil, ^uint64(0), false, 0},
		{"Success: unknown source cannot reduce the outer limit", nil, proto.Uint64(2), 1, false, 2},
		{"Success: global count survives an empty derived source", proto.Uint64(0), nil, 0, true, 1},
	} {
		projections := []*pb.Projection{{Label: "id", Expression: col}}
		inner := &pb.QueryPlan{From: inventoryScan(), Select: projections, Limit: test.inner}
		middle := &pb.QueryPlan{From: derived(inner), Select: projections}
		q := &pb.QueryPlan{From: derived(middle), Select: projections, Offset: test.offset, Limit: test.outer}
		if test.global {
			q.Select = []*pb.Projection{{Label: "n", Expression: count}}
		}
		if n, ok := querybound.Rows(q); !ok || n != test.want {
			t.Errorf("%s: bound %d, known %t; want %d", test.name, n, ok, test.want)
		}
	}
}

// TestJoinedStreamBound checks that CSV output retains permitted pages but never emits a row beyond a join's bound.
func TestJoinedStreamBound(t *testing.T) {
	t.Parallel()
	const input = `query { from { table { table { namespace:"ns" name:"items" } } }
		select { expression { column { field_id:1 } } label:"id" } limit:1 }`
	const equal = `call { function:FUNCTION_EQUAL arguments { column { binding:"L" name:"id" } }
		arguments { column { binding:"R" name:"id" } } }`
	const always = `literal { type { primitive:PRIMITIVE_TYPE_BOOLEAN } boolean:true }`
	const plan = `from { join { kind:%s left { derived { alias:"L" ` + input + ` } }
		right { derived { alias:"R" ` + input + ` } }
		predicate { %s } } }
		select { expression { literal { type { primitive:PRIMITIVE_TYPE_INT64 } integer:7 } } label:"n" }`
	tests := []struct {
		name, kind, predicate string
		rows                  int
		want                  string
		wantErr               bool
	}{
		{"Success: two unmatched rows survive a full join", "JOIN_KIND_FULL", equal, 2, "n\n7\n7\n", false},
		{"Error: third full join page exceeds both singleton inputs", "JOIN_KIND_FULL", equal, 3, "n\n7\n7\n", true},
		{"Error: second full join page cannot survive an always true predicate", "JOIN_KIND_FULL", always, 2, "n\n7\n", true},
		{"Success: one matched pair survives an inner join", "JOIN_KIND_INNER", equal, 1, "n\n7\n", false},
		{"Error: second inner join page exceeds one possible pair", "JOIN_KIND_INNER", equal, 2, "n\n7\n", true},
	}
	for _, test := range tests {
		req, err := readOpenRequest(t.Context(), "2027-01-01T00:00:00Z", "-", strings.NewReader(fmt.Sprintf(plan, test.kind, test.predicate)))
		if err != nil {
			t.Fatal(test.name, err)
		}
		v := req.Plan.Select[0].Expression.GetLiteral()
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: v.Type}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{v}}}}
		var calls int
		recv := selectedStream(t.Context(), req, func() (*pb.ExecuteQueryResponse, error) {
			calls++
			if calls > test.rows {
				return nil, io.EOF
			}
			return &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001",
				Page: &pb.FetchCursorResponse{Batch: b, Page: uint64(calls - 1), Eof: calls == test.rows}}, nil
		})
		var out bytes.Buffer
		err = writeStream(t.Context(), &out, recv, true)
		wantCalls := test.rows
		if !test.wantErr {
			wantCalls++ // Only an accepted terminal page needs the final transport status.
		}
		if (err != nil) != test.wantErr || out.String() != test.want || calls != wantCalls {
			t.Errorf("%s: output=%q receives=%d err=%v", test.name, out.String(), calls, err)
		}
	}
}

// TestNullableKeyStream checks that CSV accepts both possible DISTINCT keys but emits none of a page that
// crosses the remaining row bound, even when its first row would have fit.
func TestNullableKeyStream(t *testing.T) {
	t.Parallel()
	const plan = `from { table { table { namespace:"ns" name:"items" } } } distinct:true
		select { label:"k" expression { call { function:FUNCTION_AND arguments { column { field_id:1 } }
			arguments { literal { type { primitive:PRIMITIVE_TYPE_BOOLEAN } null:{} } } } } }`
	ctx := t.Context()
	req, err := readOpenRequest(ctx, "2027-01-01T00:00:00Z", "-", strings.NewReader(plan))
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	no := &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Boolean{}}}}
	null := &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "k", Type: typ}}}
	for _, test := range []struct {
		name    string
		last    []*pb.Row
		want    string
		wantErr bool
	}{
		{"Success: terminal NULL fills the remaining slot", []*pb.Row{null}, "k\nfalse\n\\N\n", false},
		{"Error: terminal page fits alone but not after FALSE", []*pb.Row{null, no}, "k\nfalse\n", true},
	} {
		pages := [][]*pb.Row{{no}, test.last}
		i := 0
		recv := selectedStream(ctx, req, func() (*pb.ExecuteQueryResponse, error) {
			if i == len(pages) {
				return nil, io.EOF
			}
			batch := &pb.Batch{Schema: schema, Rows: pages[i]}
			i++
			return &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001",
				Page: &pb.FetchCursorResponse{Batch: batch, Page: uint64(i - 1), Eof: i == len(pages)}}, nil
		})
		var out bytes.Buffer
		err := writeStream(ctx, &out, recv, true)
		if (err != nil) != test.wantErr || out.String() != test.want {
			t.Fatalf("%s: output=%q, err=%v", test.name, out.String(), err)
		}
	}
}

// TestLiteralReplyBounds checks literal tuple multiplicity across stream pages and in a retained unary batch.
func TestLiteralReplyBounds(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	v := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 7}}
	for _, test := range []struct {
		name                  string
		from, distinct, field bool
		offset                uint64
		rows                  int
		wantErr               bool
	}{
		{"Success: larger LIMIT does not require extra rows", false, false, false, 0, 1, false},
		{"Error: larger LIMIT does not permit an extra page", false, false, false, 0, 2, true},
		{"Error: one row cannot survive the offset", false, false, false, 1, 1, true},
		{"Success: offset exhausts the input", false, false, false, 1, 0, false},
		{"Error: DISTINCT literal cannot repeat on another page", true, true, false, 0, 2, true},
		{"Error: offset skips the only distinct literal tuple", true, true, false, 1, 1, true},
		{"Success: literal may repeat without DISTINCT", true, false, false, 1, 2, false},
		{"Success: another projected field can distinguish rows", true, true, true, 0, 2, false},
	} {
		plan := &pb.QueryPlan{Limit: proto.Uint64(10), Offset: test.offset, Select: []*pb.Projection{{
			Label: "n", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: v}},
		}}}
		batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: typ}}}}
		if test.from {
			plan.From, plan.Distinct = inventoryScan(), test.distinct
		}
		if test.field {
			col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}
			plan.Select = append(plan.Select, &pb.Projection{Label: "id", Expression: &pb.Expression{Node: &pb.Expression_Column{Column: col}}})
			batch.Schema.Columns = append(batch.Schema.Columns, &pb.ResultColumn{Label: "id", Type: typ})
		}
		for i := range test.rows {
			row := &pb.Row{Values: []*pb.Scalar{v}}
			if test.field {
				row.Values = append(row.Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: int64(i)}})
			}
			batch.Rows = append(batch.Rows, row)
		}
		if err := checkProjectedReply(t.Context(), plan, exportReply(batch)); (err != nil) != test.wantErr {
			t.Errorf("%s: unary: %v", test.name, err)
		}
		i := 0
		recv := selectedStream(t.Context(), &pb.OpenCursorRequest{Plan: plan}, func() (*pb.ExecuteQueryResponse, error) {
			page := &pb.Batch{Schema: batch.Schema}
			if i < test.rows {
				page.Rows = batch.Rows[i : i+1]
			}
			i++
			return &pb.ExecuteQueryResponse{Page: &pb.FetchCursorResponse{Batch: page, Page: uint64(i - 1), Eof: i >= test.rows}}, nil
		})
		for range max(1, test.rows) {
			got, err := recv()
			wantErr := test.wantErr && i == test.rows
			if (err != nil) != wantErr || (got == nil) != wantErr {
				t.Fatalf("%s: stream page %d delivered=%t err=%v", test.name, i, got != nil, err)
			}
		}
	}
}

// TestAggregateReplyBounds distinguishes eliminating input rows from eliminating the global result group.
func TestAggregateReplyBounds(t *testing.T) {
	t.Parallel()
	flag := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	null := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: flag, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	falseValue := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: flag, Value: &pb.Scalar_Boolean{}}}}
	count := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	group := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	nullKey := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: []*pb.Expression{group}}}}
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	for _, test := range []struct {
		name           string
		filter, having *pb.Expression
		key            *pb.Expression
		offset         uint64
		rows           int
		wantErr        bool
	}{
		{"Success: zero input rows still produce a global count", falseValue, nil, nil, 0, 1, false},
		{"Success: empty group inventory", falseValue, nil, group, 0, 0, false},
		{"Error: impossible WHERE cannot produce an explicit group", null, nil, group, 0, 1, true},
		{"Error: impossible HAVING removes even a global count", nil, falseValue, nil, 0, 1, true},
		{"Success: UNKNOWN HAVING permits an empty final batch", nil, null, nil, 0, 0, false},
		{"Error: global count cannot produce two rows", nil, nil, nil, 0, 2, true},
		{"Error: OFFSET skips the only global row", nil, nil, nil, 1, 1, true},
		{"Success: explicit groups can produce multiple counts after OFFSET", nil, nil, group, 1, 2, false},
		{"Success: hidden null test permits two counts", nil, nil, nullKey, 0, 2, false},
		{"Error: hidden null test cannot produce a third count", nil, nil, nullKey, 0, 3, true},
	} {
		plan := &pb.QueryPlan{From: inventoryScan(), Select: []*pb.Projection{{Label: "n", Expression: count}}, Filter: test.filter, Having: test.having}
		plan.Offset = test.offset
		if test.key != nil {
			plan.GroupBy = []*pb.Expression{test.key}
		}
		batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: wide}}}}
		var size int64
		if test.key != nil {
			size = 1
		}
		for range test.rows {
			batch.Rows = append(batch.Rows, &pb.Row{Values: []*pb.Scalar{{Type: wide, Value: &pb.Scalar_Integer{Integer: size}}}})
		}
		page := &pb.ExecuteQueryResponse{Page: &pb.FetchCursorResponse{Batch: batch, Eof: true}}
		got, streamErr := selectedStream(t.Context(), &pb.OpenCursorRequest{Plan: plan},
			func() (*pb.ExecuteQueryResponse, error) { return page, nil })()
		unaryErr := checkProjectedReply(t.Context(), plan, exportReply(batch))
		if (got == nil) != test.wantErr || (streamErr != nil) != test.wantErr || (unaryErr != nil) != test.wantErr {
			t.Errorf("%s: delivered=%t stream=%v unary=%v", test.name, got != nil, streamErr, unaryErr)
		}
	}
}

// TestCountInputAcrossPages checks that disjoint groups share one input budget, not one per column, batch or page.
func TestCountInputAcrossPages(t *testing.T) {
	t.Parallel()
	const plan = `from { derived { alias:"s" query { from { table { table { namespace:"ns" name:"items" } } }
		select { expression { column { field_id:1 } } label:"id" } limit:3 } } }
		group_by { column { binding:"s" name:"id" } }
		select { expression { call { function:FUNCTION_COUNT arguments { column { binding:"s" name:"id" } } } } label:"n" }
		select { expression { call { function:FUNCTION_COUNT distinct:true arguments { column { binding:"s" name:"id" } } } } label:"d" }`
	req, err := readOpenRequest(t.Context(), "2027-01-01T00:00:00Z", "-", strings.NewReader(plan))
	if err != nil {
		t.Fatal(err)
	}
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: wide}, {Label: "d", Type: wide}}}
	tests := []struct {
		name    string
		counts  [][2]int64
		wantErr bool
	}{
		{"Success: overlapping counts need only three input rows", [][2]int64{{2, 1}, {1, 1}}, false},
		{"Error: both groups need two input rows", [][2]int64{{2, 1}, {2, 1}}, true},
		{"Error: even a group of NULLs consumes an input row", [][2]int64{{3, 1}, {0, 0}}, true},
	}
	for _, test := range tests {
		b := &pb.Batch{Schema: schema}
		for _, pair := range test.counts {
			r := &pb.Row{}
			for _, n := range pair {
				r.Values = append(r.Values, &pb.Scalar{Type: wide, Value: &pb.Scalar_Integer{Integer: n}})
			}
			b.Rows = append(b.Rows, r)
		}
		if err := checkProjectedReply(t.Context(), req.Plan, exportReply(b)); (err != nil) != test.wantErr {
			t.Errorf("%s: unary err=%v, wantErr %t", test.name, err, test.wantErr)
		}
		i := 0
		recv := selectedStream(t.Context(), req, func() (*pb.ExecuteQueryResponse, error) {
			row := b.Rows[i]
			i++
			return &pb.ExecuteQueryResponse{Page: &pb.FetchCursorResponse{
				Page: uint64(i - 1), Batch: &pb.Batch{Schema: schema, Rows: []*pb.Row{row}}, Eof: i == len(b.Rows)}}, nil
		})
		for range b.Rows {
			page, err := recv()
			wantErr := test.wantErr && i == len(b.Rows)
			if (err != nil) != wantErr || (page == nil) != wantErr {
				t.Fatalf("%s: page %d delivered=%t err=%v, wantErr %t", test.name, i, page != nil, err, wantErr)
			}
		}
	}
}

// TestImplicitGroupReply checks computed, unprojected and absent grouping evidence in source-backed replies.
func TestImplicitGroupReply(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	value := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 1}}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: value}}
	call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
	}
	count := call(pb.Function_FUNCTION_COUNT)
	computed := call(pb.Function_FUNCTION_COALESCE, count, lit)
	empty := call(pb.Function_FUNCTION_IS_NULL, lit)
	having := call(pb.Function_FUNCTION_IS_NOT_NULL, lit)
	for _, test := range []struct {
		name                             string
		selectExpr, order, having, where *pb.Expression
		rows                             int
		wantErr                          bool
	}{
		{"Error: aggregate inside scalar projection", computed, nil, nil, nil, 2, true},
		{"Error: aggregate only in ordering", lit, computed, nil, nil, 2, true},
		{"Error: HAVING alone creates a global group", lit, nil, having, nil, 2, true},
		{"Success: implicit group survives empty input", lit, count, nil, empty, 1, false},
		{"Error: ordinary projection cannot survive empty input", lit, nil, nil, empty, 1, true},
		{"Success: scalar ordering alone does not create a group", lit, lit, nil, nil, 2, false},
	} {
		q := &pb.QueryPlan{From: inventoryScan(), Select: []*pb.Projection{{Expression: test.selectExpr}}, Having: test.having, Filter: test.where}
		if test.order != nil {
			q.OrderBy = []*pb.Ordering{{Expression: test.order}}
		}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Type: typ}}}}
		for range test.rows {
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{value}})
		}
		if err := checkProjectedReply(t.Context(), q, exportReply(b)); (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestProjectionSchema compares labels and literal types, including literal extrema, in streamed and unary results.
func TestProjectionSchema(t *testing.T) {
	t.Parallel()
	decimal := func(scale uint32) *pb.DataType {
		return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 18, Scale: scale}}}
	}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: decimal(4), Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	plan := &pb.QueryPlan{Select: []*pb.Projection{{Label: "x"}, {Label: ""}, {Label: "X"}, {Label: "x", Expression: lit}}}
	for _, test := range []struct {
		name    string
		labels  []string
		scale   uint32
		wantErr bool
		extreme pb.Function
	}{
		{"Success: duplicate empty and case-distinct positions", []string{"x", "", "X", "x"}, 4, false, 0},
		{"Error: reordered labels", []string{"X", "", "x", "x"}, 4, true, 0},
		{"Error: normalized empty label", []string{"x", "column2", "X", "x"}, 4, true, 0},
		{"Error: omitted duplicate column", []string{"x", "", "X"}, 4, true, 0},
		{"Error: typed NULL decimal returned with another scale", []string{"x", "", "X", "x"}, 2, true, 0},
		{"Success: maximum keeps its literal scale", []string{"x", "", "X", "x"}, 4, false, pb.Function_FUNCTION_MAX},
		{"Error: maximum changed its literal scale", []string{"x", "", "X", "x"}, 2, true, pb.Function_FUNCTION_MAX},
		{"Error: minimum changed its literal scale", []string{"x", "", "X", "x"}, 2, true, pb.Function_FUNCTION_MIN},
	} {
		plan.Select[3].Expression = lit
		if test.extreme != 0 {
			plan.Select[3].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.extreme, Arguments: []*pb.Expression{lit}}}}
		}
		batch := &pb.Batch{Schema: &pb.ResultSchema{}}
		for _, label := range test.labels {
			batch.Schema.Columns = append(batch.Schema.Columns, &pb.ResultColumn{Label: label, Type: decimal(test.scale)})
		}
		stream := &pb.ExecuteQueryResponse{Page: &pb.FetchCursorResponse{Batch: batch, Eof: true}}
		got, streamErr := selectedStream(t.Context(), &pb.OpenCursorRequest{Plan: plan},
			func() (*pb.ExecuteQueryResponse, error) { return stream, nil })()
		unaryErr := checkProjectedReply(t.Context(), plan, exportReply(batch))
		if (streamErr != nil) != test.wantErr || (unaryErr != nil) != test.wantErr || (got == nil) != test.wantErr {
			t.Errorf("%s: stream %v, unary %v, withheld %t", test.name, streamErr, unaryErr, got == nil)
		}
	}
}

// TestProjectionCallTypes checks predicates and COUNT even on empty unary and streamed results. A value-dependent
// result such as MIN is not inferred from its label or treated as a count.
func TestProjectionCallTypes(t *testing.T) {
	t.Parallel()
	flag, wide := pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT64
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	tests := []struct {
		name    string
		fn      pb.Function
		args    []*pb.Expression
		kind    pb.PrimitiveType
		wantErr bool
	}{
		{"Success: null-safe comparison returns Boolean", pb.Function_FUNCTION_IS_DISTINCT_FROM, []*pb.Expression{col, col}, flag, false},
		{"Error: null test returns an integer", pb.Function_FUNCTION_IS_NULL, []*pb.Expression{col}, wide, true},
		{"Error: logical negation returns an integer", pb.Function_FUNCTION_NOT, []*pb.Expression{col}, wide, true},
		{"Success: count star returns INT64", pb.Function_FUNCTION_COUNT, nil, wide, false},
		{"Error: field count returned INT32", pb.Function_FUNCTION_COUNT, []*pb.Expression{col}, pb.PrimitiveType_PRIMITIVE_TYPE_INT32, true},
		{"Success: MIN type depends on its input", pb.Function_FUNCTION_MIN, []*pb.Expression{col}, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, false},
	}
	for _, test := range tests {
		expr := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.fn, Arguments: test.args}}}
		plan := &pb.QueryPlan{Select: []*pb.Projection{{Label: "count", Expression: expr}}}
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}
		batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "count", Type: typ}}}}
		page := &pb.ExecuteQueryResponse{Page: &pb.FetchCursorResponse{Batch: batch, Eof: true}}
		got, streamErr := selectedStream(t.Context(), &pb.OpenCursorRequest{Plan: plan},
			func() (*pb.ExecuteQueryResponse, error) { return page, nil })()
		unaryErr := checkProjectedReply(t.Context(), plan, exportReply(batch))
		if (streamErr != nil) != test.wantErr || (unaryErr != nil) != test.wantErr || (got == nil) != test.wantErr {
			t.Errorf("%s: stream %v, unary %v, withheld %t", test.name, streamErr, unaryErr, got == nil)
		}
	}
}

// TestProjectionCallValues checks projected calls, including negated predicates, on a retained batch and a second page.
// A nullable first column with the same label must not inherit the second column's COUNT or predicate contract.
func TestProjectionCallValues(t *testing.T) {
	t.Parallel()
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	flag := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	minus := &pb.Scalar{Type: wide, Value: &pb.Scalar_Integer{Integer: -1}}
	zero := &pb.Scalar{Type: wide, Value: &pb.Scalar_Integer{}}
	one := &pb.Scalar{Type: wide, Value: &pb.Scalar_Integer{Integer: 1}}
	no := &pb.Scalar{Type: flag, Value: &pb.Scalar_Boolean{}}
	yes := &pb.Scalar{Type: flag, Value: &pb.Scalar_Boolean{Boolean: true}}
	null := func(typ *pb.DataType) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	}
	field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	count := call(pb.Function_FUNCTION_COUNT, field)
	present := call(pb.Function_FUNCTION_IS_NOT_NULL, field)
	disjunction := call(pb.Function_FUNCTION_OR, present, call(pb.Function_FUNCTION_IS_DISTINCT_FROM, field, field))
	lit := func(s *pb.Scalar) *pb.Expression { return &pb.Expression{Node: &pb.Expression_Literal{Literal: s}} }
	absent := call(pb.Function_FUNCTION_LESS, field, lit(null(wide)))
	tests := []struct {
		name        string
		expr        *pb.Expression
		first, last *pb.Scalar
		wantErr     bool
	}{
		{"Success: zero count and negative minimum", count, one, zero, false},
		{"Success: nonempty group may contain only NULL values", call(pb.Function_FUNCTION_COUNT), one, one, false},
		{"Error: grouped count star cannot be zero", call(pb.Function_FUNCTION_COUNT), one, zero, true},
		{"Error: negative count", count, one, minus, true},
		{"Error: NULL count", count, one, null(wide), true},
		{"Success: NULL ordinary comparison", call(pb.Function_FUNCTION_EQUAL, field, field), yes, null(flag), false},
		{"Error: two present literals cannot compare as UNKNOWN", call(pb.Function_FUNCTION_LESS, lit(zero), lit(one)), yes, null(flag), true},
		{"Success: comparison to literal NULL returns UNKNOWN", absent, null(flag), null(flag), false},
		{"Error: negation does not make a comparison to NULL false", call(pb.Function_FUNCTION_NOT, absent), null(flag), no, true},
		{"Success: nullable conjunction may yield UNKNOWN", call(pb.Function_FUNCTION_AND, call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, field, field),
			call(pb.Function_FUNCTION_EQUAL, field, field)), yes, null(flag), false},
		{"Success: total disjunction can return either Boolean", disjunction, no, yes, false},
		{"Error: total disjunction cannot return NULL", disjunction, no, null(flag), true},
		{"Error: negation of a total disjunction cannot return NULL", call(pb.Function_FUNCTION_NOT, disjunction), yes, null(flag), true},
		{"Success: null test across groups", call(pb.Function_FUNCTION_IS_NULL, field), no, yes, false},
		{"Error: NULL null test", call(pb.Function_FUNCTION_IS_NOT_NULL, field), yes, null(flag), true},
		{"Error: NULL null-safe comparison", call(pb.Function_FUNCTION_IS_DISTINCT_FROM, field, field), no, null(flag), true},
		{"Error: negated null test cannot return NULL", call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_IS_NULL, field)), yes, null(flag), true},
		{"Error: twice-negated null-safe comparison cannot return NULL", call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_IS_DISTINCT_FROM, field, field))), no, null(flag), true},
		{"Success: negated ordinary comparison can return NULL", call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_EQUAL, field, field)), no, null(flag), false},
	}
	for _, test := range tests {
		q := &pb.QueryPlan{From: inventoryScan(), GroupBy: []*pb.Expression{field}, Select: []*pb.Projection{
			{Label: "v", Expression: call(pb.Function_FUNCTION_MIN, field)}, {Label: "v", Expression: test.expr},
		}}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "v", Type: wide}, {Label: "v", Type: test.last.Type}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{minus, test.first}}, {Values: []*pb.Scalar{null(wide), test.last}}}}
		err := checkProjectedReply(t.Context(), q, exportReply(b))
		if (err != nil) != test.wantErr {
			t.Errorf("%s: retained err=%v", test.name, err)
		}
		i := 0
		recv := selectedStream(t.Context(), &pb.OpenCursorRequest{Plan: q}, func() (*pb.ExecuteQueryResponse, error) {
			page := &pb.FetchCursorResponse{Batch: &pb.Batch{Schema: b.Schema, Rows: b.Rows[i : i+1]}, Page: uint64(i), Eof: i == 1}
			i++
			return &pb.ExecuteQueryResponse{Page: page}, nil
		})
		for page := range 2 {
			got, err := recv()
			wantErr := page == 1 && test.wantErr
			if (err != nil) != wantErr || (got == nil) != wantErr {
				t.Errorf("%s: page %d delivered=%t err=%v", test.name, page, got != nil, err)
			}
		}
	}
}

// TestCheckQueryReply preserves a pending receipt as an observation but rejects contradictory or malformed rows.
func TestCheckQueryReply(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: typ}}}}
	for _, test := range []struct {
		name    string
		edit    func(*pb.ExecutionResult)
		wantErr bool
	}{
		{"Success: retained typed empty result", nil, false},
		{"Success: identified pending receipt without rows", func(r *pb.ExecutionResult) {
			r.State, r.Results, r.AttemptId = &pb.ExecutionResult_Pending{Pending: &pb.Pending{}}, nil, 0
		}, false},
		{"Success: expired read without rows", func(r *pb.ExecutionResult) { r.Results, r.ResultExpired = nil, true }, false},
		{"Error: unknown fields qualify an expired read", func(r *pb.ExecutionResult) {
			r.Results, r.ResultExpired = nil, true
			r.GetReadComplete().ProtoReflect().SetUnknown([]byte{0x78, 1})
		}, true},
		{"Error: unexpired completed read lacks the requested batch", func(r *pb.ExecutionResult) { r.Results = nil }, true},
		{"Error: valid writer outcome is not a query receipt", func(r *pb.ExecutionResult) {
			commit := &pb.Committed{SnapshotId: r.GetReadComplete().SnapshotId, Sequence: 1}
			r.State = &pb.ExecutionResult_Publication{Publication: &pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Committed{Committed: commit}}}
			r.Results = nil
		}, true},
		{"Error: pending with result data", func(r *pb.ExecutionResult) { r.State = &pb.ExecutionResult_Pending{Pending: &pb.Pending{}} }, true},
		{"Error: malformed result row", func(r *pb.ExecutionResult) { r.Results[0].Rows = []*pb.Row{{}} }, true},
		{"Error: row-free response without identity", func(r *pb.ExecutionResult) { r.Results, r.TransactionId = nil, "" }, true},
	} {
		reply := exportReply(batch.CloneVT())
		if test.edit != nil {
			test.edit(reply.Result)
		}
		if err := checkQueryReply(t.Context(), reply); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestAncestor requires exact parent reads and refuses invalid commit times and contradictory links before continuing.
func TestAncestor(t *testing.T) {
	t.Parallel()
	const head = "00000000-0000-4000-8000-000000000003"
	const parent = "00000000-0000-4000-8000-000000000002"
	const root = "00000000-0000-4000-8000-000000000001"
	invalidTime := fixtureSnapshot(parent, root, 1)
	invalidTime.CommittedAt.Nanos = 1000000000
	for _, test := range []struct {
		name    string
		middle  *pb.SnapshotInfo
		steps   uint64
		wantErr bool
	}{
		{"Success: two exact links", fixtureSnapshot(parent, root, 1), 2, false},
		{"Error: wrong selected snapshot", fixtureSnapshot(root, "", 0), 2, true},
		{"Error: unrepresentable commit time in intermediate link", invalidTime, 2, true},
		{"Error: skipped sequence", fixtureSnapshot(parent, root, 3), 2, true},
		{"Error: link returns to head", fixtureSnapshot(parent, head, 1), 2, true},
		{"Error: terminal link returns to head", fixtureSnapshot(parent, head, 1), 1, true},
	} {
		replies := []*pb.SnapshotInfo{fixtureSnapshot(head, parent, 2), test.middle, fixtureSnapshot(root, "", 0)}
		ids := []string{head, parent, root}
		n := 0
		got, err := ancestor(t.Context(), func(_ context.Context, r *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error) {
			if n >= len(ids) || r.GetSnapshot().GetSnapshotId() != ids[n] {
				t.Fatal(test.name, "unexpected read", r)
			}
			n++
			return &pb.InspectSnapshotResponse{Snapshot: replies[n-1]}, nil
		}, head, test.steps)
		if test.wantErr {
			if err == nil || got != nil || n != 2 {
				t.Fatal(test.name, got, err, n)
			}
		} else if err != nil || got.GetSnapshot().GetId() != root || n != 3 {
			t.Fatal(test.name, got, err, n)
		}
	}
}

// TestAncestryRefusal checks that an impossible depth or canceled snapshot observation returns no link and
// issues no further RPC. A failed RPC keeps its own error even when cancellation is also observed.
func TestAncestryRefusal(t *testing.T) {
	t.Parallel()
	const head = "00000000-0000-4000-8000-000000000002"
	const parent = "00000000-0000-4000-8000-000000000001"
	for _, test := range []struct {
		name            string
		before, during  bool
		steps           uint64
		rpcErr, wantErr error
		calls           int
	}{
		{"Error: sequence one cannot cover two links", false, false, 2, nil, nil, 1},
		{"Error: canceled before inspection", true, false, 0, nil, context.Canceled, 0},
		{"Error: canceled while receiving final link", false, true, 0, nil, context.Canceled, 1},
		{"Error: transport failure during cancellation", false, true, 1, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF, 1},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		if test.before {
			cancel()
		}
		calls := 0
		read := func(context.Context, *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error) {
			calls++
			if test.during {
				cancel()
			}
			if test.rpcErr != nil {
				return nil, test.rpcErr
			}
			return &pb.InspectSnapshotResponse{Snapshot: fixtureSnapshot(head, parent, 1)}, nil
		}
		reply, err := ancestor(ctx, read, head, test.steps)
		cancel()
		if reply != nil || err == nil || test.wantErr != nil && err != test.wantErr || calls != test.calls {
			t.Errorf("%s: reply %v, error %v after %d calls", test.name, reply, err, calls)
		}
	}
}

// TestMetadataPreflight checks that malformed names, outcome keys and impossible expected chains cannot consume
// the credential. Whitespace-only input ends a valid preflight at credential parsing, without opening a connection.
func TestMetadataPreflight(t *testing.T) {
	t.Parallel()
	const head = "00000000-0000-4000-8000-000000000003"
	const parent = "00000000-0000-4000-8000-000000000002"
	for _, test := range []struct {
		name       string
		args       []string
		wantUnread int
	}{
		{"Success: distinct chain reaches credential parsing", []string{"check-lineage", head, parent}, 0},
		{"Error: expected head names itself", []string{"check-head", head, head}, 1},
		{"Error: expected grandparent repeats the head", []string{"check-lineage", head, parent, head}, 1},
		{"Success: exact names and a historical selector reach credential parsing", []string{"describe", "Q 1", "É.t", head}, 0},
		{"Success: table UUID without a snapshot selector", []string{"check-table", "sales", "t", parent}, 0},
		{"Success: exact table and snapshot IDs", []string{"check-table", "sales", "t", parent, head}, 0},
		{"Error: malformed expected table UUID", []string{"check-table", "sales", "t", "invalid", head}, 1},
		{"Error: invalid snapshot for expected table", []string{"check-table", "sales", "t", parent, "invalid"}, 1},
		{"Error: malformed namespace-only access selector", []string{"access", "sales/raw"}, 1},
		{"Error: malformed table access selector", []string{"access", "sales", "t\u0085"}, 1},
		{"Error: malformed historical description namespace", []string{"describe", "sales\n", "t", head}, 1},
		{"Error: invalid UTF-8 owner table", []string{"owner", "sales", "\xff"}, 1},
		{"Success: expected owner at maximum epoch reaches credential parsing", []string{"check-owner", "sales", "t", head, parent, "18446744073709551615"}, 0},
		{"Error: invalid expected generation", []string{"check-owner", "sales", "t", "bad", parent, "1"}, 1},
		{"Error: invalid expected process", []string{"check-owner", "sales", "t", head, "bad", "1"}, 1},
		{"Error: noncanonical epoch", []string{"check-owner", "sales", "t", head, parent, "01"}, 1},
		{"Error: epoch overflow", []string{"check-owner", "sales", "t", head, parent, "18446744073709551616"}, 1},
		{"Error: malformed expected endpoint", []string{"check-owner", "sales", "t", head, parent, "0", "\xff"}, 1},
		{"Error: invalid UTF-8 outcome key", []string{"outcome", "\xff"}, 1},
		{"Error: noncanonical expected transaction", []string{"outcome", "k", strings.ToUpper(fixtureTransaction)}, 1},
		{"Success: expected transaction reaches credential parsing", []string{"outcome", "k", fixtureTransaction}, 0},
		{"Success: complete commit expectation reaches credential parsing", []string{"check-commit", "k", fixtureTransaction, "1", head, "1"}, 0},
		{"Success: known noncommit reason reaches credential parsing", []string{"check-noncommit", "k", fixtureTransaction, "1", "ERROR_KIND_CANCELED"}, 0},
		{"Error: numeric noncommit reason", []string{"check-noncommit", "k", fixtureTransaction, "1", "10"}, 1},
		{"Error: unspecified noncommit reason", []string{"check-noncommit", "k", fixtureTransaction, "1", "ERROR_KIND_UNSPECIFIED"}, 1},
		{"Error: malformed expected read snapshot", []string{"check-read", "k", fixtureTransaction, "1", "invalid"}, 1},
		{"Error: malformed expected conflict snapshot", []string{"check-conflict", "k", fixtureTransaction, "1", "invalid"}, 1},
		{"Error: commit sequence cannot be genesis", []string{"check-commit", "k", fixtureTransaction, "1", head, "0"}, 1},
		{"Error: malformed expected committed snapshot", []string{"check-commit", "k", fixtureTransaction, "1", "invalid", "1"}, 1},
		{"Success: largest expected attempt reaches credential parsing", []string{"outcome", "k", fixtureTransaction, "18446744073709551615"}, 0},
		{"Error: expected attempt is not allocated", []string{"outcome", "k", fixtureTransaction, "0"}, 1},
		{"Error: noncanonical expected attempt", []string{"outcome", "k", fixtureTransaction, "01"}, 1},
		{"Error: expected attempt overflows", []string{"outcome", "k", fixtureTransaction, "18446744073709551616"}, 1},
		{"Success: opaque UTF-8 outcome key is not a catalog name", []string{"outcome", "  démo/a  "}, 0},
	} {
		in := strings.NewReader(" ")
		var out bytes.Buffer
		err := run(t.Context(), append([]string{"-endpoint", "127.0.0.1:1"}, test.args...), in, &out, io.Discard)
		if err == nil || in.Len() != test.wantUnread || out.Len() != 0 {
			t.Errorf("%s: unread bytes %d, output %q, err %v", test.name, in.Len(), out.Bytes(), err)
		}
	}
}

// TestExpectedLineage begins at current, follows only matching links and withholds output on incomplete history.
func TestExpectedLineage(t *testing.T) {
	t.Parallel()
	const head = "00000000-0000-4000-8000-000000000003"
	const parent = "00000000-0000-4000-8000-000000000002"
	const root = "00000000-0000-4000-8000-000000000001"
	for _, test := range []struct {
		name     string
		expected []string
		missing  bool
		calls    int
		wantErr  bool
	}{
		{"Success: current and both exact predecessors", []string{head, parent, root}, false, 3, false},
		{"Error: historical head is not current", []string{parent, root}, false, 1, true},
		{"Error: readable snapshot is not the expected grandparent", []string{head, parent, head}, false, 2, true},
		{"Error: matching pointer to an unreadable final snapshot", []string{head, parent, root}, true, 3, true},
	} {
		calls := 0
		inspect := func(_ context.Context, req *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error) {
			ids := []string{"", parent, root}
			if calls >= len(ids) || req.GetSnapshot().GetSnapshotId() != ids[calls] || calls == 0 && req.Snapshot != nil {
				t.Fatal(test.name, "unexpected selection", req)
			}
			calls++
			if calls == 3 && test.missing {
				return nil, io.ErrUnexpectedEOF
			}
			chain := []*pb.SnapshotInfo{fixtureSnapshot(head, parent, 2), fixtureSnapshot(parent, root, 1), fixtureSnapshot(root, "", 0)}
			return &pb.InspectSnapshotResponse{Snapshot: chain[calls-1]}, nil
		}
		got, err := inspectAncestry(t.Context(), inspect, "", uint64(len(test.expected)-1), test.expected)
		if calls != test.calls || (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && got.GetSnapshot().GetId() != root {
			t.Errorf("%s: %d calls, reply %v, error %v", test.name, calls, got, err)
		}
	}
}

// TestSelectedStream refuses a consistent stream for the wrong snapshot before its first row is exposed.
func TestSelectedStream(t *testing.T) {
	t.Parallel()
	const selected = "00000000-0000-4000-8000-000000000001"
	req := &pb.OpenCursorRequest{Snapshot: &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: selected}}}
	recv := selectedStream(t.Context(), req, func() (*pb.ExecuteQueryResponse, error) {
		return &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000002"}, nil
	})
	if v, err := recv(); v != nil || err == nil {
		t.Fatal("returned an unselected snapshot", v, err)
	}
}

// TestStreamPageLimits checks both inclusive ceilings before any exporter can observe an oversized page.
func TestStreamPageLimits(t *testing.T) {
	t.Parallel()
	reply := &pb.ExecuteQueryResponse{Page: &pb.FetchCursorResponse{Page: 1, Eof: true,
		Batch: &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{{}, {}}}}}
	size := uint64(reply.Page.SizeVT())
	for _, test := range []struct {
		name    string
		rows    uint32
		bytes   uint64
		wantErr bool
	}{
		{"Success: exact fetch envelope and row count", 2, size, false},
		{"Error: one row too many", 1, size, true},
		{"Error: complete reply one byte too large", 2, size - 1, true},
	} {
		req := &pb.OpenCursorRequest{Limits: &pb.PageLimits{Rows: test.rows, Bytes: test.bytes}}
		got, err := selectedStream(t.Context(), req, func() (*pb.ExecuteQueryResponse, error) { return reply, nil })()
		if (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && got != reply {
			t.Fatal(test.name, got, err)
		}
	}
}

// TestStreamQueryLimit checks the plan's total result ceiling across pages, independently of page size and OFFSET.
func TestStreamQueryLimit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		limit   *uint64
		pages   []int
		wantErr bool
	}{
		{"Success: limit omitted", nil, []int{2, 2}, false},
		{"Success: empty terminal page after exact limit", proto.Uint64(2), []int{2, 0}, false},
		{"Success: zero limit with empty result", proto.Uint64(0), []int{0}, false},
		{"Error: zero limit is not unlimited", proto.Uint64(0), []int{1}, true},
		{"Error: individually valid pages exceed total", proto.Uint64(3), []int{2, 2}, true},
	} {
		req := &pb.OpenCursorRequest{Plan: &pb.QueryPlan{From: inventoryScan(), Limit: test.limit, Offset: 7}}
		var i int
		recv := selectedStream(t.Context(), req, func() (*pb.ExecuteQueryResponse, error) {
			rows := make([]*pb.Row, test.pages[i])
			i++
			return &pb.ExecuteQueryResponse{Page: &pb.FetchCursorResponse{Batch: &pb.Batch{Rows: rows}, Eof: i == len(test.pages)}}, nil
		})
		for page := range test.pages {
			got, err := recv()
			wantErr := test.wantErr && page == len(test.pages)-1
			if (err != nil) != wantErr || (got == nil) != wantErr {
				t.Fatalf("%s: page %d, reply %v, error %v", test.name, page, got, err)
			}
		}
	}
}

// TestWriteStream checks snapshot and schema continuity and requires a valid terminal page plus successful status.
func TestWriteStream(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	first := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001", Page: &pb.FetchCursorResponse{Batch: &pb.Batch{
		Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: typ}}},
		Rows:   []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: 7}}}}},
	}}}
	last := first.CloneVT()
	last.Page.Page, last.Page.Eof = 1, true
	changed := last.CloneVT()
	changed.SnapshotId = "00000000-0000-4000-8000-000000000002"
	invalid := first.CloneVT()
	invalid.SnapshotId = "snapshot"
	renamed := last.CloneVT()
	renamed.Page.Batch.Rows = nil
	renamed.Page.Batch.Schema.Columns[0].Label = "different"
	malformed := last.CloneVT()
	malformed.Page.Batch.Rows[0].Values = nil
	empty := first.CloneVT()
	empty.Page.Eof, empty.Page.Batch.Rows = true, nil
	stalled := empty.CloneVT()
	stalled.Page.Eof = false
	tests := []struct {
		name    string
		pages   []*pb.ExecuteQueryResponse
		end     error
		written int
		wantErr bool
	}{
		{"Success: terminal followed by OK", []*pb.ExecuteQueryResponse{first, last}, io.EOF, 2, false},
		{"Success: empty result retains its schema", []*pb.ExecuteQueryResponse{empty}, io.EOF, 1, false},
		{"Error: empty nonterminal page is not progress", []*pb.ExecuteQueryResponse{stalled, last}, io.EOF, 0, true},
		{"Error: early transport EOF", []*pb.ExecuteQueryResponse{first}, io.EOF, 1, true},
		{"Error: final status failed", []*pb.ExecuteQueryResponse{first, last}, io.ErrClosedPipe, 1, true},
		{"Error: extra page after terminal", []*pb.ExecuteQueryResponse{first, last, last}, io.EOF, 1, true},
		{"Error: changed snapshot", []*pb.ExecuteQueryResponse{first, changed}, io.EOF, 1, true},
		{"Error: malformed first snapshot", []*pb.ExecuteQueryResponse{invalid}, io.EOF, 0, true},
		{"Error: new schema on empty terminal page", []*pb.ExecuteQueryResponse{first, renamed}, io.EOF, 1, true},
		{"Error: terminal row contradicts schema", []*pb.ExecuteQueryResponse{first, malformed}, io.EOF, 1, true},
		{"Error: skipped page", []*pb.ExecuteQueryResponse{last}, io.EOF, 0, true},
	}
	for _, test := range tests {
		var out bytes.Buffer
		i := 0
		err := writeStream(t.Context(), &out, func() (*pb.ExecuteQueryResponse, error) {
			if i == len(test.pages) {
				return nil, test.end
			}
			i++
			return test.pages[i-1], nil
		}, false)
		if (err != nil) != test.wantErr || bytes.Count(out.Bytes(), []byte{'\n'}) != test.written {
			t.Fatal(test.name, out.String(), err)
		}
		for i, line := range bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})[:test.written] {
			var page pb.ExecuteQueryResponse
			if err := prototext.Unmarshal(line, &page); err != nil || !proto.Equal(&page, test.pages[i]) {
				t.Fatal(test.name, "wrong page", i, err)
			}
		}
	}
}

// TestStreamExportAdmission checks that the exporter is charged only for recognized pages of the expected snapshot
// and schema, without receiving a final status for an already refused page.
func TestStreamExportAdmission(t *testing.T) {
	t.Parallel()
	first := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001",
		Page: &pb.FetchCursorResponse{Batch: &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{{}}}}}
	last := first.CloneVT()
	last.Page.Page, last.Page.Eof = 1, true
	changed := last.CloneVT()
	changed.Page.Batch.Rows = nil
	changed.Page.Batch.Schema.Columns = []*pb.ResultColumn{{Label: "new", Type: &pb.DataType{
		Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}}}
	invalid := first.CloneVT()
	invalid.SnapshotId = "invalid"
	unknownResponse := first.CloneVT()
	unknownResponse.ProtoReflect().SetUnknown([]byte{0x78, 1})
	unknownPage := last.CloneVT()
	unknownPage.Page.ProtoReflect().SetUnknown([]byte{0x78, 1})
	for _, test := range []struct {
		name        string
		pages       []*pb.ExecuteQueryResponse
		reads, paid int
		wantErr     bool
	}{
		{"Success: both matching pages admitted", []*pb.ExecuteQueryResponse{first, last}, 3, 2, false},
		{"Error: malformed snapshot before exporter setup", []*pb.ExecuteQueryResponse{invalid}, 1, 0, true},
		{"Error: changed schema before exporter charge", []*pb.ExecuteQueryResponse{first, changed}, 2, 1, true},
		{"Error: unknown response before any output", []*pb.ExecuteQueryResponse{unknownResponse}, 1, 0, true},
		{"Error: unknown terminal page before final status", []*pb.ExecuteQueryResponse{first, unknownPage}, 2, 1, true},
	} {
		reads, paid := 0, 0
		err := visitStream(t.Context(), func() (*pb.ExecuteQueryResponse, error) {
			reads++
			if reads > len(test.pages) {
				return nil, io.EOF
			}
			return test.pages[reads-1], nil
		}, func(*pb.Batch) error { paid++; return nil }, func(*pb.ExecuteQueryResponse) error { return nil })
		if (err != nil) != test.wantErr || reads != test.reads || paid != test.paid {
			t.Errorf("%s: reads %d, admitted %d: %v", test.name, reads, paid, err)
		}
	}
}

// TestStreamCanceledBeforeReceive checks that a canceled operator neither resumes receiving nor reports completion.
func TestStreamCanceledBeforeReceive(t *testing.T) {
	t.Parallel()
	page := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001",
		Page: &pb.FetchCursorResponse{Batch: &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{{}}}}}
	for _, test := range []struct {
		name     string
		receives int
		visits   int
		terminal bool
	}{
		{"Error: canceled before the first receive", 0, 0, false},
		{"Error: exporter cancels after accepting a nonterminal page", 1, 1, false},
		{"Error: exporter cancels after accepting the terminal page", 2, 1, true},
	} {
		page.Page.Eof = test.terminal
		ctx, cancel := context.WithCancel(t.Context())
		if test.receives == 0 {
			cancel()
		}
		receives, visits := 0, 0
		err := visitStream(ctx, func() (*pb.ExecuteQueryResponse, error) {
			receives++
			if receives > 1 {
				return nil, io.EOF
			}
			return page, nil
		}, nil, func(*pb.ExecuteQueryResponse) error {
			visits++
			cancel()
			return nil
		})
		cancel()
		if err != context.Canceled || receives != test.receives || visits != test.visits {
			t.Errorf("%s: receives=%d, visits=%d, error=%v", test.name, receives, visits, err)
		}
	}
}

// TestStreamCanceledDuringReceive distinguishes a caller that stopped waiting from a failed RPC or a malformed page.
func TestStreamCanceledDuringReceive(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		recv, want error
	}{
		{"Error: malformed page received after cancellation", nil, context.Canceled},
		{"Error: early end received after cancellation", io.EOF, context.Canceled},
		{"Error: transport failure survives cancellation", io.ErrClosedPipe, io.ErrClosedPipe},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		var out bytes.Buffer
		calls := 0
		err := writeStream(ctx, &out, func() (*pb.ExecuteQueryResponse, error) {
			calls++
			cancel()
			if test.recv != nil {
				return nil, test.recv
			}
			return &pb.ExecuteQueryResponse{}, nil
		}, false)
		cancel()
		if err != test.want || calls != 1 || out.Len() != 0 {
			t.Errorf("%s: receives=%d, output bytes=%d, error=%v", test.name, calls, out.Len(), err)
		}
	}
}

// TestStreamCanceledAtStatus checks that a successful final status cannot release a terminal page to an exporter
// whose caller canceled while waiting for that status.
func TestStreamCanceledAtStatus(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	page := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001",
		Page: &pb.FetchCursorResponse{Eof: true, Batch: &pb.Batch{Schema: &pb.ResultSchema{}}}}
	calls := 0
	var out bytes.Buffer
	err := writeStream(ctx, &out, func() (*pb.ExecuteQueryResponse, error) {
		calls++
		if calls == 1 {
			return page, nil
		}

		cancel()
		return nil, io.EOF
	}, false)
	if calls != 2 || err != context.Canceled || out.Len() != 0 {
		t.Fatalf("after cancellation: receives=%d, output bytes=%d, error=%v", calls, out.Len(), err)
	}
}

// outputWrite lets a stream test cancel its caller during a synchronous destination write.
type outputWrite func([]byte) (int, error)

// Write delegates one write to the test's destination.
func (w outputWrite) Write(p []byte) (int, error) { return w(p) }

// TestStreamOutputCancellation checks that a terminal transport success cannot hide cancellation during stdout
// delivery, while a failed or incomplete write retains its own error. Bytes already accepted cannot be retracted.
func TestStreamOutputCancellation(t *testing.T) {
	t.Parallel()
	page := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001",
		Page: &pb.FetchCursorResponse{Eof: true, Batch: &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{
			{Label: "n", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}},
		}}}}}
	for _, test := range []struct {
		name        string
		short       bool
		fault, want error
	}{
		{"Error: complete write under cancellation", false, nil, context.Canceled},
		{"Error: destination refusal survives cancellation", false, io.ErrClosedPipe, io.ErrClosedPipe},
		{"Error: short write survives cancellation", true, nil, io.ErrShortWrite},
	} {
		for _, parquet := range []bool{false, true} {
			ctx, cancel := context.WithCancel(t.Context())
			calls, writes := 0, 0
			recv := func() (*pb.ExecuteQueryResponse, error) {
				calls++
				if calls == 1 {
					return page, nil
				}
				return nil, io.EOF
			}
			out := outputWrite(func(p []byte) (int, error) {
				writes++
				cancel()
				if test.short || test.fault != nil {
					return 0, test.fault
				}
				return len(p), nil
			})
			var err error
			if parquet {
				err = writeParquetStream(ctx, out, recv)
			} else {
				err = writeStream(ctx, out, recv, true)
			}
			cancel()
			if calls != 2 || writes != 1 || err != test.want {
				t.Errorf("%s (parquet=%v): receives %d, writes %d, error %v", test.name, parquet, calls, writes, err)
			}
		}
	}
}

// TestQueryRequest checks the exact durable command built from a typed plan, and refuses malformed inputs
// without silently stripping unknown or mutation fields. A supplied key and absolute deadline are never replaced.
func TestQueryRequest(t *testing.T) {
	t.Parallel()
	const selectOne = `select { label:"one" expression { literal { type { primitive:PRIMITIVE_TYPE_INT32 } integer:1 } } }`
	const end = "2027-01-01T01:00:00.123456789+01:00"
	tests := []struct {
		name, plan, deadline string
		table, wantErr       bool
	}{
		{"Success: no undeclared dependencies", selectOne, end, false, false},
		{"Success: exact single table declared", `from { table { table { namespace:"test" name:"x" } } } ` + selectOne, end, true, false},
		{"Error: mutation instead of a query", `operations { drop { } }`, end, false, true},
		{"Error: absolute timestamp required", selectOne, "10m", false, true},
		{"Error: file exceeds bound even as whitespace", selectOne + strings.Repeat(" ", 64*1024), end, false, true},
	}
	for _, test := range tests {
		path := filepath.Join(t.TempDir(), "plan.textproto")
		if err := os.WriteFile(path, []byte(test.plan), 0600); err != nil {
			t.Fatal(err)
		}
		got, err := queryRequest(t.Context(), "key", test.deadline, path, nil)
		if test.wantErr {
			if err == nil || got != nil {
				t.Fatalf("%s: command returned for invalid input", test.name)
			}
			in := strings.NewReader("unread-test-credential")
			args := []string{"-endpoint", "127.0.0.1:1", "query", "key", test.deadline, path}
			if err := run(t.Context(), args, in, io.Discard, io.Discard); err == nil || int64(in.Len()) != in.Size() {
				t.Fatalf("%s: invalid local input must fail before consuming stdin", test.name)
			}
			continue
		}
		if err != nil || got.GetVersion() != 1 || got.IdempotencyKey != "key" || got.Deadline.Nanos != 123456789 ||
			got.Deadline.AsTime().UTC().Hour() != 0 || len(got.WriteSet) != 0 || len(got.Operations) != 1 || len(got.Results) != 1 ||
			got.Results[0].Operation != 0 || !proto.Equal(got.Operations[0].GetQuery(), got.Results[0].Query) {
			t.Fatalf("%s: wrong read request: %v", test.name, err)
		}
		if test.table {
			if len(got.ReadSet) != 1 || got.ReadSet[0].Namespace != "test" || got.ReadSet[0].Name != "x" {
				t.Fatalf("%s: incorrect declared source", test.name)
			}
		} else if len(got.ReadSet) != 0 {
			t.Fatalf("%s: source-free query declared a dependency", test.name)
		}
	}
}

// TestJoinedQueryRequest checks that declaration uses exact table names on both sides, not aliases or projection use.
func TestJoinedQueryRequest(t *testing.T) {
	t.Parallel()
	const plan = `from { join { kind: JOIN_KIND_LEFT
	left { table { table { namespace:"sales" name:"lines" } alias:"L" } }
	right { table { table { namespace:"sales" name:"items" } alias:"R" } }
	predicate { call { function:FUNCTION_EQUAL arguments { column { binding:"L" field_id:1 } }
	arguments { column { binding:"R" field_id:1 } } } } } }
	select { expression { column { binding:"L" field_id:1 } } label:"line" }`
	tests := []struct {
		name, text string
		wantErr    bool
	}{
		{"Success: left projection still declares the right table", plan, false},
		{"Success: inner join with the same two sources", strings.Replace(plan, "JOIN_KIND_LEFT", "JOIN_KIND_INNER", 1), false},
		{"Success: two aliases of one table declare it once", strings.Replace(plan, `name:"items"`, `name:"lines"`, 1), false},
		{"Error: repeated self join alias", strings.NewReplacer(`name:"items"`, `name:"lines"`, `alias:"R"`, `alias:"L"`).Replace(plan), true},
		{"Success: full join still declares both sources", strings.Replace(plan, "JOIN_KIND_LEFT", "JOIN_KIND_FULL", 1), false},
	}
	for _, test := range tests {
		req, err := queryRequest(t.Context(), "k", "2027-01-01T00:00:00Z", "-", strings.NewReader(test.text))
		if test.wantErr {
			if err == nil || req != nil {
				t.Fatal(test.name, req, err)
			}
			continue
		}
		want := []*pb.TableIdentifier{{Namespace: "sales", Name: "lines"}}
		if strings.Contains(test.text, `name:"items"`) {
			want = append(want, &pb.TableIdentifier{Namespace: "sales", Name: "items"})
		}
		if err != nil || !slices.EqualFunc(req.GetReadSet(), want, func(a, b *pb.TableIdentifier) bool { return a.EqualVT(b) }) || len(req.WriteSet) != 0 ||
			!proto.Equal(req.Operations[0].GetQuery(), req.Results[0].Query) {
			t.Fatal(test.name, req, err)
		}
	}
}

// TestPlanStream verifies the exact plan size boundary and that endpoint credentials never become plan input.
func TestPlanStream(t *testing.T) {
	t.Parallel()
	const plan = `select { label:"one" expression { literal { type { primitive:PRIMITIVE_TYPE_INT32 } integer:1 } } }`
	const end = "2027-01-01T00:00:00Z"
	const max = 64 * 1024
	tests := []struct {
		name, text string
		unread     int
		wantErr    bool
	}{
		{"Success: exactly at limit", plan + strings.Repeat(" ", max-len(plan)), 0, false},
		{"Error: overflow stops after one excess byte", plan + strings.Repeat(" ", max+4-len(plan)), 3, true},
		{"Error: unknown plan field", `not_a_query: true`, 0, true},
	}
	for _, test := range tests {
		in := strings.NewReader(test.text)
		req, err := queryRequest(t.Context(), "piped", end, "-", in)
		if (err != nil) != test.wantErr || (req == nil) != test.wantErr || in.Len() != test.unread {
			t.Fatalf("%s: unexpected request, error or remaining input: %v, %d", test.name, err, in.Len())
		}
	}
	in := strings.NewReader("unread")
	args := []string{"-endpoint", "127.0.0.1:1", "query", "key", end, "-"}
	if err := run(t.Context(), args, in, io.Discard, io.Discard); err == nil || in.Len() != 6 {
		t.Fatal("endpoint mode consumed credential or accepted a piped plan")
	}
}

// inputRead scripts one synchronous read of the operator's stdin.
type inputRead func([]byte) (int, error)

// Read delegates to the controlled input step.
func (r inputRead) Read(p []byte) (int, error) { return r(p) }

// TestCommandInputCancellation checks that a canceled operator consumes no more stdin and delivers no plan or token.
func TestCommandInputCancellation(t *testing.T) {
	t.Parallel()
	for _, read := range []func(context.Context, io.Reader) (string, error){
		bearer,
		func(ctx context.Context, in io.Reader) (string, error) {
			b, err := readPlan(ctx, "-", in)
			return string(b), err
		},
	} {
		for _, test := range []struct {
			name   string
			before bool
			end    error
			calls  int
		}{
			{"Error: canceled before the first read", true, nil, 0},
			{"Error: canceled during a nonterminal read", false, nil, 1},
			{"Error: canceled as the last bytes arrive", false, io.EOF, 1},
		} {
			ctx, cancel := context.WithCancel(t.Context())
			if test.before {
				cancel()
			}
			calls := 0
			got, err := read(ctx, inputRead(func(p []byte) (int, error) {
				calls++
				cancel()
				if calls > 1 {
					return 0, io.EOF
				}
				return copy(p, "fixture"), test.end
			}))
			cancel()
			if got != "" || err != context.Canceled || calls != test.calls {
				t.Fatalf("%s: returned input=%t, calls=%d, error=%v", test.name, got != "", calls, err)
			}
		}
	}
}

// TestBearer checks the stdin bound including the optional terminator. A suffix beyond the overflow probe stays unread.
func TestBearer(t *testing.T) {
	t.Parallel()
	maximum := strings.Repeat("x", 16*sizes.KiB)
	tests := []struct {
		name, input, want, unread string
		wantErr                   bool
	}{
		{"Success: token without terminator", "a.b-c", "a.b-c", "", false},
		{"Success: maximum token with CRLF", maximum + "\r\n", maximum, "", false},
		{"Error: data after maximum CRLF token", maximum + "\r\n!remaining", "", "remaining", true},
		{"Error: missing token", "", "", "", true},
		{"Error: overlong token", maximum + "a", "", "", true},
		{"Error: second line", "first\nsecond\n", "", "", true},
		{"Error: not a bearer value", "Bearer value", "", "", true},
		{"Error: embedded control byte", "a\x00b", "", "", true},
		{"Error: bare carriage return", "abc\r", "", "", true},
	}
	for _, test := range tests {
		in := bytes.NewBufferString(test.input)
		got, err := bearer(t.Context(), in)
		if got != test.want || (err != nil) != test.wantErr || in.String() != test.unread {
			t.Errorf("%s: unexpected token, error or unread suffix (%d bytes left)", test.name, in.Len())
		}
	}
}
