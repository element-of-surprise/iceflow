package catalog_test

import (
	"bytes"
	"testing"
	"time"
	"uuid"

	ice "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestProtectedDeleteCapture selects a DELETE between an earlier query and a later mutation, reading two related
// empty native tables, not a third ungranted table, from one pin.
// Dropping the FK and revoking the child's grant in the next catalog must refuse the historical read, but not a
// capture at the new head where the child is no longer a dependency.
func TestProtectedDeleteCapture(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	var list bytes.Buffer
	seq := int64(1)
	if err := ice.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	items, _ := seedManifestTable(t, e, e.tables.Items, list.Bytes())
	orders, _ := seedManifestTable(t, e, e.tables.OrdersV1, list.Bytes())
	unrelated := items
	unrelated.Table, unrelated.TableID = "unrelated", model.TableID(uuid.New())
	unrelated, _ = seedManifestTable(t, e, unrelated, list.Bytes())
	u := ggTable(e, unrelated)
	i, o := ggTable(e, items), ggTable(e, orders)
	target, check := i, o
	first, second := items, orders
	if first.TableID.Compare(second.TableID) > 0 {
		target, check, first, second = o, i, orders, items
	}
	pin := e.cursor(2, first.TableID, second.TableID)
	read := &pb.Grant{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}
	target.Acl, check.Acl = []*pb.Grant{read}, []*pb.Grant{read}
	key := ckPK(uuid.New().String(), "target_pk", 1)
	target.Constraints = []*pb.Constraint{key}
	check.Constraints = []*pb.Constraint{ckFK(uuid.New().String(), "child_fk", first.TableID, key.Id, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT)}
	ptr := e.publish(e.fb.clock.Now(), i, o, u)
	e.fb.seed(ptr.Rel, ptr.Raw)
	pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[3])
	e.access.use(ckAccess(t, e.access))
	p := attachTableResolver(t, e)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	outer := ptProtect(t, p, pin, 4, 1)
	store := e.fb.client(crClient, 1)
	m, err := tableio.New(ctx, tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 4), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	name := model.NewTableName(first.Namespace, first.Table)
	query := rtQuery(t, pin.Principal, pin.Deadline).Command()
	req, err := model.FreezeRequest(ctx, pin.Principal, &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "capture",
		Deadline: timestamppb.New(pin.Deadline), WriteSet: []*pb.TableIdentifier{ccIdent(name)},
		Operations: []*pb.Operation{query.Request().Wire().Operations[0], ccDelete(name), ccDelete(name)}})
	if err != nil {
		t.Fatal(err)
	}
	a := integrity.DeleteCaptureArgs{Store: p.s, Tables: m, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second,
		Bytes: first.Metadata.Size + second.Metadata.Size + 2*int64(list.Len()), Request: req, Operation: 1,
		Snapshot: pin.Snapshot, Limits: integrity.DeleteSelectionLimits{Tables: 3, Definitions: 2, Participants: 2, InputRows: 1}}
	all, live := ptRegistrations(t, e)
	revision := ptRevision(t, e)
	unknown := a
	unknown.Snapshot = model.SnapshotID(uuid.New())
	for _, test := range []struct {
		name string
		edit func(*integrity.DeleteCaptureArgs)
	}{
		{"Error: invalid discovery bounds", func(a *integrity.DeleteCaptureArgs) { a.Limits.TableDepth = -1 }},
		{"Error: operation outside the frozen request", func(a *integrity.DeleteCaptureArgs) { a.Operation = 3 }},
		{"Error: selected query", func(a *integrity.DeleteCaptureArgs) { a.Operation = 0 }},
		{"Error: selected DELETE after another mutation", func(a *integrity.DeleteCaptureArgs) { a.Operation = 2 }},
	} {
		bad := unknown
		test.edit(&bad)
		mark, calls := len(e.fb.events()), len(e.access.calls())
		got, err := integrity.CaptureRequestDelete(ctx, bad)
		if got != nil || rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" ||
			len(e.fb.events()) != mark || len(e.access.calls()) != calls {
			t.Fatalf("%s: malformed capture reached authentication or ancestry: %v", test.name, err)
		}
	}
	tests := []struct {
		name       string
		credential auth.Credential
		want       pb.ErrorKind
	}{
		{"Error: unrecognized credential before ancestry", auth.Credential{}, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED},
		{"Error: another principal's valid credential before ancestry", e.access.credential(newTestPrincipal()), pb.ErrorKind_ERROR_KIND_UNAUTHORIZED},
	}
	for _, test := range tests {
		bad := unknown
		bad.Credential = test.credential
		mark := len(e.fb.events())
		if got, err := integrity.CaptureRequestDelete(ctx, bad); got != nil || errors.Details(err).GetKind() != test.want ||
			len(e.fb.events()) != mark {
			t.Fatalf("%s: wrong refusal or catalog I/O: %v", test.name, err)
		}
	}
	readsBefore, accessBefore := crGets(e), len(e.access.calls())
	if partial, err := integrity.CaptureRequestDelete(ctx, unknown); partial != nil ||
		rcCheckErr(err, true, errors.TypeNotFound, rcPermanent) != "" {
		t.Fatalf("uncommitted snapshot reached capture: %v", err)
	}
	calls := e.access.calls()[accessBefore:]
	if ptRevision(t, e) != revision || crGets(e) != readsBefore || len(calls) != 1 || calls[0].Op != "authenticate" ||
		calls[0].Err != nil || calls[0].Principal != pin.Principal {
		t.Fatal("unknown ancestor triggered registration, payload reads or a table grant check")
	}
	ioBefore := len(e.fb.events())
	if partial, err := integrity.PreviewProtectedDelete(ctx, a, nil, nil); partial != nil ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || len(e.fb.events()) != ioBefore {
		t.Fatalf("missing preview resources should fail before catalog I/O: %v", err)
	}
	got, err := integrity.CaptureRequestDelete(ctx, a)
	if err != nil || len(got) != 2 {
		t.Fatalf("capture target and check-only child: %d tables, %v", len(got), err)
	}
	for _, tb := range []testBinding{first, second} {
		c := got[tb.TableID]
		if c.Image.Table.GetID() != tb.TableID || c.Image.Table.GetMetadata() != tb.Metadata ||
			len(c.Image.Objects) != 2 || c.Rows.Batch.Wire() == nil || c.Rows.Batch.NumRows() != 0 {
			t.Fatalf("incomplete or substituted empty table %s", tb.TableID)
		}
	}
	if count, n := ptRegistrations(t, e); count != all || n != live || ptRevision(t, e) <= revision {
		t.Fatalf("successful capture: registrations (%d,%d), started with (%d,%d)", count, n, all, live)
	}
	check.Acl, check.Constraints = nil, nil
	ptr = e.publish(e.fb.clock.Now(), i, o, u)
	e.fb.seed(ptr.Rel, ptr.Raw)
	mark, reads := len(e.access.calls()), crGets(e)
	revision = ptRevision(t, e)
	got, err = integrity.CaptureRequestDelete(ctx, a)
	if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
		t.Fatalf("check-only revocation returned %d tables, %v", len(got), err)
	}
	var allowed, denied bool
	for _, call := range e.access.calls()[mark:] {
		if call.Op != "read" || len(call.Sources) != 1 || call.Current.GetID().String() != e.ids[4] {
			continue
		}
		if call.Sources[0] == first.TableID && call.Err == nil {
			allowed = true
		}
		if allowed && call.Sources[0] == second.TableID && call.Err != nil {
			denied = true
		}
	}
	if !denied {
		t.Fatal("expected current grant checks allowing the target before refusing the check-only child")
	}
	if crGets(e) != reads {
		t.Fatal("warm repeat fetched additional payloads through the cache")
	}
	if count, n := ptRegistrations(t, e); count != all || n != live || ptRevision(t, e) <= revision {
		t.Fatalf("expected durable target reads with no registration left on refusal: (%d,%d)", count, n)
	}
	if err := outer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[4])
	pin.Sources = immutable.NewSlice([]model.TableID{first.TableID})
	head := ptProtect(t, p, pin, 4, 1)
	a.Snapshot = pin.Snapshot
	got, err = integrity.CaptureRequestDelete(ctx, a)
	captured := got[first.TableID]
	if err != nil || len(got) != 1 || captured.Image.Table.GetID() != first.TableID {
		t.Fatalf("capture after FK removal should read only the target: %d tables, %v", len(got), err)
	}
	if err := head.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
