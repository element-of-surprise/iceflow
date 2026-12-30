package catalog_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/client"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/transport"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// metadataTLS creates a loopback server identity and a client trusting only this test's fresh certificate.
func metadataTLS(t *testing.T) (server, client *tls.Config) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}},
		&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
}

// TestMetadataRPC reads the signed head, its historical parent and principal-filtered table names with the public Go
// client over TLS. It then looks up the durable receipt of a read completed by a separate fixture-backed Store.
// Two tenants with the same subject exchange WRITE and REFERENCES. Only the current writer receives the routing hint;
// each access inspection must independently read the head and report the caller's own grant.
// The GET-only application never reads its result payload or table files, and an unknown selector field reaches no GET.
func TestMetadataRPC(t *testing.T) {
	t.Parallel()
	e, pub, _ := signedMetadata(t)
	sigs, err := signature.New(t.Context(), immutable.NewSlice([]ed25519.PublicKey{pub}))
	if err != nil {
		t.Fatal(err)
	}
	admin := newTestPrincipal()
	app, err := service.NewMetadataFrontend(t.Context(), service.MetadataFrontendArgs{
		Metadata:      catalog.MetadataArgs{Scope: e.scope, Clock: rcClock, Signatures: sigs, Get: e.fb.client("rpc-metadata", 1).Get},
		Authenticator: e.access, Administrators: immutable.NewSlice([]model.Principal{admin}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, api := loopbackAPI(t, app)
	as := func(p model.Principal) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+e.access.credential(p).Token)
	}
	snapshot, err := api.InspectSnapshot(as(admin), &pb.InspectSnapshotRequest{})
	if err != nil || snapshot.GetSnapshot().GetId() != e.ids[1] {
		t.Fatalf("current snapshot: %v, %v", snapshot, err)
	}
	snapshot, err = api.InspectSnapshot(as(admin), &pb.InspectSnapshotRequest{Snapshot: &pb.SnapshotSelection{
		Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: e.ids[0]}}})
	if err != nil || snapshot.GetSnapshot().GetId() != e.ids[0] {
		t.Fatalf("genesis snapshot: %v, %v", snapshot, err)
	}
	selection := &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_Current{Current: true}}
	selection.ProtoReflect().SetUnknown([]byte{0x18, 0x01})
	reads := ggSentBy(e, "rpc-metadata", fakeGet)
	snapshot, err = api.InspectSnapshot(as(admin), &pb.InspectSnapshotRequest{Snapshot: selection})
	if snapshot != nil || fakeTypeOf(err) != errors.TypeInvalidArgument || ggSentBy(e, "rpc-metadata", fakeGet) != reads {
		t.Fatal("unknown selection field should fail without a catalog read", snapshot, err)
	}
	req := &pb.ListTablesRequest{Namespace: e.tables.Items.Namespace}
	rows, err := api.ListTables(as(admin), req)
	if err != nil || len(rows.GetTables()) != 1 || rows.GetTables()[0].GetUuid() != e.tables.Items.TableID.String() {
		t.Fatalf("administrator table list: %v, %v", rows, err)
	}
	rows, err = api.ListTables(as(newTestPrincipal()), req)
	if err != nil || len(rows.GetTables()) != 0 {
		t.Fatalf("ungranted table list: %v, %v", rows, err)
	}
	t.Logf("InspectSnapshot returned committed sequence 1 and its genesis parent; ListTables returned %s to the administrator only", e.tables.Items.Table)
	writer, _, _ := cursorProvider(t, e, 8)
	call := ptDurable(t, e, rcProcess{s: writer})
	principal := call.Command.Principal()
	key := &pb.GetTransactionResultRequest{IdempotencyKey: call.Command.Key(), OutcomeOnly: true}
	before, err := api.GetTransactionResult(as(principal), key)
	if err != nil || before.GetResult().GetPending() == nil || before.Result.GetAttemptId() != 0 {
		t.Fatalf("before pin: %v, %v", before, err)
	}
	pin, err := writer.Pin(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	done, err := writer.CompleteRead(ctx, catalog.CompleteReadArgs{Pin: pin, Command: call.Command, Identity: *call.Identity, Result: pcResult(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	now := e.fb.clock.Now()
	cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(principal, cmd.Kind())
	id, err := writer.Identify(ctx, catalog.IdentityArgs{Command: cmd, Credential: call.Credential, Deadline: now.Add(5 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := writer.Reserve(ctx, catalog.ReserveArgs{Identity: id, Command: cmd, Credential: call.Credential, Deadline: id.Deadline})
	if err != nil {
		t.Fatal(err)
	}
	pubKey := &pb.GetTransactionResultRequest{IdempotencyKey: cmd.Key(), OutcomeOnly: true}
	if got, err := api.GetTransactionResult(as(principal), pubKey); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("GET-only service resolved a held ticket: %v, %v", got, err)
	}
	if err := writer.ReleaseReservation(ctx, ticket); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	refused, err := api.GetTransactionResult(as(principal), pubKey)
	if err != nil || refused.GetResult().GetTransactionId() != string(id.Transaction) || refused.GetResult().GetAttemptId() != uint64(ticket.Attempt) ||
		refused.GetResult().GetPublication().GetDefinitivelyUncommitted().GetReason().GetKind() != pb.ErrorKind_ERROR_KIND_CANCELED {
		t.Fatalf("failed publication admission: %v, %v", refused, err)
	}
	out, err := api.GetTransactionResult(as(principal), key)
	result := out.GetResult()
	if err != nil || result.GetReadComplete().GetSnapshotId() != done.State.ReadComplete().Snapshot.String() ||
		result.GetTransactionId() != string(done.Transaction) || result.GetAttemptId() != uint64(done.Attempt) || len(result.GetResults()) != 0 {
		t.Fatalf("completed outcome: %v, %v", out, err)
	}
	if got, err := api.GetTransactionResult(as(admin), key); got != nil || fakeTypeOf(err) != errors.TypeNotFound {
		t.Fatalf("same key under different principal: %v, %v", got, err)
	}
	key.OutcomeOnly = false
	if got, err := api.GetTransactionResult(as(principal), key); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("row replay on catalog-only service: %v, %v", got, err)
	}
	table := ggTable(e, e.tables.Items)
	route := &pb.ResolveOwnerRequest{Table: table.Table}
	peer := principal
	peer.TenantID = newTestPrincipal().TenantID
	callers := []model.Principal{principal, peer}
	contexts := []context.Context{as(principal), as(peer)}
	pointer := e.fb.name(currentRel)
	headReads := func() int {
		return len(e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "rpc-metadata" && r.Op == fakeGet && r.Name == pointer
		}))
	}
	for writer := range callers {
		table.Acl = []*pb.Grant{{Principal: testPBPrincipal(callers[writer]), Permission: pb.TablePermission_TABLE_PERMISSION_WRITE}}
		table.ReferenceGrants = []*pb.Principal{testPBPrincipal(callers[1-writer])}
		head := e.publish(e.fb.clock.Now(), table)
		e.fb.seed(head.Rel, head.Raw)
		for i, caller := range contexts {
			before := headReads()
			got, err := api.ResolveOwner(caller, route)
			if headReads() <= before {
				t.Fatal("owner lookup did not read the current pointer")
			}
			want := &pb.InspectAccessResponse{Principal: testPBPrincipal(callers[i]), References: i != writer}
			if i == writer {
				want.Permission = pb.TablePermission_TABLE_PERMISSION_WRITE
				if err != nil || !table.Owner.EqualVT(got.GetOwner()) {
					t.Fatalf("write-only caller got wrong route: %v, %v", got, err)
				}
			} else if got != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatalf("revoked caller retained route: %v, %v", got, err)
			}
			before = headReads()
			access, err := api.InspectAccess(caller, &pb.InspectAccessRequest{Table: table.Table})
			if err != nil || !want.EqualVT(access) || headReads() <= before {
				t.Fatalf("expected fresh access %v, got %v: %v", want, access, err)
			}
		}
	}
	tablePrefix := e.fb.name("tables") + "/"
	if requests := e.fb.journal(fakeSent, func(r fakeRequest) bool {
		return r.Client == "rpc-metadata" && (r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb") || strings.HasPrefix(r.Name, tablePrefix))
	}); len(requests) != 0 {
		t.Fatalf("GET-only receipt crossed its data boundary: %v", requests)
	}
	t.Logf("GetTransactionResult returned pending then read_complete for the owner's key; another principal received NotFound and no result rows were fetched.")
}

// loopbackAPI serves app over TLS with its authenticator and joins the client, application and server at cleanup.
func loopbackAPI(t *testing.T, app *service.Application) (context.Context, *client.Iceflow) {
	t.Helper()
	ctx, api, _, _ := loopbackEndpoint(t, app)
	return ctx, api
}

// loopbackEndpoint also returns the public address and its DER trust certificate for standalone client probes.
func loopbackEndpoint(t *testing.T, app *service.Application) (context.Context, *client.Iceflow, string, []byte) {
	t.Helper()
	st, ct := metadataTLS(t)
	server, err := transport.New(t.Context(), transport.NewArgs{Application: app, Authenticator: app.Authenticator(),
		TLS: st, PublicEndpoint: "127.0.0.1:0", AdminEndpoint: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 15*time.Second)
	t.Cleanup(cancel)
	var g sync.Group
	g.Go(ctx, func(ctx context.Context) error { return server.Serve(ctx) })
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		if err := errors.Join(server.StopAdmission(cleanup), app.Shutdown(cleanup), server.Close(cleanup), g.Wait(cleanup)); err != nil {
			t.Error(err)
		}
	})
	addr, err := server.PublicAddress(ctx)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(ct)), grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	api, err := client.New(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, api, addr, st.Certificates[0].Certificate[0]
}
