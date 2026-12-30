//go:build iceflow_daemon_smoke

package catalog_test

import (
	"bytes"
	"crypto/ed25519"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/prototext"
)

// TestCatalogCLIHead checks the public outcome wire shape and the default refusal against the same
// fixture-installed, unacknowledged pointer, including exact attempt, snapshot and sequence expectations.
// Neither reader may request a result payload or submit a mutation.
func TestCatalogCLIHead(t *testing.T) {
	t.Parallel()
	bin := buildReadCLI(t)
	w := ocAdmit(t)
	w.plant(func(_ *storage.StatusRecord, a *storage.AttemptStatus) {
		a.Phase, a.MayPublish, a.Capability = storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING, true, w.capability()
	})
	w.publish()
	token := w.e.access.credential(w.principal).Token
	other := w.e.access.credential(newTestPrincipal()).Token
	get := w.e.fb.client("cli-head", 1).Get
	attempt := strconv.FormatUint(uint64(w.n), 10)
	seq := w.snapshotRef().Sequence
	tests := []struct {
		name, token, diagnostic string
		operation               []string
		opt, wantErr            bool
	}{
		{"Error: default frontend refuses unacknowledged commit", token, "outcome not established", []string{"outcome", w.cmd.Key()}, false, true},
		{"Success: explicit observer projects installed commit", token, "", []string{"outcome", w.cmd.Key(), string(w.tx)}, true, false},
		{"Error: another transaction was expected", token, "does not match the expected transaction", []string{"outcome", w.cmd.Key(), strings.Repeat("0", 64)}, true, true},
		{"Error: another principal knowing the transaction cannot read installed commit", other, "NotFound", []string{"outcome", w.cmd.Key(), string(w.tx)}, true, true},
		{"Success: exact publication matches installed pointer", token, "",
			[]string{"check-commit", w.cmd.Key(), string(w.tx), attempt, w.snapshotID(), strconv.FormatUint(seq, 10)}, true, false},
		{"Error: installed publication does not match expected sequence", token, "did not confirm the expected committed snapshot",
			[]string{"check-commit", w.cmd.Key(), string(w.tx), attempt, w.snapshotID(), strconv.FormatUint(seq+1, 10)}, true, true},
	}
	for _, test := range tests {
		app, err := service.NewMetadataFrontend(t.Context(), service.MetadataFrontendArgs{Authenticator: w.e.access,
			Metadata: catalog.MetadataArgs{Scope: w.e.scope, Clock: rcClock, Signatures: w.e.sigs, ObserveHeadCommit: test.opt,
				Get: get}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, _, addr, der := loopbackEndpoint(t, app)
		cmd := exec.CommandContext(ctx, bin, append([]string{"-endpoint", addr, "-ca", cliTrust(t, der)}, test.operation...)...)
		cmd.Stdin = strings.NewReader(test.token + "\n")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err = cmd.Run()
		if (err != nil) != test.wantErr || strings.Contains(stderr.String(), test.token) || strings.Contains(stdout.String(), test.token) {
			t.Fatalf("%s: wrong exit or credential disclosure", test.name)
		}
		if test.wantErr {
			if !strings.Contains(stderr.String(), test.diagnostic) || stdout.Len() != 0 {
				t.Fatalf("%s: refusal emitted data or no diagnostic", test.name)
			}
			continue
		}
		var reply pb.GetTransactionResultResponse
		if err := prototext.Unmarshal(stdout.Bytes(), &reply); err != nil {
			t.Fatal(err)
		}
		got := reply.GetResult()
		commit := got.GetPublication().GetCommitted()
		if got.GetTransactionId() != string(w.tx) || got.GetAttemptId() != uint64(w.n) || len(got.GetResults()) != 0 ||
			commit.GetSnapshotId() != w.snapshotID() || commit.GetSequence() != w.snapshotRef().Sequence {
			t.Fatalf("%s: unexpected receipt: %v", test.name, got)
		}
	}
	if n := len(w.e.fb.journal(fakeSent, func(r fakeRequest) bool {
		return r.Client == "cli-head" && (r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb"))
	})); n != 0 {
		t.Fatalf("outcome clients made %d unexpected storage requests", n)
	}
}

// TestCatalogCLINoncommit checks a fenced attempt through the standalone client and a GET-only TLS frontend.
// A temporary lookup failure is not proof of a saved TemporaryUnavailable reason. Only a fresh successful lookup
// may return the matching receipt; no lookup may fetch results or mutate storage.
func TestCatalogCLINoncommit(t *testing.T) {
	t.Parallel()
	bin := buildReadCLI(t)
	w := ocFenceUncommitted(ocAdmit(t))
	app, err := service.NewMetadataFrontend(t.Context(), service.MetadataFrontendArgs{Authenticator: w.e.access,
		Metadata: catalog.MetadataArgs{Scope: w.e.scope, Clock: rcClock, Signatures: w.e.sigs, Get: w.e.fb.client("cli-negative", 1).Get}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, _, addr, der := loopbackEndpoint(t, app)
	ca, token := cliTrust(t, der), w.e.access.credential(w.principal).Token
	statusGET := w.e.fb.on(fakeGet, rtTxRel(w.tx, "status.pb"))
	for _, test := range []struct {
		name       string
		reason     pb.ErrorKind
		loseReply  bool
		diagnostic string
	}{
		{"Success: observed saved reason", pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false, ""},
		{"Error: lost status reply is not a saved reason", pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, true, "outcome not established"},
		{"Success: fresh lookup confirms the reason again", pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false, ""},
		{"Error: different saved reason", pb.ErrorKind_ERROR_KIND_CANCELED, false, "did not confirm the expected definitive noncommit"},
	} {
		if test.loseReply {
			w.e.fb.arm(fakeFault{Match: statusGET, Reply: fakeLost})
		}
		before := len(w.e.fb.journal(fakeSent, statusGET))
		cmd := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", ca, "check-noncommit", w.cmd.Key(),
			string(w.tx), strconv.FormatUint(uint64(w.n), 10), test.reason.String())
		cmd.Stdin = strings.NewReader(token + "\n")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		wantErr := test.diagnostic != ""
		if (err != nil) != wantErr || strings.Contains(stdout.String(), token) || strings.Contains(stderr.String(), token) ||
			len(w.e.fb.journal(fakeSent, statusGET)) <= before {
			t.Fatalf("%s: unexpected exit, credential disclosure or missing fresh status GET", test.name)
		}
		if wantErr {
			if stdout.Len() != 0 || !strings.Contains(stderr.String(), test.diagnostic) {
				t.Fatalf("%s: refusal emitted a receipt or lacked its diagnostic", test.name)
			}
			continue
		}
		var reply pb.GetTransactionResultResponse
		if err := prototext.Unmarshal(stdout.Bytes(), &reply); err != nil {
			t.Fatal(err)
		}
		r := reply.GetResult()
		if r.GetTransactionId() != string(w.tx) || r.GetAttemptId() != uint64(w.n) || len(r.GetResults()) != 0 ||
			r.GetPublication().GetDefinitivelyUncommitted().GetReason().GetKind() != test.reason {
			t.Fatal("receipt did not identify the fenced attempt and its reason")
		}
	}
	if n := len(w.e.fb.journal(fakeSent, func(r fakeRequest) bool {
		return r.Client == "cli-negative" && (r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb"))
	})); n != 0 {
		t.Fatalf("outcome clients made %d unexpected storage requests", n)
	}
}

// TestCatalogCLIConflict refuses to infer a conflict from a competing head while the attempt is still prepared,
// then verifies a fenced conflict after the fixture advances again. The saved transaction, attempt
// and head retained at the fence must all match. The same frontend must lose that proof when its status record is absent
// and regain it when the fixture restores the bytes. No lookup may request result bytes or write storage.
func TestCatalogCLIConflict(t *testing.T) {
	t.Parallel()
	w := ocAdmit(t)
	w.prepared()
	fenced := w.other(w.intent.GetBase())
	app, err := service.NewMetadataFrontend(t.Context(), service.MetadataFrontendArgs{Authenticator: w.e.access,
		Metadata: catalog.MetadataArgs{Scope: w.e.scope, Clock: rcClock, Signatures: w.e.sigs, Get: w.e.fb.client("cli-conflict", 1).Get}})
	if err != nil {
		t.Fatal(err)
	}
	bin := buildReadCLI(t)
	ctx, _, addr, der := loopbackEndpoint(t, app)
	ca, token := cliTrust(t, der), w.e.access.credential(w.principal).Token
	statusPath := rtTxRel(w.tx, "status.pb")
	statusGET := w.e.fb.on(fakeGet, statusPath)
	tx, attempt := string(w.tx), uint64(w.n)
	check := func(id string, n uint64, snapshot string) (string, string, error) {
		cmd := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", ca, "check-conflict", w.cmd.Key(),
			id, strconv.FormatUint(n, 10), snapshot)
		cmd.Stdin = strings.NewReader(token + "\n")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		return stdout.String(), stderr.String(), err
	}
	before := len(w.e.fb.journal(fakeSent, statusGET))
	out, diag, err := check(tx, attempt, fenced)
	if err == nil || out != "" || !strings.Contains(diag, "outcome not established") || strings.Contains(diag, token) ||
		len(w.e.fb.journal(fakeSent, statusGET)) <= before {
		t.Fatal("matching competing head must not establish a conflict on the prepared attempt")
	}
	w.lapse()
	if _, err := w.p.s.ResolveTransaction(t.Context(), w.tx); err != nil {
		t.Fatal(err)
	}
	a := ocAttempt(ocStatus(w), w.n)
	links := a.GetFenceEvidence().GetAncestry()
	if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED || len(links) == 0 || links[0].GetSnapshotId() != fenced {
		t.Fatal("fixture did not record the competing head at the fence")
	}
	later := w.other(links[0])
	saved, ok := w.e.fb.object(statusPath)
	if !ok {
		t.Fatal("missing fixture status before CLI lookup")
	}
	for _, test := range []struct {
		name, tx             string
		attempt              uint64
		snapshot, diagnostic string
		missing              bool
	}{
		{"Success: retained fence snapshot", tx, attempt, fenced, "", false},
		{"Error: same fence but different transaction", strings.Repeat("0", 64), attempt, fenced, "does not match the expected transaction", false},
		{"Error: same transaction and fence but different attempt", tx, attempt + 1, fenced, "does not match the expected attempt", false},
		{"Error: later catalog head", tx, attempt, later, "did not confirm the expected conflict snapshot", false},
		{"Error: prior successful lookup cannot replace missing status", tx, attempt, fenced, "outcome not established", true},
		{"Success: restored status confirms the original fence", tx, attempt, fenced, "", false},
	} {
		if test.missing {
			w.e.fb.remove(statusPath)
		}
		before := len(w.e.fb.journal(fakeSent, statusGET))
		out, diag, err := check(test.tx, test.attempt, test.snapshot)
		if test.missing {
			w.e.fb.seed(statusPath, saved.Data)
		}
		wantErr := test.diagnostic != ""
		if (err != nil) != wantErr || wantErr && (out != "" || !strings.Contains(diag, test.diagnostic)) ||
			strings.Contains(out, token) || strings.Contains(diag, token) ||
			len(w.e.fb.journal(fakeSent, statusGET)) <= before {
			t.Fatalf("%s: unexpected exit, output or missing fresh status GET", test.name)
		}
		if !wantErr {
			var reply pb.GetTransactionResultResponse
			if err := prototext.Unmarshal([]byte(out), &reply); err != nil {
				t.Fatal(err)
			}
			r := reply.GetResult()
			if r.GetTransactionId() != string(w.tx) || r.GetAttemptId() != uint64(w.n) || len(r.GetResults()) != 0 ||
				r.GetPublication().GetConflicted().GetCurrentSnapshotId() != fenced {
				t.Fatalf("%s: incorrect conflict receipt", test.name)
			}
		}
	}
	if n := len(w.e.fb.journal(fakeSent, func(r fakeRequest) bool {
		return r.Client == "cli-conflict" && (r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb"))
	})); n != 0 {
		t.Fatalf("conflict lookup made %d unexpected storage requests", n)
	}
}

// TestCatalogCLI executes the standalone client against a signed catalog over loopback TLS. It checks an actual
// receipt, not merely reachability, including at the CLI's CA input limit. Each head or lineage comparison must
// freshly fetch the head snapshot, even on mismatch. A non-admin inventory reads the pointer for each page and
// reflects a read-grant removal even between pages. Its collected names need not coexist on any one observed head.
// Revoking the first page's grant does not retract that observation, even if a fresh listing has no visible tables.
// Renaming a still-readable, unseen table behind the continuation omits it until a fresh listing starts.
// Moving the first UUID into a later namespace must not repeat it in the original namespace's inventory.
// Rebinding the continuation's exact name can yield the same sole name on restart but a different UUID.
// A lost continuation pointer or snapshot reply, a snapshot body short by one byte, or a rename that repeats an
// observed UUID must not emit a partial inventory, even if the names on both heads are identical and only their
// bindings have swapped. Failed checks must emit neither data nor tokens.
func TestCatalogCLI(t *testing.T) {
	t.Parallel()
	bin := buildReadCLI(t)
	e, pub, _ := signedMetadata(t)
	sigs, err := signature.New(t.Context(), immutable.NewSlice([]ed25519.PublicKey{pub}))
	if err != nil {
		t.Fatal(err)
	}
	admin := newTestPrincipal()
	adminToken := e.access.credential(admin).Token
	app, err := service.NewMetadataFrontend(t.Context(), service.MetadataFrontendArgs{Authenticator: e.access,
		Administrators: immutable.NewSlice([]model.Principal{admin}),
		Metadata:       catalog.MetadataArgs{Scope: e.scope, Clock: rcClock, Signatures: sigs, Get: e.fb.client("cli", 1).Get}})
	if err != nil {
		t.Fatal(err)
	}
	writer, _, _ := cursorProvider(t, e, 8)
	call := ptDurable(t, e, rcProcess{s: writer})
	ctx, _, addr, der := loopbackEndpoint(t, app)
	key := call.Command.Key()
	token := call.Credential.Token
	trust := cliTrust(t, der)
	const missingSnapshot = "00000000-0000-4000-8000-000000000001"
	atLimit, overLimit := cliTrust(t, der), cliTrust(t, der)
	owner := ggTable(e, e.tables.Items).Owner
	if err := os.Truncate(atLimit, 4*sizes.MiB); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(overLimit, 4*sizes.MiB+1); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, ca, token string
		op              []string
		wantErr         bool
	}{
		{"Success: signed current snapshot", trust, token, []string{"snapshot"}, false},
		{"Success: trusted CA in a file at the limit", atLimit, token, []string{"snapshot"}, false},
		{"Error: same trusted CA one byte over limit", overLimit, token, []string{"snapshot"}, true},
		{"Success: expected current head", trust, token, []string{"check-head", e.ids[1]}, false},
		{"Success: expected head and parent", trust, token, []string{"check-head", e.ids[1], e.ids[0]}, false},
		{"Success: inspect exact lineage from current through genesis", trust, token, []string{"check-lineage", e.ids[1], e.ids[0]}, false},
		{"Error: readable historical head is not current for lineage", trust, token, []string{"check-lineage", e.ids[0], e.ids[1]}, true},
		{"Error: readable parent is not current", trust, token, []string{"check-head", e.ids[0]}, true},
		{"Error: matching head but wrong parent", trust, token, []string{"check-head", e.ids[1], missingSnapshot}, true},
		{"Error: expected lineage diverges after the matching head", trust, token, []string{"check-lineage", e.ids[1], missingSnapshot}, true},
		{"Success: exact signed parent", trust, token, []string{"snapshot", e.ids[0]}, false},
		{"Success: follow one exact signed parent", trust, token, []string{"ancestor", e.ids[1], "1"}, false},
		{"Error: requested ancestor precedes genesis", trust, token, []string{"ancestor", e.ids[1], "2"}, true},
		{"Error: refuse excessive ancestry bound", trust, token, []string{"ancestor", e.ids[1], "65"}, true},
		{"Error: no current fallback on missing snapshot", trust, token, []string{"snapshot", missingSnapshot}, true},
		{"Success: own pending outcome", trust, token, []string{"outcome", key}, false},
		{"Success: administrator lists the signed table identity", trust, adminToken, []string{"tables", "sales", "1"}, false},
		{"Success: administrator collects the bounded namespace inventory", trust, adminToken, []string{"tables-all", "sales", "1"}, false},
		{"Success: ungranted caller observes an empty inventory", trust, token, []string{"tables-all", "sales", "1"}, false},
		{"Success: visible namespace matches recorded identity", trust, adminToken, []string{"check-tables", "sales", "items", e.tables.Items.TableID.String()}, false},
		{"Success: expected empty caller view", trust, token, []string{"check-tables", "sales"}, false},
		{"Error: unexpected visible table", trust, adminToken, []string{"check-tables", "sales"}, true},
		{"Error: expected identity no longer visible", trust, token, []string{"check-tables", "sales", "items", e.tables.Items.TableID.String()}, true},
		{"Error: name matches but identity differs", trust, adminToken, []string{"check-tables", "sales", "items", e.tables.OrdersV2.TableID.String()}, true},
		{"Error: invalid credential cannot collect an inventory", trust, "invalid-fixture-token", []string{"tables-all", "sales"}, true},
		{"Success: namespace access without a table", trust, adminToken, []string{"access", "sales"}, false},
		{"Success: table access for caller", trust, token, []string{"access", "sales", "items"}, false},
		{"Error: table selector is not a namespace-only check", trust, token, []string{"access", "sales", "missing"}, true},
		{"Success: published owner hint", trust, adminToken, []string{"owner", "sales", "items"}, false},
		{"Success: expected published owner", trust, adminToken, []string{"check-owner", "sales", "items", owner.Generation, owner.ProcessIncarnation, strconv.FormatUint(owner.Epoch, 10)}, false},
		{"Success: exact published resolver target", trust, adminToken, []string{"check-owner", "sales", "items", owner.Generation, owner.ProcessIncarnation, strconv.FormatUint(owner.Epoch, 10), owner.Endpoint}, false},
		{"Error: right incarnation but wrong published target", trust, adminToken, []string{"check-owner", "sales", "items", owner.Generation, owner.ProcessIncarnation, strconv.FormatUint(owner.Epoch, 10), "dns:///wrong:443"}, true},
		{"Error: stale expected table epoch", trust, adminToken, []string{"check-owner", "sales", "items", owner.Generation, owner.ProcessIncarnation, strconv.FormatUint(owner.Epoch+1, 10)}, true},
		{"Error: no table access for routing hint", trust, token, []string{"owner", "sales", "items"}, true},
		{"Error: system trust alone rejects fixture", "", token, []string{"snapshot"}, true},
		{"Error: wrong bearer", trust, "invalid-fixture-token", []string{"snapshot"}, true},
		{"Error: catalog-only profile refuses protected schema", trust, token, []string{"describe", "sales", "items"}, true},
	}
	headName := e.fb.name(e.snaps[1].Rel)
	headReads := func() int {
		return len(e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "cli" && r.Op == fakeGet && r.Name == headName
		}))
	}
	for _, test := range tests {
		comparing := test.op[0] == "check-head" || test.op[0] == "check-lineage"
		var before int
		if comparing {
			before = headReads()
		}
		args := append([]string{"-endpoint", addr, "-ca", test.ca}, test.op...)
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Stdin = strings.NewReader(test.token + "\n")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		if comparing && headReads() <= before {
			t.Fatalf("%s: command did not fetch the fixture's current snapshot", test.name)
		}
		if (err != nil) != test.wantErr || strings.Contains(stderr.String(), test.token) || strings.Contains(stdout.String(), test.token) {
			t.Fatalf("%s: incorrect exit status or credential disclosure", test.name)
		}
		if test.wantErr {
			if stdout.Len() != 0 || stderr.Len() == 0 {
				t.Fatalf("%s: refusal must emit only diagnostics", test.name)
			}
			continue
		}
		if test.op[0] == "snapshot" || test.op[0] == "check-head" || test.op[0] == "ancestor" || test.op[0] == "check-lineage" {
			var got pb.InspectSnapshotResponse
			want := e.ids[1]
			if test.op[0] == "snapshot" && len(test.op) == 2 {
				want = test.op[1]
			}
			if test.op[0] == "ancestor" || test.op[0] == "check-lineage" {
				want = e.ids[0]
			}
			if err := prototext.Unmarshal(stdout.Bytes(), &got); err != nil || got.GetSnapshot().GetId() != want {
				t.Fatalf("%s: wrong snapshot: %v", test.name, err)
			}
		} else if test.op[0] == "tables" || test.op[0] == "tables-all" || test.op[0] == "check-tables" {
			var got pb.ListTablesResponse
			if err := prototext.Unmarshal(stdout.Bytes(), &got); err != nil || got.NextPageToken != "" {
				t.Fatalf("%s: incomplete or malformed listing: %v", test.name, err)
			}
			if test.token != adminToken {
				if len(got.Tables) != 0 {
					t.Fatalf("%s: disclosed tables to ungranted caller", test.name)
				}
				continue
			}
			if len(got.Tables) != 1 ||
				got.Tables[0].GetTable().GetNamespace() != "sales" || got.Tables[0].GetTable().GetName() != "items" ||
				got.Tables[0].GetUuid() != e.tables.Items.TableID.String() {
				t.Fatalf("%s: wrong listing", test.name)
			}
		} else if test.op[0] == "owner" || test.op[0] == "check-owner" {
			var got pb.ResolveOwnerResponse
			if err := prototext.Unmarshal(stdout.Bytes(), &got); err != nil || !got.GetOwner().EqualVT(ggTable(e, e.tables.Items).Owner) {
				t.Fatalf("%s: wrong published owner: %v", test.name, err)
			}
		} else if test.op[0] == "access" {
			var got pb.InspectAccessResponse
			p := call.Command.Principal()
			if test.token == adminToken {
				p = admin
			}
			if err := prototext.Unmarshal(stdout.Bytes(), &got); err != nil || !got.GetPrincipal().EqualVT(testPBPrincipal(p)) ||
				got.Administrator != (test.token == adminToken) || got.Permission != pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED ||
				got.Create || got.Restore || got.References {
				t.Fatalf("%s: wrong caller access: %v", test.name, err)
			}
		} else {
			var got pb.GetTransactionResultResponse
			if err := prototext.Unmarshal(stdout.Bytes(), &got); err != nil || got.GetResult().GetPending() == nil ||
				got.GetResult().GetTransactionId() != string(call.Identity.Transaction) || len(got.Result.Results) != 0 {
				t.Fatalf("%s: wrong receipt: %v", test.name, err)
			}
		}
	}
	items, orders := ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV2)
	items.Acl = []*pb.Grant{{Principal: testPBPrincipal(call.Command.Principal()), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	orders.Acl = items.Acl
	revoked := orders.CloneVT()
	revoked.Acl = nil
	revokedItems := items.CloneVT()
	revokedItems.Acl = nil
	renamed := items.CloneVT()
	renamed.Table.Name = "merchandise"
	hiddenRename := renamed.CloneVT()
	hiddenRename.Acl = nil
	movedNamespace := renamed.CloneVT()
	movedNamespace.Table.Namespace = "warehouse"
	shipments := orders.CloneVT()
	shipments.Table.Name = "shipments"
	archived := orders.CloneVT()
	archived.Table.Name = "archived"
	reboundItems := orders.CloneVT()
	reboundItems.Table.Name = items.Table.Name
	reboundOrders := items.CloneVT()
	reboundOrders.Table.Name = orders.Table.Name
	pointer := e.fb.name(currentRel)
	pointerGets := func() int {
		return len(e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "cli" && r.Op == fakeGet && r.Name == pointer
		}))
	}
	for _, test := range []struct {
		name          string
		revoke        bool
		between       []*storage.CatalogTable
		snapshotFault *fakeFault
		wantErr       bool
		gets          int
		want          []*storage.CatalogTable
		freshWant     []*storage.CatalogTable
		warehouse     []*storage.CatalogTable
		secondPage    *pb.ListTablesResponse
	}{
		{name: "Success: collect both readable tables through one-entry pages", gets: 2, want: []*storage.CatalogTable{items, orders}},
		{name: "Error: lost second pointer reply cannot expose a partial inventory", wantErr: true, gets: 2},
		{name: "Error: lost new snapshot reply discards the first page", between: []*storage.CatalogTable{shipments},
			snapshotFault: &fakeFault{Reply: fakeLost}, wantErr: true, gets: 2, freshWant: []*storage.CatalogTable{shipments}},
		{name: "Error: truncated new snapshot body discards the first page", between: []*storage.CatalogTable{shipments},
			snapshotFault: &fakeFault{Body: fakeBodyShort}, wantErr: true, gets: 2, freshWant: []*storage.CatalogTable{shipments}},
		{name: "Success: second page observes revocation after the first page", between: []*storage.CatalogTable{items, revoked}, gets: 2, want: []*storage.CatalogTable{items}},
		{name: "Success: revoking the first page's grant affects a fresh inventory", between: []*storage.CatalogTable{revokedItems, orders},
			gets: 2, want: []*storage.CatalogTable{items, orders}, freshWant: []*storage.CatalogTable{orders}},
		{name: "Success: revoking both grants leaves only the earlier observation", between: []*storage.CatalogTable{revokedItems, revoked},
			gets: 2, want: []*storage.CatalogTable{items}, freshWant: []*storage.CatalogTable{}},
		{name: "Success: unseen table renamed behind the continuation is missed until restart", between: []*storage.CatalogTable{archived, items},
			gets: 2, want: []*storage.CatalogTable{items}, freshWant: []*storage.CatalogTable{archived, items}},
		{name: "Success: rebinding the continuation name changes only the UUID seen on restart", between: []*storage.CatalogTable{reboundItems},
			gets: 2, want: []*storage.CatalogTable{items}, freshWant: []*storage.CatalogTable{reboundItems}},
		{name: "Success: collected names need not coexist on either head", between: []*storage.CatalogTable{shipments}, gets: 2, want: []*storage.CatalogTable{items, shipments}},
		{name: "Error: renamed first table repeats its UUID on page two", between: []*storage.CatalogTable{renamed, orders}, wantErr: true, gets: 2,
			secondPage: &pb.ListTablesResponse{Tables: []*pb.TableInfo{{Table: renamed.Table, Uuid: items.TableUuid}}, NextPageToken: "sales/merchandise"}},
		{name: "Success: revoked rename does not repeat the first UUID on page two", between: []*storage.CatalogTable{hiddenRename, orders},
			gets: 2, want: []*storage.CatalogTable{items, orders}, freshWant: []*storage.CatalogTable{orders}},
		{name: "Success: readable rename in another namespace does not repeat the first UUID", between: []*storage.CatalogTable{orders, movedNamespace},
			gets: 2, want: []*storage.CatalogTable{items, orders}, freshWant: []*storage.CatalogTable{orders}, warehouse: []*storage.CatalogTable{movedNamespace}},
		{name: "Error: swapped bindings repeat the first UUID on the final page", between: []*storage.CatalogTable{reboundItems, reboundOrders},
			wantErr: true, gets: 2, secondPage: &pb.ListTablesResponse{Tables: []*pb.TableInfo{{Table: reboundOrders.Table, Uuid: items.TableUuid}}},
			freshWant: []*storage.CatalogTable{reboundItems, reboundOrders}},
		{name: "Success: revoked second table no longer produces a continuation", revoke: true, gets: 1, want: []*storage.CatalogTable{items}},
	} {
		secondTable := orders
		if test.revoke {
			secondTable = revoked
		}
		head := e.publish(e.fb.clock.Now(), items, secondTable)
		e.fb.seed(head.Rel, head.Raw)
		var second *fakeArmed
		if test.wantErr || test.between != nil {
			match := e.fb.on(fakeGet, currentRel)
			e.fb.arm(fakeFault{Match: match})
			if test.between != nil {
				second = e.fb.arm(fakeFault{Match: match, Stall: true})
			} else {
				e.fb.arm(fakeFault{Match: match, Reply: fakeLost})
			}
		}
		before := pointerGets()
		cmd := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", trust, "tables-all", "sales", "1")
		cmd.Stdin = strings.NewReader(token + "\n")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(test.name, err)
		}
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		var snapshotGET func(fakeRequest) bool
		if second != nil {
			second.Stalled()
			next := e.publish(e.fb.clock.Now(), test.between...)
			e.fb.seed(next.Rel, next.Raw)
			if test.snapshotFault != nil {
				snapshot := e.snaps[len(e.snaps)-1]
				snapshotGET = e.fb.on(fakeGet, snapshot.Rel)
				fault := *test.snapshotFault
				fault.Match = snapshotGET
				if fault.Body == fakeBodyShort {
					fault.BodyAt = int64(len(snapshot.Raw) - 1)
				}
				e.fb.arm(fault)
			}
			second.Send()
		}
		err := cmd.Wait()
		if snapshotGET != nil && len(e.fb.journal(fakeSent, snapshotGET)) != 1 {
			t.Fatalf("%s: expected exactly one GET of the continuation's new snapshot", test.name)
		}
		if test.snapshotFault != nil && test.snapshotFault.Body == fakeBodyShort {
			name := e.fb.name(e.snaps[len(e.snaps)-1].Rel)
			count := 0
			for _, body := range e.fb.bodyStates() {
				if body.Client != "cli" || body.Name != name {
					continue
				}
				count++
				if body.Read != body.Size-1 || !body.Closed || body.Verified || !errors.Is(body.Err, io.ErrUnexpectedEOF) {
					t.Fatalf("%s: unexpected truncated snapshot body state: %+v", test.name, body)
				}
			}
			if count != 1 {
				t.Fatalf("%s: got %d snapshot bodies, want one", test.name, count)
			}
		}
		out := stdout.Bytes()
		if (err != nil) != test.wantErr || pointerGets()-before != test.gets || strings.Contains(stderr.String(), token) {
			t.Fatalf("%s: incorrect exit status, pointer GET count (%d), or credential disclosure", test.name, pointerGets()-before)
		}
		if test.wantErr {
			if len(out) != 0 || stderr.Len() == 0 {
				t.Fatalf("%s: refusal must emit only diagnostics", test.name)
			}
			if test.secondPage != nil {
				page := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", trust, "tables", "sales", "1", "sales/items")
				page.Stdin = strings.NewReader(token + "\n")
				raw, err := page.Output()
				var got pb.ListTablesResponse
				if err != nil || prototext.Unmarshal(raw, &got) != nil || !got.EqualVT(test.secondPage) || pointerGets()-before != test.gets+1 {
					t.Fatalf("%s: independent second page did not return the renamed identity: %v, %v", test.name, &got, err)
				}
			}
		} else {
			var got, want pb.ListTablesResponse
			for _, table := range test.want {
				want.Tables = append(want.Tables, &pb.TableInfo{Table: table.Table, Uuid: table.TableUuid})
			}
			if err := prototext.Unmarshal(out, &got); err != nil || !got.EqualVT(&want) {
				t.Fatalf("%s: got %v, want %v: %v", test.name, &got, &want, err)
			}
		}
		for _, listing := range []struct {
			namespace string
			tables    []*storage.CatalogTable
		}{{"sales", test.freshWant}, {"warehouse", test.warehouse}} {
			if listing.tables == nil {
				continue
			}
			beforeFresh := pointerGets()
			fresh := exec.CommandContext(ctx, bin, "-endpoint", addr, "-ca", trust, "tables-all", listing.namespace, "1")
			fresh.Stdin = strings.NewReader(token + "\n")
			raw, err := fresh.Output()
			var observed pb.ListTablesResponse
			var want pb.ListTablesResponse
			for _, table := range listing.tables {
				want.Tables = append(want.Tables, &pb.TableInfo{Table: table.Table, Uuid: table.TableUuid})
			}
			pages := max(1, len(want.Tables))
			if err != nil || prototext.Unmarshal(raw, &observed) != nil || !observed.EqualVT(&want) || pointerGets()-beforeFresh != pages {
				t.Fatalf("%s: fresh %s inventory %v, want %v after %d pages of size one: %v", test.name, listing.namespace, &observed, &want, pages, err)
			}
		}
	}
}
