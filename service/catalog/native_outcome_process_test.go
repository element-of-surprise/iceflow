//go:build iceflow_duckdb_interop

package catalog_test

import (
	"crypto/ed25519"
	"flag"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestNativeDeleteOutcomeProcess closes the native writer and passes copied fake catalog bytes to a new
// process with only the public verification key and fixture credentials. It supplies neither an expected outcome
// nor native files or result payloads. A request delivered after a cold fence and a competing signed successor at
// the DELETE's proposed sequence cannot change that head, the observed negative outcome or the protected rows.
// A fresh Store cannot resolve the unpublished DELETE snapshot by ID even while its record exists.
// A signed successor of an installed DELETE removes the exact-head proof without undoing the DELETE:
// neither reader can settle the still-committing attempt. Both can still verify a terminal commit on the same
// successor schedule. With a second successor installed, a missing intermediate snapshot precludes either reader's
// terminal receipt until the fixture supplies its exact bytes again. This is a process boundary, not a crash or writer takeover.
func TestNativeDeleteOutcomeProcess(t *testing.T) {
	switch args := flag.Args(); {
	case len(args) == 1 && args[0] == rrChild:
		rrRunChild(t, nativeOutcomeLookups())
		return
	case len(args) != 0:
		t.Fatal("unexpected arguments for the native outcome process fixture")
	}
	t.Parallel()
	for _, cut := range []nativeCut{nativeProcessCommitted, nativeProcessFenced, nativeProcessHead, nativeProcessLateFence} {
		nativeDeleteInterruption(t, fakeLost, cut)
	}
}

// seedNativeSuccessor extends the installed native snapshot by one signed fixture child with unchanged table entries.
// It leaves the DELETE's intent, proposal, status and immutable snapshot in place without changing its acknowledgement.
func (e *ggEnv) seedNativeSuccessor(p model.CurrentPointer) {
	t := e.t
	t.Helper()
	rel := e.rel(p.Snapshot.Location)
	obj, ok := e.fb.object(rel)
	if !ok {
		t.Fatal("missing installed native snapshot")
	}
	var snapshot storage.SnapshotRecord
	if err := snapshot.UnmarshalVT(obj.Data); err != nil {
		t.Fatal(err)
	}
	body := snapshot.GetPublished().GetBody()
	if body.GetSequence() != uint64(len(e.snaps)) || body.GetSnapshotId() != p.SnapshotID.String() {
		t.Fatal("installed native snapshot does not extend the fixture inventory")
	}
	e.snaps = append(e.snaps, genesisObject{Rel: rel, Location: p.Snapshot.Location, Raw: obj.Data, Sha256: sha(obj.Data), Msg: &snapshot})
	e.ids = append(e.ids, body.SnapshotId)
	child := e.publish(e.fb.clock.Now(), body.Tables...)
	e.fb.seed(child.Rel, child.Raw)
}

// nativeOutcomeLookups challenges the same storage image under the owner, a crossed key, bad credentials and bad trust.
func nativeOutcomeLookups() []rrLookup {
	return []rrLookup{
		{name: "Success: owner reads publication proof", who: rrOwner, key: rrOwner},
		{name: "Success: owner permits exact installed-head proof", who: rrOwner, key: rrOwner, headCommit: true},
		{name: "Error: other caller uses owner key", who: rrOther, key: rrOwner, wantErr: true, wantType: errors.TypeNotFound},
		{name: "Error: other caller cannot observe installed head", who: rrOther, key: rrOwner, headCommit: true, wantErr: true, wantType: errors.TypeNotFound},
		{name: "Error: owner uses another key for installed head", who: rrOwner, key: rrOther, headCommit: true, wantErr: true, wantType: errors.TypeNotFound},
		{name: "Error: unknown caller", who: rrStranger, key: rrOwner, quiet: true, wantErr: true, wantType: errors.TypeUnauthenticated},
		{name: "Error: installed-head option still authenticates before GET", who: rrStranger, key: rrOwner, headCommit: true, quiet: true, wantErr: true, wantType: errors.TypeUnauthenticated},
		{name: "Error: different public trust root", who: rrOwner, key: rrOwner, distrust: true, wantErr: true, wantType: errors.TypeCorruptMetadata},
		{name: "Error: installed-head option still requires trusted evidence", who: rrOwner, key: rrOwner, headCommit: true, distrust: true, wantErr: true, wantType: errors.TypeCorruptMetadata},
	}
}

// processNativeOutcome checks that a GET-only child independently verifies a terminal publication or refuses
// an unresolved attempt; the same missing acknowledgement must never serve as negative proof.
func (x *pcTx) processNativeOutcome(e *ggEnv, trust ed25519.PublicKey, want model.TransactionResult, refusal errors.Type) {
	t := x.t
	t.Helper()
	records, _ := rrRetained(t, e, x.dir()+"result.pb")
	h := rrHandoff{scope: e.scope, trust: trust, records: slices.DeleteFunc(records, func(r rrRecord) bool {
		return strings.HasPrefix(r.rel, "tables/") || strings.HasSuffix(r.rel, "/result.pb") || r.rel == rtGate
	})}
	h.users[rrOwner] = rrUser{token: e.access.credential(x.principal).Token, principal: x.principal, key: x.cmd.Key()}
	other := newTestPrincipal()
	h.users[rrOther] = rrUser{token: e.access.credential(other).Token, principal: other, key: "another-fixture-key"}
	stdout, stderr, err := rrSpawn(t, h)
	for _, u := range h.users {
		if strings.Contains(stdout, u.token) || strings.Contains(stderr, u.token) {
			t.Fatal("child disclosed a fixture credential; output withheld")
		}
	}
	if err != nil {
		t.Fatalf("native outcome child: %v\n%s\n%s", err, stdout, stderr)
	}
	receipt := model.Receipt{Transaction: x.id.Transaction, Attempt: x.n(), Principal: x.principal}
	receipt.State.SetPublicationComplete(model.PublicationComplete{Outcome: want})
	tests := nativeOutcomeLookups()
	got := rrReports(t, stdout, len(tests))
	for i, test := range tests {
		expect := rrFields(receipt)
		if test.wantErr {
			expect = map[string]string{"error": test.wantType.String()}
		} else if refusal != 0 && (!test.headCommit || want.Type() == model.TransactionResultTypeNotSet) {
			expect = map[string]string{"error": refusal.String()}
		}
		n, err := strconv.Atoi(got[i]["requests"])
		delete(got[i], "requests")
		if err != nil || n < 0 || (n == 0) != test.quiet || !maps.Equal(got[i], expect) {
			t.Fatalf("%s: child reports %v after %d requests, want %v", test.name, got[i], n, expect)
		}
	}
}
