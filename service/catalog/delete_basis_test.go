package catalog_test

import (
	"crypto/sha256"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestCheckDeleteBasis changes one fact of the enrolled intent while retaining valid identity, status and
// intent references. These commands still identify the same transaction but not the replay's execution plan.
func TestCheckDeleteBasis(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	ctx := auth.WithPrincipal(t.Context(), c.principal)
	plan, pin := c.deleteWriter()
	got, err := plan.PinWriter(ctx, deleteAdmission(pin))
	if err != nil {
		t.Fatal(err)
	}
	a := catalog.WriterCommand{Command: pin.Command, Identity: *pin.Identity, Registration: got.Registration}
	id := c.e.tables.OrdersV1.TableID
	states, _, graph := ccStates(t, c.base.Snapshot.GetTables())
	basis := catalog.DeleteBasis{Base: c.snapshotRef(c.base), Target: &storage.TableID{Table: ccIdent(ccOrders), TableUuid: id.String()},
		Graph: ckDigest(t, graph), Definition: states[id].GetConstraintsSha256()}
	wrong := basis
	wrong.Target = &storage.TableID{Table: ccIdent(ccItems), TableUuid: id.String()}
	mark := len(c.e.fb.events())
	if digest, err := c.p.s.CheckDeleteBasis(ctx, a, wrong); digest != (model.Digest{}) ||
		rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" || len(c.e.fb.events()) != mark {
		t.Fatalf("caller-chosen target reached storage or returned a digest: %v", err)
	}
	path := (&pcTx{id: a.Identity, pinned: got}).dir() + "intent.pb"
	statusPath := rtTxRel(a.Identity.Transaction, "status.pb")
	var original storage.IntentRecord
	var st storage.StatusRecord
	ocDecode(t, c.e, path, &original)
	ocDecode(t, c.e, statusPath, &st)
	tests := []struct {
		name    string
		edit    func(*storage.IntentRecord)
		wantErr bool
	}{
		{name: "Success: exact recorded basis"},
		{"Error: different base digest", func(x *storage.IntentRecord) { x.Base.Sha256 = sha([]byte("other base")) }, true},
		{"Error: different base sequence", func(x *storage.IntentRecord) { x.Base.Sequence++ }, true},
		{"Error: different base location", func(x *storage.IntentRecord) { x.Base.Location = c.snapshotRef(c.genesis).Location }, true},
		{"Error: missing effective read", func(x *storage.IntentRecord) { x.EffectiveReads = nil }, true},
		{"Error: missing effective write", func(x *storage.IntentRecord) { x.EffectiveWrites = nil }, true},
		{"Error: effective reader name substituted", func(x *storage.IntentRecord) { x.EffectiveReads[0].Table = ccIdent(ccItems) }, true},
		{"Error: effective writer UUID substituted", func(x *storage.IntentRecord) { x.EffectiveWrites[0].TableUuid = c.e.tables.Items.TableID.String() }, true},
		{"Error: missing definition", func(x *storage.IntentRecord) { x.DefinitionDigests = nil }, true},
		{"Error: definition of another table", func(x *storage.IntentRecord) { x.DefinitionDigests[0].TableUuid = c.e.tables.Items.TableID.String() }, true},
		{"Error: different definition", func(x *storage.IntentRecord) { x.DefinitionDigests[0].Sha256 = sha([]byte("other definition")) }, true},
		{"Error: different graph", func(x *storage.IntentRecord) { x.ConstraintGraphSha256 = sha([]byte("other graph")) }, true},
	}
	for _, test := range tests {
		x := proto.Clone(&original).(*storage.IntentRecord)
		if test.edit != nil {
			test.edit(x)
		}
		raw := c.e.genesis.encode(t, path, x, false).Raw
		c.e.fb.seed(path, raw)
		a.Registration.Intent.Digest, a.Registration.Intent.Size = sha256.Sum256(raw), int64(len(raw))
		ocAttempt(&st, a.Registration.Attempt).Execution.Intent = pcStoredRef(a.Registration.Intent)
		c.e.fb.seed(statusPath, c.e.genesis.encode(t, statusPath, &st, true).Raw)
		mark := len(c.e.fb.events())
		digest, err := c.p.s.CheckDeleteBasis(ctx, a, basis)
		if (err != nil) != test.wantErr || err == nil && digest != a.Identity.Digest ||
			test.wantErr && (digest != (model.Digest{}) || rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "") ||
			cwReadsOnly(c.e.fb.events()[mark:]) != nil {
			t.Fatalf("%s: wrong basis outcome or write: %v", test.name, err)
		}
	}
}
