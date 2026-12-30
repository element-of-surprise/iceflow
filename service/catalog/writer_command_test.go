package catalog_test

import (
	"crypto/sha256"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestCheckWriterCommand keeps the same transaction key and changes only the predicate. It then contradicts
// the identity reference in otherwise consistent status and intent records. Neither can yield a command digest.
func TestCheckWriterCommand(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	ctx := auth.WithPrincipal(t.Context(), c.principal)
	plan, pin := c.deleteWriter()
	got, err := plan.PinWriter(ctx, deleteAdmission(pin))
	if err != nil {
		t.Fatal(err)
	}
	a := catalog.WriterCommand{Command: pin.Command, Identity: *pin.Identity, Registration: got.Registration}
	mark := len(c.e.fb.events())
	if digest, err := c.p.s.CheckWriterCommand(ctx, a); digest != a.Identity.Digest || err != nil ||
		cwReadsOnly(c.e.fb.events()[mark:]) != nil {
		t.Fatalf("recorded command did not verify read-only: %v", err)
	}
	cmd := pin.Command.Command()
	w := cmd.Request().Wire()
	w.Operations[0].GetDelete().Predicate = &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN), Value: &pb.Scalar_Boolean{Boolean: false},
	}}}
	req, err := model.FreezeRequest(ctx, c.principal, w)
	if err != nil {
		t.Fatal(err)
	}
	other := a
	other.Command, err = model.FreezeExecute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	mark = len(c.e.fb.events())
	if digest, err := c.p.s.CheckWriterCommand(ctx, other); digest != (model.Digest{}) ||
		rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" || len(c.e.fb.events()) != mark {
		t.Fatalf("substituted command under original key reached storage or returned a digest: %v", err)
	}
	reg := a.Registration
	wrong := a
	wrong.Identity.Record.Digest[0] ^= 1
	mark = len(c.e.fb.events())
	if digest, err := c.p.s.CheckWriterCommand(ctx, wrong); digest != (model.Digest{}) ||
		rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" ||
		ocSince(c.e, mark).count(fakeGet, c.e.fb.on(fakeGet, rtTxRel(reg.Transaction, "status.pb"))) != 0 {
		t.Fatalf("wrong caller identity reference reached status or was treated as corrupt storage: %v", err)
	}
	path := (&pcTx{id: a.Identity, pinned: got}).dir() + "intent.pb"
	var intent storage.IntentRecord
	ocDecode(t, c.e, path, &intent)
	intent.Identity.Sha256 = sha([]byte("other identity bytes"))
	raw := c.e.genesis.encode(t, path, &intent, false).Raw
	c.e.fb.seed(path, raw)
	a.Registration.Intent.Digest, a.Registration.Intent.Size = sha256.Sum256(raw), int64(len(raw))
	statusPath := rtTxRel(reg.Transaction, "status.pb")
	var st storage.StatusRecord
	ocDecode(t, c.e, statusPath, &st)
	ocAttempt(&st, reg.Attempt).Execution.Intent = pcStoredRef(a.Registration.Intent)
	c.e.fb.seed(statusPath, c.e.genesis.encode(t, statusPath, &st, true).Raw)
	mark = len(c.e.fb.events())
	if digest, err := c.p.s.CheckWriterCommand(ctx, a); digest != (model.Digest{}) ||
		rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" || cwReadsOnly(c.e.fb.events()[mark:]) != nil {
		t.Fatalf("contradictory stored identity and intent accepted or blamed on caller: %v", err)
	}
}
