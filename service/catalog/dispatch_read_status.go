package catalog

import (
	"bytes"
	"crypto/sha256"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// readExecution binds an admitting or stopped reader's status execution to its enrolled registration and
// intent. The persisted history may outlast release; a sender must separately check the current registry.
func readExecution(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID, st *storage.StatusRecord) (*dispatch.CursorLease, error) {
	if len(st.Attempts) != 1 || st.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY {
		return nil, unsupported(ctx, "read status requires exactly one read-only attempt")
	}
	e := st.Attempts[0].Execution
	i, ok := cursorIndex(root, e.GetRegistrationId())
	if !ok {
		return nil, unsupported(ctx, "no enrolled registration for read status")
	}
	r := root.Cursors[i]
	g, err := cursorRegistration(ctx, r)
	if err != nil {
		return nil, err
	}
	if g.GetAttempt().GetTransactionId() != string(tx) || g.Attempt.AttemptId != 1 || !proto.Equal(e.GetIntent(), g.Attempt.Intent) {
		return nil, unsupported(ctx, "read status names another registration or intent")
	}
	d, err := digestOf(ctx, g.RootManifest.Sha256)
	if err != nil {
		return nil, err
	}
	j, ok := rootsIndex(root, d[:])
	if !ok || !root.CursorRoots[j].Intent.GetObserved() {
		return nil, unavailable(ctx, "missing confirmed read intent")
	}
	var v storage.IntentRecord
	if err := decodeRecord(ctx, root.CursorRoots[j].Intent.Body, &v); err != nil {
		return nil, err
	}
	if e.BaseEtag != v.BaseEtag {
		return nil, unsupported(ctx, "read status does not match intent base")
	}
	return r, nil
}

// checkReadAdmission requires the catalog's exact first read transition to NEW, including the
// attempt's execution evidence, and bounds its encoding in confirmed form. This leaves the attempt funded
// and can grant no publication authority.
func checkReadAdmission(ctx context.Context, f *dispatch.FirstAttemptBegin, root *dispatch.ScopeCells, tx model.TransactionID) error {
	n := f.ReadAdmission
	h := sha256.Sum256(n.Body)
	if !f.Observed || f.Reservation != nil || !canonicalUUID(n.OperationId) || n.OperationId == f.OperationId || !blob.ETag(n.IfMatch).Valid() ||
		n.IfMatch == f.IfMatch || !bytes.Equal(h[:], n.Sha256) || len(n.Body) < len(f.Body) ||
		confirmedSize(n, &dispatch.ReadAdmission{Observed: true}) > failureLimit/2 {
		return corrupt(ctx, "invalid read admission evidence")
	}
	var prior, next storage.StatusRecord
	if err := decodeRecord(ctx, f.Body, &prior); err != nil {
		return err
	}
	if err := decodeRecord(ctx, n.Body, &next); err != nil {
		return err
	}
	r, err := readExecution(ctx, root, tx, &next)
	if err != nil {
		return err
	}
	if !r.Observed || len(prior.Attempts) != 1 || prior.Attempts[0].Phase != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
		return unsupported(ctx, "read admission lacks observed registration or admitting status")
	}
	a := prior.Attempts[0]
	a.Phase, a.Execution, a.UpdatedAt = storage.AttemptPhase_ATTEMPT_PHASE_NEW, next.Attempts[0].Execution, next.Attempts[0].UpdatedAt
	prior.Revision++
	want, err := encode(ctx, &prior)
	if err != nil {
		return err
	}
	if !bytes.Equal(want, n.Body) {
		return unsupported(ctx, "read admission changes unrelated status state")
	}
	if f.Terminal != nil {
		var end storage.StatusRecord
		if err := decodeRecord(ctx, f.Terminal.Body, &end); err != nil {
			return err
		}
		if len(end.Attempts) != 1 {
			return corrupt(ctx, "terminal read status missing its first attempt")
		}
		if a := end.Attempts[0]; a.ReadCompletion != nil {
			g, err := cursorRegistration(ctx, r)
			if err != nil {
				return err
			}
			m, err := readOutputManifest(ctx, root, g)
			if err != nil {
				return err
			}
			if !m.Result.GetObserved() {
				return corrupt(ctx, "read completed without an observed result")
			}
			return checkCompletedOutput(ctx, g, m, a)
		}
	}
	return nil
}

// confirmReadStatus checks the selected reader in the current registry and captures preceding replacement
// observations before the caller's root CAS. Only the original holder with a local gate receipt may send.
func (c *dispatchClient) confirmReadStatus(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID, next *storage.StatusRecord) error {
	r, err := readExecution(ctx, root, tx, next)
	if err != nil {
		return err
	}
	c.leasesMu.Lock()
	gate := c.leases[0].id
	c.leasesMu.Unlock()
	if r.Incarnation != c.incarnation || r.Release != nil || !c.sawGate(gate) {
		return unavailable(ctx, "read status requires the registered holder and gate")
	}
	data, tag, err := readSlotBlob(ctx, c.pool.targets, newLayout(c.pool.scope).location(lifetimesName))
	if err != nil {
		return err
	}
	if err := confirmRegistry(ctx, root, tag, data); err != nil {
		return err
	}
	var rec storage.LifetimesRecord
	if err := decodeRecord(ctx, data, &rec); err != nil {
		return err
	}
	want, err := cursorRegistration(ctx, r)
	if err != nil {
		return err
	}
	id, _ := parseID[model.RegistrationID](r.RegistrationId)
	if !proto.Equal((registry{record: &rec}).find(id, c.incarnation), want) {
		return unavailable(ctx, "read registration changed before status enrollment")
	}
	if stop := next.Attempts[0].ReadStop; stop != nil && (stop.RegistryRevision != rec.Revision || stop.RegistrationId != r.RegistrationId || stop.Incarnation != c.incarnation) {
		return unsupported(ctx, "read stop does not name this registry version and reader")
	}
	if a := next.Attempts[0]; a.ReadCompletion != nil {
		if a.ReadCompletion.RegistryRevision != rec.Revision {
			return unsupported(ctx, "read completion does not name the current registry revision")
		}
		m, err := readOutputManifest(ctx, root, want)
		if err != nil {
			return err
		}
		if err := checkCompletedOutput(ctx, want, m, a); err != nil {
			return err
		}
		body, _, err := readSlotBlob(ctx, c.pool.targets, newLayout(c.pool.scope).location(resultName(tx, 1)))
		if err != nil {
			return err
		}
		if !bytes.Equal(body, m.Result.Body) {
			return unavailable(ctx, "cannot confirm read completion result bytes")
		}
		m.Result.Observed = true
	}
	return nil
}

// admitReadStatus enrolls the exact original status replacement from the attempt's existing budget. The
// eventual terminal write retains its own root encoding headroom regardless of this transition's outcome.
// The fresh ID must be unused before enrollment. Failure of the acknowledged winner's second scan leaves
// the admission enrolled but unsent; neither the refusal nor a later read grants permission to resend.
func (p scopeCells) admitReadStatus(ctx context.Context, root *dispatch.ScopeCells, tag blob.ETag, w ControlWrite, body []byte) (blob.WriteResult, error) {
	var zero blob.WriteResult
	tx := w.Work.Transaction
	i, _ := allocationIndex(root, tx)
	f := root.Allocations[i].FirstAttempt
	n := &dispatch.ReadAdmission{OperationId: w.ID.String(), IfMatch: string(w.Put.IfMatch), Sha256: w.Put.SHA256[:], Body: body, Observed: true}
	if proto.Size(n) > failureLimit/2 {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("read admission exceeds encoded bound"))
	}
	if err := p.slot(tx).scanSendID(ctx, root, w.ID, unusedSend); err != nil {
		return zero, err
	}
	n.Observed = false
	f.ReadAdmission = n
	if err := checkReadAdmission(ctx, f, root, tx); err != nil {
		return zero, err
	}
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := p.slot(tx).checkSendID(ctx, w.ID, readAdmissionSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, Body: &bodyReader{data: body}, Size: int64(len(body)), SHA256: w.Put.SHA256, IfMatch: w.Put.IfMatch})
}
